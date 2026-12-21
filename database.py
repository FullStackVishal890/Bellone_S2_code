"""
Cloud MySQL database connector and idempotent upload helpers for Bellone (Screen 3).

Reads cloud connection settings from external config.json (via gvl.config["database"])
or BELLONE_DB_* environment variables — never hardcodes credentials in source code.

Preserves Bellone cloud tables:
    - bellona_water_pumps
    - bellona_DieselPump_storage
    - bellona_alerts
    - bellona_blu_app_ticket_record
    - quantum_electric_meters
"""

import os
import re
import threading
import time

import mysql.connector
from mysql.connector import Error as MySQLError

import gvl
from local_sqlite import get_sqlite_store
from logger_config import get_logger

sync_log = get_logger("cloud_sync")
db_log = get_logger("database")
app_log = get_logger("application")

# Default connection/socket timeout (seconds) so network drops do not hang threads
DEFAULT_CONNECT_TIMEOUT = 10
QUERY_RETRY_ATTEMPTS = 2
QUERY_RETRY_BASE_DELAY = 0.5
DEFAULT_PUMP_TABLE = "bellona_water_pumps"
_TABLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def get_pump_table_name() -> str:
    """
    Return the target cloud MySQL table for pump records.
    Reads BELLONE_PUMP_TABLE env var or config.json['database']['pump_table'],
    falling back safely to 'bellona_water_pumps'.
    Can be set to 'bellone_s2_pump_test' for MySQL Workbench testing.
    """
    cfg = gvl.config.get("database") if isinstance(gvl.config, dict) else {}
    cfg = cfg if isinstance(cfg, dict) else {}
    raw_table = (
        os.environ.get("BELLONE_PUMP_TABLE")
        or cfg.get("pump_table")
        or DEFAULT_PUMP_TABLE
    )
    candidate = str(raw_table).strip()
    if _TABLE_NAME_RE.fullmatch(candidate):
        return candidate
    db_log.error(
        f"Invalid pump_table name ({candidate!r}); falling back to '{DEFAULT_PUMP_TABLE}'."
    )
    return DEFAULT_PUMP_TABLE


def get_cloud_conn_params() -> dict:
    """
    Build MySQL connection parameters from config.json['database'] and/or env vars.
    Returns an empty dict if host/user/database are missing or placeholders.
    """
    cfg = gvl.config.get("database") if isinstance(gvl.config, dict) else {}
    cfg = cfg if isinstance(cfg, dict) else {}

    host = (os.environ.get("BELLONE_DB_HOST") or cfg.get("host", "")).strip()
    user = (os.environ.get("BELLONE_DB_USER") or cfg.get("user", "")).strip()
    password = (
        os.environ.get("BELLONE_DB_PASSWORD")
        if os.environ.get("BELLONE_DB_PASSWORD") is not None
        else cfg.get("password", "")
    )
    database = (os.environ.get("BELLONE_DB_NAME") or cfg.get("database", "")).strip()
    raw_port = os.environ.get("BELLONE_DB_PORT") or cfg.get("port", 3306)
    try:
        port = int(raw_port)
    except (TypeError, ValueError):
        db_log.error(f"Invalid database port ({raw_port!r}); falling back to 3306.")
        port = 3306

    is_placeholder = getattr(gvl, "is_placeholder_value", lambda v: not bool(str(v or "").strip()))
    if not (host and user and database) or is_placeholder(host) or is_placeholder(password):
        db_log.warning(
            "Cloud database configuration is missing or still uses placeholder credentials."
        )
        return {}

    return {
        "host": host,
        "user": user,
        "password": password,
        "database": database,
        "port": port,
        "connection_timeout": DEFAULT_CONNECT_TIMEOUT,
    }


def _safe_close(cursor=None, conn=None) -> None:
    if cursor is not None:
        try:
            cursor.close()
        except Exception:
            pass
    if conn is not None:
        try:
            if conn.is_connected():
                conn.close()
        except Exception:
            pass


def connect_with_retry(
    max_retries: int = 3,
    wait_time: float = 5.0,
    stop_event: threading.Event | None = None,
    **kwargs,
):
    """
    Attempt to connect to cloud MySQL with exponential backoff.
    Handles error 1040 (too many connections), timeouts, and transient drops.
    """
    params = dict(kwargs) if kwargs else get_cloud_conn_params()
    if not params:
        raise ValueError("Cloud database configuration is missing (check config.json).")
    params.setdefault("connection_timeout", DEFAULT_CONNECT_TIMEOUT)

    delay = float(wait_time)
    last_err = None

    for attempt in range(1, max_retries + 1):
        if stop_event and stop_event.is_set():
            raise InterruptedError("Shutdown requested during DB connect retry.")
        try:
            conn = mysql.connector.connect(**params)
            return conn
        except MySQLError as err:
            last_err = err
            if err.errno == 1040:
                db_log.error(
                    f"Cloud MySQL too many connections (1040) on attempt {attempt}/{max_retries}. "
                    f"Waiting {delay:.1f}s..."
                )
            else:
                db_log.error(
                    f"Cloud MySQL connection attempt {attempt}/{max_retries} failed "
                    f"(errno={err.errno}): {err.msg}"
                )
        except Exception as exc:
            last_err = exc
            db_log.error(
                f"Unexpected cloud connection error on attempt {attempt}/{max_retries}: {exc}",
                exc_info=True,
            )

        if attempt < max_retries:
            if stop_event:
                if stop_event.wait(delay):
                    raise InterruptedError("Shutdown requested while backing off DB retry.")
            else:
                time.sleep(delay)
            delay = min(delay * 2, 60.0)

    raise ConnectionError(
        f"Could not establish cloud MySQL connection after {max_retries} attempts: {last_err}"
    )


def _is_transient_mysql_error(err: MySQLError) -> bool:
    """Return True if MySQL error indicates connection drop/overload/timeout."""
    # 1040: too many connections, 1205: lock wait timeout, 1213: deadlock,
    # 2003/2006/2013/2055: lost connection / server gone away
    return err.errno in {1040, 1205, 1213, 2003, 2006, 2013, 2055}


def _is_retryable_query_lock_error(err: MySQLError) -> bool:
    """Return True if a single query can be retried inline (lock timeout / deadlock)."""
    return err.errno in {1205, 1213}


def _is_fatal_schema_or_auth_error(err: MySQLError) -> bool:
    """
    Return True for errors where retrying remaining rows in the same batch is pointless
    (1044/1045: access denied, 1049: unknown database, 1146: table doesn't exist).
    """
    return err.errno in {1044, 1045, 1049, 1146}


def _sync_rows_individually(
    rows: list[dict],
    table_label: str,
    exists_sql: str,
    insert_sql: str,
    row_to_params_fn,
    stop_event: threading.Event | None = None,
) -> tuple[list[int], list[tuple[int, str]], bool]:
    """
    Upload pending SQLite rows to cloud MySQL using one connection and per-row commits.

    Returns:
        (succeeded_local_ids, failed_items[(local_id, err)], connection_healthy)
    """
    if not rows:
        return [], [], True

    conn = None
    cursor = None
    succeeded_ids: list[int] = []
    failed_items: list[tuple[int, str]] = []
    connection_healthy = True

    try:
        conn = connect_with_retry(max_retries=3, wait_time=5.0, stop_event=stop_event)
        conn.autocommit = False
        cursor = conn.cursor()

        for row in rows:
            if stop_event and stop_event.is_set():
                break

            local_id = int(row["id"])
            row_done = False

            for q_attempt in range(1, QUERY_RETRY_ATTEMPTS + 2):
                try:
                    exists_params, insert_params = row_to_params_fn(row)

                    # Idempotency check: prevent duplicate cloud rows if edge crashed after commit
                    cursor.execute(exists_sql, exists_params)
                    already_exists = cursor.fetchone() is not None

                    if already_exists:
                        sync_log.debug(
                            f"Skipping duplicate {table_label} local_id={local_id} (already in cloud)."
                        )
                        succeeded_ids.append(local_id)
                        row_done = True
                        break

                    cursor.execute(insert_sql, insert_params)
                    conn.commit()
                    succeeded_ids.append(local_id)
                    row_done = True
                    break

                except MySQLError as err:
                    try:
                        conn.rollback()
                    except Exception:
                        pass

                    if err.errno == 1062:
                        # Duplicate key (e.g. UNIQUE(pump_id, dt)) means row already exists in cloud
                        sync_log.info(
                            f"Duplicate key (1062) for {table_label} local_id={local_id}; "
                            "treating as already synced."
                        )
                        succeeded_ids.append(local_id)
                        row_done = True
                        break

                    if _is_retryable_query_lock_error(err) and q_attempt <= QUERY_RETRY_ATTEMPTS:
                        delay = QUERY_RETRY_BASE_DELAY * (2 ** (q_attempt - 1))
                        db_log.warning(
                            f"Transient MySQL lock/deadlock ({err.errno}) syncing {table_label} "
                            f"local_id={local_id} (attempt {q_attempt}/{QUERY_RETRY_ATTEMPTS}); "
                            f"retrying in {delay:.1f}s..."
                        )
                        if stop_event:
                            if stop_event.wait(delay):
                                break
                        else:
                            time.sleep(delay)
                        continue

                    err_msg = f"MySQL error {err.errno}: {err.msg}"
                    if _is_fatal_schema_or_auth_error(err):
                        db_log.critical(
                            f"Fatal MySQL schema/auth error syncing {table_label}: {err_msg}. "
                            "Stopping batch so remaining local rows are preserved."
                        )
                        connection_healthy = False
                        break

                    failed_items.append((local_id, err_msg))
                    db_log.error(
                        f"Failed syncing {table_label} local_id={local_id}: {err_msg}"
                    )
                    if _is_transient_mysql_error(err):
                        connection_healthy = False
                    break
                except Exception as exc:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    err_msg = f"Unexpected error: {exc}"
                    failed_items.append((local_id, err_msg))
                    db_log.error(
                        f"Failed syncing {table_label} local_id={local_id}: {err_msg}",
                        exc_info=True,
                    )
                    break

            if not row_done and not connection_healthy:
                break

    except (ConnectionError, ValueError, InterruptedError) as exc:
        connection_healthy = False
        db_log.error(f"Cloud sync paused for {table_label}: {exc}")
    except Exception as exc:
        connection_healthy = False
        db_log.error(
            f"Unexpected cloud sync connection error for {table_label}: {exc}",
            exc_info=True,
        )
    finally:
        _safe_close(cursor, conn)

    return succeeded_ids, failed_items, connection_healthy


def sync_pump_rows(
    rows: list[dict], stop_event: threading.Event | None = None
) -> tuple[list[int], list[tuple[int, str]], bool]:
    """Upload pending pump_records to configured cloud pump table idempotently."""
    target_table = get_pump_table_name()
    exists_sql = f"""
        SELECT 1 FROM {target_table}
        WHERE pump_id = %s AND dt = %s
        LIMIT 1
    """
    insert_sql = f"""
        INSERT INTO {target_table}
        (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """

    def _map(row: dict):
        exists_params = (row["pump_id"], row["dt"])
        insert_params = (
            row["pump_id"],
            row["pump_name"],
            int(row["run_status"]),
            int(row["trip_status"]),
            row["dt"],
            int(row["dp_status"]),
            int(row["actual_status"]),
        )
        return exists_params, insert_params

    return _sync_rows_individually(
        rows, target_table, exists_sql, insert_sql, _map, stop_event
    )


def sync_diesel_rows(
    rows: list[dict], stop_event: threading.Event | None = None
) -> tuple[list[int], list[tuple[int, str]], bool]:
    """Upload pending diesel_fuel_records to bellona_DieselPump_storage idempotently."""
    exists_sql = """
        SELECT 1 FROM bellona_DieselPump_storage
        WHERE dttm = %s AND fuelLevel = %s
        LIMIT 1
    """
    insert_sql = """
        INSERT INTO bellona_DieselPump_storage
        (fuelLevel, dt, tm, dttm)
        VALUES (%s, %s, %s, %s)
    """

    def _map(row: dict):
        fuel = float(row["fuel_level"])
        exists_params = (row["dttm"], fuel)
        insert_params = (fuel, row["dt"], row["tm"], row["dttm"])
        return exists_params, insert_params

    return _sync_rows_individually(
        rows, "bellona_DieselPump_storage", exists_sql, insert_sql, _map, stop_event
    )


def sync_alert_rows(
    rows: list[dict], stop_event: threading.Event | None = None
) -> tuple[list[int], list[tuple[int, str]], bool]:
    """Upload pending alert_records to bellona_alerts idempotently."""
    exists_sql = """
        SELECT 1 FROM bellona_alerts
        WHERE dt = %s AND type = %s AND message = %s
        LIMIT 1
    """
    insert_sql = """
        INSERT INTO bellona_alerts (dt, type, message, ack)
        VALUES (%s, %s, %s, %s)
    """

    def _map(row: dict):
        exists_params = (row["dt"], int(row["alert_type"]), row["message"])
        insert_params = (
            row["dt"],
            int(row["alert_type"]),
            row["message"],
            int(row["ack"]),
        )
        return exists_params, insert_params

    return _sync_rows_individually(
        rows, "bellona_alerts", exists_sql, insert_sql, _map, stop_event
    )


# ─────────────────────────────────────────────────────────────────
# Backward-compatible wrappers (all write to SQLite first in Screen 3)
# ─────────────────────────────────────────────────────────────────
def insert_record(data: dict) -> str | None:
    """Store pump record locally in SQLite; background sync uploads to AWS RDS."""
    return get_sqlite_store().insert_pump_record(data)


def insert_diesel_fuel_level(fuel_level: float) -> str | None:
    """Store diesel fuel level locally in SQLite; background sync uploads to AWS RDS."""
    return get_sqlite_store().insert_diesel_fuel_record(fuel_level)


def insert_pump_trip_alert(msg: str, level: int) -> str | None:
    """Store alert locally in SQLite; background sync uploads to AWS RDS."""
    return get_sqlite_store().insert_alert_record(msg, level)


def insert_blu_ticket_record(alert_id, blu_ticket_id) -> bool:
    """Insert Blu ticket mapping into cloud DB when available (non-blocking best-effort)."""
    mydb, mycursor = None, None
    try:
        mydb = connect_with_retry(max_retries=2, wait_time=2.0)
        mycursor = mydb.cursor()
        sql = """
            INSERT INTO bellona_blu_app_ticket_record (alert_id, blu_id, resolved)
            VALUES (%s, %s, %s)
        """
        mycursor.execute(sql, (alert_id, blu_ticket_id, 0))
        mydb.commit()
        app_log.info(
            f"Blu ticket record inserted (alert_id={alert_id}, blu_id={blu_ticket_id})."
        )
        return True
    except Exception as exc:
        sync_log.error(f"Error inserting Blu ticket record: {exc}")
        return False
    finally:
        _safe_close(mycursor, mydb)


def get_previous_em_records():
    """Retrieve last kWh readings from quantum_electric_meters (legacy helper)."""
    mydb, mycursor = None, None
    try:
        mydb = connect_with_retry(max_retries=2, wait_time=2.0)
        mycursor = mydb.cursor()
        readings = []
        for meter in ["em5", "em6", "em8"]:
            sql = (
                "SELECT kwh FROM quantum_electric_meters "
                "WHERE meter_id=%s AND kwh>0 ORDER BY id DESC LIMIT 1"
            )
            mycursor.execute(sql, (meter,))
            rows = mycursor.fetchall()
            readings.append(rows[0][0] if rows else 0)
        return readings
    except Exception as exc:
        sync_log.error(f"Error retrieving EM records: {exc}")
        return [0, 0, 0]
    finally:
        _safe_close(mycursor, mydb)
