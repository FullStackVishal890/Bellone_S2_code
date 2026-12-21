"""
Local SQLite storage layer for Bellone (Screen 3).

Provides crash-safe, power-loss-resilient local persistence at:
    local_database/bellone.db

Key reliability features:
    - WAL mode + synchronous=FULL for power-failure durability and concurrent reads
    - Explicit transactions and parameterized queries (SQL-injection safe)
    - Unique record_uuid per row to support idempotent cloud synchronization
    - Thread-safe write locking + retry on SQLite lock contention
    - Disk-space checks and safe maintenance (NEVER deletes unsynced records)
"""

from contextlib import contextmanager
from datetime import datetime, timedelta
import math
import os
import shutil
import sqlite3
import threading
import time
import uuid

from logger_config import get_logger

sqlite_log = get_logger("sqlite")

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DB_DIR = os.path.join(PROJECT_DIR, "local_database")
DEFAULT_DB_PATH = os.path.join(DEFAULT_DB_DIR, "bellone.db")

_WRITE_LOCK = threading.RLock()
_INITIALIZED_PATHS: set[str] = set()

MIN_WARN_FREE_MB = 100
MIN_CRITICAL_FREE_MB = 20
LOCK_RETRY_ATTEMPTS = 4
LOCK_RETRY_BASE_DELAY = 0.15


def _now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _to_bool_int(val) -> int:
    return 1 if bool(val) else 0


class LocalSQLiteStore:
    """Thread-safe local SQLite storage manager for Bellone edge data."""

    def __init__(self, db_path: str = DEFAULT_DB_PATH, retention_days: int = 30):
        self.db_path = db_path
        self.retention_days = retention_days
        self._lock = _WRITE_LOCK
        self._schema_ready = False
        self.initialize_database()

    def _ensure_parent_dir(self) -> None:
        parent = os.path.dirname(os.path.abspath(self.db_path))
        os.makedirs(parent, exist_ok=True)

    @contextmanager
    def _connect(self):
        """Open a configured SQLite connection and always close it in finally."""
        self._ensure_parent_dir()
        conn = None
        try:
            conn = sqlite3.connect(
                self.db_path,
                timeout=15.0,
                isolation_level=None,  # Explicit BEGIN / COMMIT / ROLLBACK
                check_same_thread=False,
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = FULL;")
            conn.execute("PRAGMA busy_timeout = 10000;")
            conn.execute("PRAGMA foreign_keys = ON;")
            conn.execute("PRAGMA temp_store = MEMORY;")
            yield conn
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error as exc:
                    sqlite_log.warning(f"Error closing SQLite connection: {exc}")

    def _execute_write(self, operation_name: str, fn):
        """
        Run a transactional write function with thread locking and lock-retry handling.
        """
        self.check_disk_space()
        last_exc = None
        for attempt in range(1, LOCK_RETRY_ATTEMPTS + 1):
            with self._lock:
                try:
                    with self._connect() as conn:
                        conn.execute("BEGIN IMMEDIATE;")
                        try:
                            result = fn(conn)
                            conn.execute("COMMIT;")
                            return result
                        except Exception:
                            try:
                                conn.execute("ROLLBACK;")
                            except sqlite3.Error:
                                pass
                            raise
                except sqlite3.OperationalError as exc:
                    last_exc = exc
                    msg = str(exc).lower()
                    if "locked" in msg or "busy" in msg:
                        delay = LOCK_RETRY_BASE_DELAY * (2 ** (attempt - 1))
                        sqlite_log.warning(
                            f"SQLite locked during {operation_name} "
                            f"(attempt {attempt}/{LOCK_RETRY_ATTEMPTS}); retrying in {delay:.2f}s"
                        )
                        time.sleep(delay)
                        continue
                    if "full" in msg or "disk i/o" in msg:
                        sqlite_log.critical(
                            f"Local storage critical failure during {operation_name}: {exc}",
                            exc_info=True,
                        )
                        return None
                    sqlite_log.error(
                        f"SQLite OperationalError during {operation_name}: {exc}",
                        exc_info=True,
                    )
                    return None
                except sqlite3.DatabaseError as exc:
                    sqlite_log.critical(
                        f"SQLite DatabaseError (possible corruption) during {operation_name}: {exc}",
                        exc_info=True,
                    )
                    return None
                except Exception as exc:
                    sqlite_log.error(
                        f"Unexpected error during {operation_name}: {exc}",
                        exc_info=True,
                    )
                    return None

        sqlite_log.error(
            f"SQLite {operation_name} failed after {LOCK_RETRY_ATTEMPTS} lock retries: {last_exc}"
        )
        return None

    def initialize_database(self) -> bool:
        """Create schema and indexes if they do not exist, and verify integrity."""
        def _init_schema(conn: sqlite3.Connection) -> bool:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pump_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    record_uuid TEXT NOT NULL UNIQUE,
                    pump_id TEXT NOT NULL,
                    pump_name TEXT NOT NULL,
                    run_status INTEGER NOT NULL,
                    trip_status INTEGER NOT NULL,
                    dt TEXT NOT NULL,
                    dp_status INTEGER NOT NULL,
                    actual_status INTEGER NOT NULL,
                    sync_status INTEGER NOT NULL DEFAULT 0,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    synced_at TEXT
                );
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_pump_records_sync
                ON pump_records (sync_status, id);
                """
            )

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS diesel_fuel_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    record_uuid TEXT NOT NULL UNIQUE,
                    fuel_level REAL NOT NULL,
                    dt TEXT NOT NULL,
                    tm TEXT NOT NULL,
                    dttm TEXT NOT NULL,
                    sync_status INTEGER NOT NULL DEFAULT 0,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    synced_at TEXT
                );
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_diesel_fuel_sync
                ON diesel_fuel_records (sync_status, id);
                """
            )

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS alert_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    record_uuid TEXT NOT NULL UNIQUE,
                    dt TEXT NOT NULL,
                    alert_type INTEGER NOT NULL,
                    message TEXT NOT NULL,
                    ack INTEGER NOT NULL DEFAULT 0,
                    sync_status INTEGER NOT NULL DEFAULT 0,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    synced_at TEXT
                );
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_alert_records_sync
                ON alert_records (sync_status, id);
                """
            )
            return True

        ok = bool(self._execute_write("initialize_database", _init_schema))
        self._schema_ready = ok
        if ok:
            if self.db_path not in _INITIALIZED_PATHS:
                _INITIALIZED_PATHS.add(self.db_path)
                sqlite_log.info(f"SQLite database initialized at {self.db_path}")
            self.check_integrity()
        return ok

    def _ensure_schema(self) -> bool:
        if self._schema_ready:
            return True
        return self.initialize_database()

    def check_integrity(self) -> bool:
        """Run SQLite quick_check to detect corruption early (e.g. after power loss)."""
        try:
            with self._connect() as conn:
                row = conn.execute("PRAGMA quick_check;").fetchone()
                status = row[0] if row else "unknown"
                if status == "ok":
                    sqlite_log.debug("SQLite integrity quick_check passed (ok).")
                    return True
                sqlite_log.critical(f"SQLite integrity quick_check failed: {status}")
                return False
        except sqlite3.Error as exc:
            sqlite_log.critical(f"SQLite integrity check error: {exc}", exc_info=True)
            return False

    def check_disk_space(self) -> float | None:
        """Check available disk space where SQLite DB resides. Returns free MB or None."""
        try:
            self._ensure_parent_dir()
            target_dir = os.path.dirname(os.path.abspath(self.db_path))
            usage = shutil.disk_usage(target_dir)
            free_mb = usage.free / (1024 * 1024)
            if free_mb < MIN_CRITICAL_FREE_MB:
                sqlite_log.critical(
                    f"CRITICAL low disk space ({free_mb:.1f} MB free) on {target_dir}. "
                    "Local database writes may fail."
                )
            elif free_mb < MIN_WARN_FREE_MB:
                sqlite_log.warning(
                    f"Low disk space ({free_mb:.1f} MB free) on {target_dir}."
                )
            return free_mb
        except OSError as exc:
            sqlite_log.warning(f"Could not check disk space: {exc}")
            return None

    # ─────────────────────────────────────────────
    # Insert Operations (called by main PLC loop)
    # ─────────────────────────────────────────────
    @staticmethod
    def _extract_pump_fields(data: dict) -> tuple[str, str, int, int, int, int]:
        """Validate and normalize both Bellone pump payload formats."""
        if not isinstance(data, dict):
            raise ValueError("Pump record payload must be a dict.")

        if "run_status" in data:
            pump_id = str(data.get("id", "")).strip()
            pump_name = str(data.get("name", "")).strip()
            run_status = _to_bool_int(data.get("run_status"))
            trip_status = _to_bool_int(data.get("trip_status"))
            dp_status = _to_bool_int(data.get("DP_status"))
            actual_status = _to_bool_int(data.get("actual_status"))
        else:
            params = data.get("parameters") or {}
            if not isinstance(params, dict):
                raise ValueError("Pump record 'parameters' must be a dict.")
            pump_id = str(data.get("item_id", "")).strip()
            pump_name = str(data.get("item_name", "")).strip()
            run_status = _to_bool_int(params.get("RunStatus"))
            trip_status = _to_bool_int(params.get("TripStatus"))
            dp_status = _to_bool_int(params.get("DPStatus"))
            actual_status = _to_bool_int(params.get("ActualStatus"))

        if not pump_id or not pump_name:
            raise ValueError(f"Missing pump_id or pump_name in payload: {data}")

        return pump_id, pump_name, run_status, trip_status, dp_status, actual_status

    def insert_pump_record(self, data: dict, dt: str | None = None) -> str | None:
        """
        Validate and store a Bellone pump record locally.
        Returns generated record_uuid on success, or None on failure.
        """
        try:
            pump_id, pump_name, run_s, trip_s, dp_s, actual_s = self._extract_pump_fields(data)
        except ValueError as exc:
            sqlite_log.error(f"Invalid pump record rejected: {exc}")
            return None

        now = _now_str()
        record_dt = dt or now
        record_uuid = str(uuid.uuid4())
        if not self._ensure_schema():
            return None

        def _insert(conn: sqlite3.Connection) -> str:
            conn.execute(
                """
                INSERT INTO pump_records (
                    record_uuid, pump_id, pump_name, run_status, trip_status,
                    dt, dp_status, actual_status, sync_status, retry_count, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?);
                """,
                (record_uuid, pump_id, pump_name, run_s, trip_s, record_dt, dp_s, actual_s, now),
            )
            return record_uuid

        inserted_uuid = self._execute_write("insert_pump_record", _insert)
        if inserted_uuid:
            sqlite_log.info(
                f"Inserted local pump record pump_id={pump_id} dt={record_dt} uuid={inserted_uuid}"
            )
        return inserted_uuid

    def insert_diesel_fuel_record(
        self, fuel_level: float, timestamp: datetime | None = None
    ) -> str | None:
        """
        Validate and store a diesel fuel level record locally.
        Returns record_uuid on success, or None on failure.
        """
        try:
            numeric_level = float(fuel_level)
            if not math.isfinite(numeric_level):
                raise ValueError("fuel_level must be finite")
        except (TypeError, ValueError) as exc:
            sqlite_log.error(f"Invalid diesel fuel_level rejected ({fuel_level}): {exc}")
            return None

        current_time = timestamp or datetime.now()
        dt_str = current_time.strftime("%Y-%m-%d")
        tm_str = current_time.strftime("%H:%M:%S")
        dttm_str = current_time.strftime("%Y-%m-%d %H:%M:%S")
        now = _now_str()
        record_uuid = str(uuid.uuid4())
        if not self._ensure_schema():
            return None

        def _insert(conn: sqlite3.Connection) -> str:
            conn.execute(
                """
                INSERT INTO diesel_fuel_records (
                    record_uuid, fuel_level, dt, tm, dttm,
                    sync_status, retry_count, created_at
                )
                VALUES (?, ?, ?, ?, ?, 0, 0, ?);
                """,
                (record_uuid, numeric_level, dt_str, tm_str, dttm_str, now),
            )
            return record_uuid

        inserted_uuid = self._execute_write("insert_diesel_fuel_record", _insert)
        if inserted_uuid:
            sqlite_log.info(
                f"Inserted local diesel record fuel_level={numeric_level}% dttm={dttm_str} uuid={inserted_uuid}"
            )
        return inserted_uuid

    def insert_alert_record(
        self, message: str, alert_type: int, ack: int = 0, dt: str | None = None
    ) -> str | None:
        """
        Validate and store a Bellone alert locally so alerts survive offline periods.
        Returns record_uuid on success, or None on failure.
        """
        clean_msg = str(message).strip() if message is not None else ""
        if not clean_msg:
            sqlite_log.error("Empty alert message rejected.")
            return None
        try:
            level_int = int(alert_type)
            ack_int = int(ack)
        except (TypeError, ValueError) as exc:
            sqlite_log.error(f"Invalid alert_type/ack rejected: {exc}")
            return None

        now = _now_str()
        record_dt = dt or now
        record_uuid = str(uuid.uuid4())
        if not self._ensure_schema():
            return None

        def _insert(conn: sqlite3.Connection) -> str:
            conn.execute(
                """
                INSERT INTO alert_records (
                    record_uuid, dt, alert_type, message, ack,
                    sync_status, retry_count, created_at
                )
                VALUES (?, ?, ?, ?, ?, 0, 0, ?);
                """,
                (record_uuid, record_dt, level_int, clean_msg, ack_int, now),
            )
            return record_uuid

        inserted_uuid = self._execute_write("insert_alert_record", _insert)
        if inserted_uuid:
            sqlite_log.info(
                f"Inserted local alert level={level_int} dt={record_dt} uuid={inserted_uuid}"
            )
        return inserted_uuid

    # ─────────────────────────────────────────────
    # Sync Query & Status Operations (called by cloud_sync.py)
    # ─────────────────────────────────────────────
    def get_pending_records(self, table_name: str, limit: int = 100) -> list[dict]:
        """Fetch unsynchronized rows (sync_status = 0) ordered oldest-first."""
        allowed = {"pump_records", "diesel_fuel_records", "alert_records"}
        if table_name not in allowed:
            raise ValueError(f"Unsupported local table: {table_name}")

        try:
            with self._connect() as conn:
                rows = conn.execute(
                    f"""
                    SELECT * FROM {table_name}
                    WHERE sync_status = 0
                    ORDER BY CASE WHEN retry_count >= 10 THEN 1 ELSE 0 END ASC, id ASC
                    LIMIT ?;
                    """,
                    (int(limit),),
                ).fetchall()
                return [dict(row) for row in rows]
        except sqlite3.Error as exc:
            sqlite_log.error(
                f"Failed to read pending rows from {table_name}: {exc}", exc_info=True
            )
            return []

    def get_pending_counts(self) -> dict[str, int]:
        """Return count of unsynchronized records per local table."""
        counts = {"pump_records": 0, "diesel_fuel_records": 0, "alert_records": 0}
        try:
            with self._connect() as conn:
                for tbl in counts:
                    row = conn.execute(
                        f"SELECT COUNT(*) AS cnt FROM {tbl} WHERE sync_status = 0;"
                    ).fetchone()
                    counts[tbl] = int(row["cnt"]) if row else 0
        except sqlite3.Error as exc:
            sqlite_log.error(f"Failed to query pending record counts: {exc}", exc_info=True)
        return counts

    def mark_records_synced(self, table_name: str, record_ids: list[int]) -> bool:
        """
        Mark specific record IDs as synchronized ONLY after cloud commit confirmation.
        """
        allowed = {"pump_records", "diesel_fuel_records", "alert_records"}
        if table_name not in allowed:
            raise ValueError(f"Unsupported local table: {table_name}")
        if not record_ids:
            return True

        synced_at = _now_str()
        placeholders = ",".join("?" for _ in record_ids)

        def _update(conn: sqlite3.Connection) -> bool:
            conn.execute(
                f"""
                UPDATE {table_name}
                SET sync_status = 1,
                    synced_at = ?,
                    last_error = NULL
                WHERE id IN ({placeholders}) AND sync_status = 0;
                """,
                [synced_at, *[int(rid) for rid in record_ids]],
            )
            return True

        ok = bool(self._execute_write(f"mark_records_synced({table_name})", _update))
        if ok:
            sqlite_log.debug(
                f"Marked {len(record_ids)} record(s) synced in {table_name}."
            )
        return ok

    def record_sync_failure(
        self, table_name: str, record_id: int, error_message: str
    ) -> bool:
        """Increment retry_count and save last_error while keeping sync_status = 0."""
        allowed = {"pump_records", "diesel_fuel_records", "alert_records"}
        if table_name not in allowed:
            raise ValueError(f"Unsupported local table: {table_name}")

        trimmed_err = str(error_message)[:500]

        def _update(conn: sqlite3.Connection) -> bool:
            conn.execute(
                f"""
                UPDATE {table_name}
                SET retry_count = retry_count + 1,
                    last_error = ?
                WHERE id = ? AND sync_status = 0;
                """,
                (trimmed_err, int(record_id)),
            )
            return True

        return bool(self._execute_write(f"record_sync_failure({table_name})", _update))

    # ─────────────────────────────────────────────
    # Maintenance (never deletes unsynced records)
    # ─────────────────────────────────────────────
    def cleanup_old_synced_records(self, retention_days: int | None = None) -> int:
        """
        Delete ONLY already-synchronized records (sync_status = 1) older than retention_days.
        Unsynchronized records (sync_status = 0) are NEVER deleted.
        """
        days = self.retention_days if retention_days is None else retention_days
        cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
        deleted_total = 0

        def _cleanup(conn: sqlite3.Connection) -> int:
            nonlocal deleted_total
            for tbl in ("pump_records", "diesel_fuel_records", "alert_records"):
                cur = conn.execute(
                    f"""
                    DELETE FROM {tbl}
                    WHERE sync_status = 1
                      AND synced_at IS NOT NULL
                      AND synced_at < ?;
                    """,
                    (cutoff,),
                )
                deleted_total += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            return deleted_total

        res = self._execute_write("cleanup_old_synced_records", _cleanup)
        if res:
            sqlite_log.info(
                f"Maintenance removed {res} old synced record(s) older than {days} days."
            )
        return int(res or 0)

    def run_wal_checkpoint(self) -> bool:
        """Checkpoint WAL back into main DB file so WAL size stays bounded."""
        with self._lock:
            try:
                with self._connect() as conn:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                sqlite_log.debug("SQLite WAL checkpoint (TRUNCATE) completed.")
                return True
            except sqlite3.Error as exc:
                sqlite_log.warning(f"SQLite WAL checkpoint failed: {exc}")
                return False


_stores: dict[str, LocalSQLiteStore] = {}
_store_init_lock = threading.Lock()


def _resolve_default_db_path() -> str:
    """Return test SQLite path when TEST_MODE is enabled, otherwise DEFAULT_DB_PATH."""
    import gvl

    env_tm = os.environ.get("BELLONE_TEST_MODE")
    if env_tm is not None and env_tm.strip() != "":
        test_mode = env_tm.strip().lower() in {"1", "true", "yes", "on"}
    else:
        cfg = gvl.config.get("database") if isinstance(gvl.config, dict) else {}
        cfg_val = cfg.get("test_mode", False) if isinstance(cfg, dict) else False
        test_mode = cfg_val if isinstance(cfg_val, bool) else str(cfg_val).strip().lower() in {"1", "true", "yes", "on"}

    if not test_mode:
        return DEFAULT_DB_PATH

    cfg = gvl.config.get("database") if isinstance(gvl.config, dict) else {}
    raw_test_path = os.environ.get("BELLONE_TEST_SQLITE_PATH") or (
        cfg.get("test_sqlite_path") if isinstance(cfg, dict) else None
    ) or os.path.join("local_database", "bellone_test.db")
    if not os.path.isabs(raw_test_path):
        return os.path.join(PROJECT_DIR, raw_test_path)
    return raw_test_path


def get_sqlite_store(db_path: str | None = None) -> LocalSQLiteStore:
    """Return singleton LocalSQLiteStore for the resolved DB path (separate DB in TEST_MODE)."""
    resolved_path = _resolve_default_db_path() if db_path is None else db_path
    abs_path = os.path.abspath(resolved_path)
    with _store_init_lock:
        if abs_path not in _stores:
            _stores[abs_path] = LocalSQLiteStore(db_path=resolved_path)
        return _stores[abs_path]
