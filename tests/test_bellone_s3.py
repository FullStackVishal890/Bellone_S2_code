"""
Verification test suite for Bellone Screen 3.

Covers local SQLite persistence, WAL/recovery, idempotent cloud sync,
offline/overload/partial-failure handling, multi-file logging & rotation,
MQTT/PLC fault isolation, and non-blocking main loop execution.

Note: Cloud MySQL, TwinCAT PLC (pyads), MQTT broker, and disk-full states
are simulated with mocks because live AWS/PLC hardware is not attached here.
"""

from collections import namedtuple
from datetime import datetime, timedelta
import logging
import os
import sqlite3
import sys
import threading
import time
from unittest.mock import MagicMock, patch

import mysql.connector
import pyads
import pytest

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import cloud_sync
import database
import gvl
import local_sqlite
import logger_config
import main
import mqtt_service
import plc
import web_service


@pytest.fixture
def isolated_env(tmp_path):
    """Provide isolated logs/ directory and bellone.db per test."""
    logs_dir = tmp_path / "logs"
    db_path = tmp_path / "local_database" / "bellone.db"
    logger_config.setup_logging(logs_dir=str(logs_dir))
    store = local_sqlite.LocalSQLiteStore(db_path=str(db_path), retention_days=30)
    return store, logs_dir, db_path


def _sample_pump_payload(item_id="domesticPump1", item_name="Domestic Pump 1", actual=True, trip=False):
    return {
        "item_id": item_id,
        "item_name": item_name,
        "parameters": {
            "RunStatus": actual,
            "TripStatus": trip,
            "DPStatus": False,
            "ActualStatus": actual,
        },
    }


def _make_fake_mysql_conn(existing_keys=None, fail_on_execute=None, commit_hook=None):
    """Build a mock MySQL connection/cursor with optional existing rows and failure injection."""
    existing_keys = set(existing_keys or [])
    inserted_rows = []
    call_counter = {"exec": 0}

    cursor = MagicMock()

    def execute_side_effect(sql, params=None):
        call_counter["exec"] += 1
        sql_upper = sql.strip().upper()
        if fail_on_execute:
            err = fail_on_execute(sql_upper, params, call_counter["exec"])
            if err is not None:
                raise err
        if sql_upper.startswith("SELECT 1"):
            cursor._last_exists = params in existing_keys
        elif sql_upper.startswith("INSERT INTO"):
            cursor._pending_insert = (sql_upper, params)

    def fetchone_side_effect():
        return (1,) if getattr(cursor, "_last_exists", False) else None

    def commit_side_effect():
        pending = getattr(cursor, "_pending_insert", None)
        if pending is not None:
            inserted_rows.append(pending)
            cursor._pending_insert = None
        if commit_hook:
            commit_hook(inserted_rows)

    cursor.execute.side_effect = execute_side_effect
    cursor.fetchone.side_effect = fetchone_side_effect

    conn = MagicMock()
    conn.cursor.return_value = cursor
    conn.commit.side_effect = commit_side_effect
    conn.is_connected.return_value = True
    return conn, inserted_rows


# 1 & 2. Normal PLC data collection + Successful SQLite insertion
def test_01_02_plc_collection_and_sqlite_insert(isolated_env):
    store, _, db_path = isolated_env
    uuid1 = store.insert_pump_record(_sample_pump_payload())
    uuid2 = store.insert_diesel_fuel_record(76.5)
    uuid3 = store.insert_alert_record("Domestic Pump 1 has started", 3)

    assert uuid1 and uuid2 and uuid3
    counts = store.get_pending_counts()
    assert counts == {"pump_records": 1, "diesel_fuel_records": 1, "alert_records": 1}

    with sqlite3.connect(str(db_path)) as conn:
        mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        assert mode.lower() == "wal"


# 3. Successful cloud synchronization
def test_03_successful_cloud_sync(isolated_env):
    store, _, _ = isolated_env
    store.insert_pump_record(_sample_pump_payload())
    store.insert_diesel_fuel_record(82.25)
    store.insert_alert_record("Hydrant Main Pump has started", 1)

    fake_conn, inserted = _make_fake_mysql_conn()
    syncer = cloud_sync.CloudSyncService(sqlite_store=store, sync_interval_seconds=300)

    with patch.object(database, "connect_with_retry", return_value=fake_conn):
        summary = syncer.sync_once()

    assert summary["uploaded"] == 3
    assert summary["failed"] == 0
    assert summary["cloud_healthy"] is True
    assert store.get_pending_counts() == {
        "pump_records": 0,
        "diesel_fuel_records": 0,
        "alert_records": 0,
    }
    assert len(inserted) == 3


# 4 & 5. Internet disconnection & reconnection
def test_04_05_internet_disconnect_and_reconnect(isolated_env):
    store, _, _ = isolated_env
    store.insert_pump_record(_sample_pump_payload("domesticPump1", "Domestic Pump 1"))
    syncer = cloud_sync.CloudSyncService(sqlite_store=store)

    # Disconnected
    with patch.object(
        database, "connect_with_retry", side_effect=ConnectionError("Network unreachable")
    ):
        res1 = syncer.sync_once()

    assert res1["cloud_healthy"] is False
    assert res1["uploaded"] == 0
    assert store.get_pending_counts()["pump_records"] == 1

    # Add another record while offline
    store.insert_pump_record(_sample_pump_payload("domesticPump2", "Domestic Pump 2"))
    assert store.get_pending_counts()["pump_records"] == 2

    # Reconnected
    fake_conn, inserted = _make_fake_mysql_conn()
    with patch.object(database, "connect_with_retry", return_value=fake_conn):
        res2 = syncer.sync_once()

    assert res2["cloud_healthy"] is True
    assert res2["uploaded"] == 2
    assert store.get_pending_counts()["pump_records"] == 0
    assert len(inserted) == 2


# 6 & 7. Cloud database unavailable & overload (1040)
def test_06_07_cloud_unavailable_and_overload_backoff(isolated_env):
    store, _, _ = isolated_env
    store.insert_pump_record(_sample_pump_payload())

    overload_err = mysql.connector.Error(msg="Too many connections", errno=1040)
    stop_event = threading.Event()

    with patch.object(database, "get_cloud_conn_params", return_value={
        "host": "fake", "user": "u", "password": "p", "database": "bellona_db"
    }):
        with patch.object(mysql.connector, "connect", side_effect=overload_err):
            with pytest.raises(ConnectionError):
                database.connect_with_retry(max_retries=2, wait_time=0.01, stop_event=stop_event)

    # Pending record still safely preserved locally
    assert store.get_pending_counts()["pump_records"] == 1


# 8. SQLite database locking contention & thread safety
def test_08_sqlite_locking_and_concurrency(isolated_env):
    store, _, _ = isolated_env
    errors = []

    def writer(worker_idx):
        try:
            for i in range(10):
                uid = store.insert_pump_record(
                    _sample_pump_payload(f"pump_{worker_idx}", f"Pump {worker_idx} #{i}")
                )
                if not uid:
                    errors.append(f"worker {worker_idx} failed insert {i}")
        except Exception as exc:
            errors.append(str(exc))

    threads = [threading.Thread(target=writer, args=(idx,)) for idx in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    assert store.get_pending_counts()["pump_records"] == 40

    # Verify explicit lock-retry recovery when SQLite raises "database is locked" once
    real_connect = store._connect
    attempts = {"n": 0}

    def locked_once():
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise sqlite3.OperationalError("database is locked")
        return real_connect()

    with patch.object(store, "_connect", side_effect=locked_once):
        uid_retry = store.insert_pump_record(_sample_pump_payload("lockTest", "Lock Test Pump"))
    assert uid_retry is not None
    assert attempts["n"] == 2


# 9 & 14. Application restart & simulated power failure recovery
def test_09_14_restart_and_power_failure_recovery(isolated_env):
    store1, _, db_path = isolated_env
    store1.insert_pump_record(_sample_pump_payload("boosterPump1", "Booster Pump 1"))
    store1.insert_diesel_fuel_record(55.0)
    del store1

    # New instance simulating restart after sudden power loss
    store2 = local_sqlite.LocalSQLiteStore(db_path=str(db_path))
    assert store2.check_integrity() is True
    assert store2.get_pending_counts() == {
        "pump_records": 1,
        "diesel_fuel_records": 1,
        "alert_records": 0,
    }


# 10. Unexpected application exception inside main loop does not crash app
def test_10_unexpected_exception_resilience(isolated_env):
    store, logs_dir, _ = isolated_env
    stop_event = threading.Event()
    notifier = main.NotificationWorker()
    notifier.start()

    bad_plc = MagicMock()
    bad_plc.get_connection.side_effect = RuntimeError("Unexpected simulated crash")

    # Stop loop after first sleep wait
    call_count = {"n": 0}
    orig_wait = stop_event.wait

    def stop_after_one(timeout=None):
        call_count["n"] += 1
        if call_count["n"] >= 1:
            stop_event.set()
            return True
        return orig_wait(0.01)

    with patch.object(stop_event, "wait", side_effect=stop_after_one):
        main.data_retrieval_repeater(stop_event, bad_plc, store, notifier)

    notifier.stop()
    assert call_count["n"] >= 1


# 11. Partial cloud upload failure
def test_11_partial_cloud_upload_failure(isolated_env):
    store, _, _ = isolated_env
    for i in range(4):
        store.insert_pump_record(_sample_pump_payload(f"pump{i}", f"Pump {i}"))

    def fail_third_insert(sql_upper, params, call_num):
        if sql_upper.startswith("INSERT INTO") and params[0] == "pump2":
            return mysql.connector.Error(msg="Lost connection mid-batch", errno=2013)
        return None

    fake_conn, inserted = _make_fake_mysql_conn(fail_on_execute=fail_third_insert)
    syncer = cloud_sync.CloudSyncService(sqlite_store=store)

    with patch.object(database, "connect_with_retry", return_value=fake_conn):
        res = syncer.sync_once()

    # pump0 and pump1 succeeded; pump2 failed (transient), pump3 remained pending
    assert res["uploaded"] == 2
    assert res["failed"] == 1
    assert res["cloud_healthy"] is False
    assert store.get_pending_counts()["pump_records"] == 2

    pending = store.get_pending_records("pump_records")
    assert [r["pump_id"] for r in pending] == ["pump2", "pump3"]
    assert pending[0]["retry_count"] == 1


# 12. Duplicate synchronization attempt (idempotency)
def test_12_idempotent_duplicate_prevention(isolated_env):
    store, _, _ = isolated_env
    fixed_dt = "2026-12-16 12:30:00"
    store.insert_pump_record(_sample_pump_payload("domesticPump1", "Domestic Pump 1"), dt=fixed_dt)

    # Simulate cloud already contains ("domesticPump1", fixed_dt)
    fake_conn, inserted = _make_fake_mysql_conn(existing_keys={("domesticPump1", fixed_dt)})
    syncer = cloud_sync.CloudSyncService(sqlite_store=store)

    with patch.object(database, "connect_with_retry", return_value=fake_conn):
        res = syncer.sync_once()

    assert res["uploaded"] == 1
    assert len(inserted) == 0  # No duplicate INSERT executed
    assert store.get_pending_counts()["pump_records"] == 0


# 13. Multiple pending records across batches
def test_13_multiple_pending_batches(isolated_env):
    store, _, _ = isolated_env
    for i in range(12):
        store.insert_pump_record(_sample_pump_payload(f"p{i}", f"Pump {i}"))

    fake_conn, inserted = _make_fake_mysql_conn()
    syncer = cloud_sync.CloudSyncService(sqlite_store=store, batch_size=5)

    with patch.object(database, "connect_with_retry", return_value=fake_conn):
        res = syncer.sync_once()

    assert res["uploaded"] == 12
    assert len(inserted) == 12
    assert store.get_pending_counts()["pump_records"] == 0


# 15. MQTT disconnection and reconnection + bellonapumps-ask
def test_15_mqtt_disconnect_reconnect_and_ask():
    gvl.sendMqttData = False
    mqtt_service.handle_message("bellonapumps-ask", "send-data")
    assert gvl.sendMqttData is True

    mqtt_service.on_disconnect(mqtt_service.mqttc, None, None, 1)
    assert mqtt_service.is_connected() is False
    # Publishing while disconnected safely returns False without raising
    assert mqtt_service.publish("bellonapumps", "{}") is False

    with patch.object(mqtt_service.mqttc, "subscribe") as mock_sub:
        mqtt_service.on_connect(mqtt_service.mqttc, None, {}, 0)
        assert mqtt_service.is_connected() is True
        mock_sub.assert_called_once_with("bellonapumps-ask", 0)


# 16. PLC communication failure and recovery
def test_16_plc_failure_and_recovery():
    mgr = plc.PLCConnectionManager(port=851)
    mock_conn = MagicMock()
    mock_conn.read_by_name.side_effect = [
        pyads.ADSError(1861),
        True,
    ]
    with patch.object(pyads, "Connection", return_value=mock_conn):
        with pytest.raises(pyads.ADSError):
            mgr.read_by_name("5.140.131.40.1.1", "GVL.domesticPump1ActualStatus", pyads.PLCTYPE_BOOL)
        # Connection was invalidated and closed; next call re-opens and succeeds
        val = mgr.read_by_name("5.140.131.40.1.1", "GVL.domesticPump1ActualStatus", pyads.PLCTYPE_BOOL)
        assert val is True
    mgr.close_all()


# 17. Disk-space exhaustion handling
def test_17_disk_space_exhaustion(isolated_env):
    store, logs_dir, _ = isolated_env
    Usage = namedtuple("Usage", ["total", "used", "free"])
    low_usage = Usage(total=100_000_000, used=95_000_000, free=5 * 1024 * 1024)

    with patch("shutil.disk_usage", return_value=low_usage):
        free_mb = store.check_disk_space()
        assert free_mb < 20

    # Simulate SQLite disk-full OperationalError during insert
    with patch.object(
        store,
        "_connect",
        side_effect=sqlite3.OperationalError("database or disk is full"),
    ):
        res = store.insert_pump_record(_sample_pump_payload())
        assert res is None  # Never claims success when storage failed

    error_log_text = (logs_dir / "error.log").read_text(encoding="utf-8")
    assert "disk" in error_log_text.lower()


# 18. Logging, redaction, and log rotation
def test_18_logging_files_redaction_and_rotation(isolated_env):
    _, logs_dir, _ = isolated_env
    app_log = logger_config.get_logger("application")
    plc_log = logger_config.get_logger("plc")
    mqtt_log = logger_config.get_logger("mqtt")
    sqlite_log = logger_config.get_logger("sqlite")
    sync_log = logger_config.get_logger("cloud_sync")

    app_log.info("Startup test password=SuperSecret123")
    plc_log.info("PLC read test")
    mqtt_log.info("MQTT test")
    sqlite_log.info("SQLite test")
    sync_log.info("Cloud sync test")
    try:
        1 / 0
    except ZeroDivisionError:
        sync_log.error("Simulated sync traceback", exc_info=True)

    for fname in (
        "application.log",
        "plc.log",
        "mqtt.log",
        "sqlite.log",
        "cloud_sync.log",
        "error.log",
    ):
        assert (logs_dir / fname).is_file()

    app_text = (logs_dir / "application.log").read_text(encoding="utf-8")
    assert "SuperSecret123" not in app_text
    assert "***REDACTED***" in app_text

    err_text = (logs_dir / "error.log").read_text(encoding="utf-8")
    assert "ZeroDivisionError" in err_text

    # Test RotatingFileHandler rotation with small maxBytes
    rot_handler = logger_config._create_rotating_handler(
        "rotation_test.log", logging.INFO, logging.Formatter("%(message)s"), max_bytes=200, backup_count=2
    )
    rot_logger = logging.getLogger("bellone.rot_test")
    rot_logger.setLevel(logging.INFO)
    rot_logger.propagate = False
    rot_logger.addHandler(rot_handler)
    for i in range(30):
        rot_logger.info(f"Log rotation line {i} padding-text-1234567890")
    rot_handler.close()
    assert (logs_dir / "rotation_test.log.1").is_file()


# 19. Background synchronization failure does not crash worker thread
def test_19_background_sync_thread_survives_exception(isolated_env):
    store, logs_dir, _ = isolated_env
    syncer = cloud_sync.CloudSyncService(sqlite_store=store, sync_interval_seconds=1)

    with patch.object(syncer, "sync_once", side_effect=RuntimeError("Boom in sync_once")):
        syncer.start()
        time.sleep(5.5)  # Initial 5s wait + 1 failed cycle
        assert syncer.is_running() is True
        syncer.stop(timeout=3.0)

    err_text = (logs_dir / "error.log").read_text(encoding="utf-8")
    assert "Boom in sync_once" in err_text


# 20. Local database maintenance never deletes unsynced records
def test_20_maintenance_never_deletes_unsynced(isolated_env):
    store, _, db_path = isolated_env
    uid_unsynced = store.insert_pump_record(_sample_pump_payload("unsyncedPump", "Unsynced Pump"))
    uid_synced = store.insert_pump_record(_sample_pump_payload("syncedPump", "Synced Pump"))
    assert uid_unsynced and uid_synced

    old_date = (datetime.now() - timedelta(days=45)).strftime("%Y-%m-%d %H:%M:%S")
    with sqlite3.connect(str(db_path)) as conn:
        # Mark only the second record as synced 45 days ago; keep first unsynced & old
        conn.execute(
            "UPDATE pump_records SET created_at = ? WHERE record_uuid = ?;",
            (old_date, uid_unsynced),
        )
        conn.execute(
            "UPDATE pump_records SET sync_status = 1, synced_at = ? WHERE record_uuid = ?;",
            (old_date, uid_synced),
        )
        conn.commit()

    removed = store.cleanup_old_synced_records(retention_days=30)
    assert removed == 1
    assert store.get_pending_counts()["pump_records"] == 1
    assert store.run_wal_checkpoint() is True


# 21. End-to-end Screen 3 PLC repeater: hourly :30 snapshot + trip & run alerts + non-blocking
def test_21_end_to_end_repeater_snapshot_and_alerts(isolated_env):
    store, _, _ = isolated_env
    stop_event = threading.Event()
    notifier = main.NotificationWorker()
    notifier.start()

    # Simulated PLC state across 2 cycles:
    # Cycle 1 initializes lastValue; Cycle 2 triggers Flushing Pump 1 trip + minute :30 snapshot
    cycle = {"n": 0}
    fake_plc = MagicMock()
    fake_plc.get_connection.return_value = MagicMock()

    def read_side_effect(net_id, symbol_name, plc_type):
        if symbol_name == "GVL.flushingPump1TripStatus":
            return cycle["n"] >= 2
        if symbol_name == "GVL.flushingPump1ActualStatus":
            return cycle["n"] >= 2
        if symbol_name == "GVL.fuelLevel":
            return 68.4321
        if plc_type == pyads.PLCTYPE_BOOL:
            return False
        return 50

    fake_plc.read_by_name.side_effect = read_side_effect

    class FakeDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            minute = 30 if cycle["n"] >= 2 else 29
            return cls(2026, 12, 16, 14, minute, 0)

    def wait_side_effect(timeout=None):
        cycle["n"] += 1
        if cycle["n"] > 2:
            stop_event.set()
            return True
        return False

    cycle["n"] = 1
    with patch.object(main, "datetime", FakeDateTime), \
         patch.object(stop_event, "wait", side_effect=wait_side_effect), \
         patch.object(web_service, "sendBluAlertforFlushing", return_value={"data": {"id": 999}}) as mock_blu, \
         patch.object(web_service, "sendMail", return_value=True), \
         patch.object(mqtt_service, "publish", return_value=True):
        start_t = time.monotonic()
        main.data_retrieval_repeater(stop_event, fake_plc, store, notifier)
        elapsed = time.monotonic() - start_t
        notifier._queue.join()

    notifier.stop()

    assert elapsed < 2.0  # Non-blocking even with alerts & DB writes
    mock_blu.assert_called_once_with("Flushing Pump 1 has tripped")
    counts = store.get_pending_counts()
    # Cycle 2 wrote trip+run pump_records, hourly :30 pump_records, 1 diesel fuel record, and alerts
    assert counts["pump_records"] >= 1
    assert counts["diesel_fuel_records"] == 1
    assert counts["alert_records"] >= 2

