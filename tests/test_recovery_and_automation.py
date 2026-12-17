"""
Verification tests for Bellone Screen 3 automation, logging separation,
single-instance locking, reconnect backoff, crash recovery, and pumps.bat supervisor.
"""

import logging
import os
import re
import shutil
import subprocess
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


@pytest.fixture
def isolated_logs_and_db(tmp_path):
    logs_dir = tmp_path / "logs"
    db_path = tmp_path / "local_database" / "bellone.db"
    logger_config.setup_logging(logs_dir=str(logs_dir))
    store = local_sqlite.LocalSQLiteStore(db_path=str(db_path), retention_days=30)
    return store, logs_dir, db_path


def test_separate_error_log_files_and_timestamps(isolated_logs_and_db):
    _, logs_dir, _ = isolated_logs_and_db

    app_log = logger_config.get_logger("application")
    db_log = logger_config.get_logger("database")
    sqlite_log = logger_config.get_logger("sqlite")
    mqtt_log = logger_config.get_logger("mqtt")
    plc_log = logger_config.get_logger("plc")
    unexpected_log = logger_config.get_logger("unexpected")

    app_log.info("App info should not enter error log")
    app_log.error("App error marker")
    db_log.error("MySQL error marker")
    sqlite_log.error("SQLite error marker")
    mqtt_log.error("MQTT error marker")
    plc_log.error("PLC error marker")
    unexpected_log.critical("Unexpected exception marker")

    expected_error_files = {
        "application_errors.log": ["App error marker"],
        "database_errors.log": ["MySQL error marker", "SQLite error marker"],
        "mqtt_errors.log": ["MQTT error marker"],
        "plc_errors.log": ["PLC error marker"],
        "unexpected_errors.log": ["Unexpected exception marker"],
        "error.log": [
            "App error marker",
            "MySQL error marker",
            "SQLite error marker",
            "MQTT error marker",
            "PLC error marker",
            "Unexpected exception marker",
        ],
    }

    ts_pattern = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} \|")
    for filename, markers in expected_error_files.items():
        path = logs_dir / filename
        assert path.is_file(), f"Missing {filename}"
        content = path.read_text(encoding="utf-8")
        for marker in markers:
            assert marker in content
        first_line = content.splitlines()[0]
        assert ts_pattern.match(first_line), f"Missing timestamp in {filename}: {first_line}"

    app_err_content = (logs_dir / "application_errors.log").read_text(encoding="utf-8")
    assert "App info should not enter error log" not in app_err_content


def test_global_unexpected_exception_hooks(isolated_logs_and_db):
    _, logs_dir, _ = isolated_logs_and_db
    logger_config._HOOKS_INSTALLED = False
    logger_config.install_global_exception_hooks()

    # Simulate uncaught main-thread exception hook invocation
    try:
        raise RuntimeError("Simulated uncaught main exception")
    except RuntimeError as exc:
        sys.excepthook(type(exc), exc, exc.__traceback__)

    # Simulate uncaught thread exception
    def _boom():
        raise ValueError("Simulated uncaught thread exception")

    t = threading.Thread(target=_boom, name="BoomTestThread")
    t.start()
    t.join(timeout=3.0)

    unexpected_text = (logs_dir / "unexpected_errors.log").read_text(encoding="utf-8")
    assert "Simulated uncaught main exception" in unexpected_text
    assert "Simulated uncaught thread exception" in unexpected_text


def test_single_instance_lock_prevents_duplicates(tmp_path):
    lock_path = str(tmp_path / "bellone.lock")
    lock1 = main.SingleInstanceLock(lock_path=lock_path)
    lock2 = main.SingleInstanceLock(lock_path=lock_path)

    assert lock1.acquire() is True
    assert lock2.acquire() is False

    lock1.release()
    assert lock2.acquire() is True
    lock2.release()


def test_database_deadlock_inline_retry_and_recovery(isolated_logs_and_db):
    store, logs_dir, _ = isolated_logs_and_db
    store.insert_pump_record(
        {
            "item_id": "domesticPump1",
            "item_name": "Domestic Pump 1",
            "parameters": {
                "RunStatus": True,
                "TripStatus": False,
                "DPStatus": False,
                "ActualStatus": True,
            },
        }
    )

    cursor = MagicMock()
    attempts = {"insert": 0}

    def execute_side_effect(sql, params=None):
        sql_u = sql.strip().upper()
        if sql_u.startswith("SELECT 1"):
            cursor._exists = False
        elif sql_u.startswith("INSERT INTO"):
            attempts["insert"] += 1
            if attempts["insert"] == 1:
                raise mysql.connector.Error(msg="Deadlock found", errno=1213)

    cursor.execute.side_effect = execute_side_effect
    cursor.fetchone.side_effect = lambda: (1,) if getattr(cursor, "_exists", False) else None

    fake_conn = MagicMock()
    fake_conn.cursor.return_value = cursor
    fake_conn.is_connected.return_value = True

    syncer = cloud_sync.CloudSyncService(sqlite_store=store)
    with patch.object(database, "QUERY_RETRY_BASE_DELAY", 0.01), \
         patch.object(database, "connect_with_retry", return_value=fake_conn):
        summary = syncer.sync_once()

    assert attempts["insert"] == 2
    assert summary["uploaded"] == 1
    assert summary["failed"] == 0
    assert summary["cloud_healthy"] is True
    assert store.get_pending_counts()["pump_records"] == 0


def test_mqtt_invalid_port_and_reconnect_recovery(isolated_logs_and_db):
    _, logs_dir, _ = isolated_logs_and_db
    orig_details = dict(gvl.mqtt_broker_details)

    try:
        # Invalid port must not crash connect() or _try_connect_once()
        gvl.mqtt_broker_details = {
            "server_url": "broker.example.com",
            "port": "not-a-number",
            "user": "u",
            "pass": "p",
            "tls": False,
        }
        assert mqtt_service._try_connect_once() is False

        # Placeholder host is cleanly rejected without crashing
        gvl.mqtt_broker_details = {
            "server_url": "PUT_BROKER_URL_HERE",
            "port": 1883,
            "user": "",
            "pass": "",
            "tls": False,
        }
        assert mqtt_service.connect() is False

        # Valid host with transient failure followed by recovery
        gvl.mqtt_broker_details = {
            "server_url": "127.0.0.1",
            "port": 1883,
            "user": "",
            "pass": "",
            "tls": False,
        }
        mqtt_service._connected_flag = False
        mqtt_service._loop_started = False
        with patch.object(
            mqtt_service.mqttc,
            "connect",
            side_effect=[OSError("Connection refused"), None],
        ), patch.object(mqtt_service.mqttc, "loop_start"):
            assert mqtt_service._try_connect_once() is False
            assert mqtt_service._try_connect_once() is True

        mqtt_err = (logs_dir / "mqtt_errors.log").read_text(encoding="utf-8")
        assert "Invalid MQTT port" in mqtt_err
    finally:
        mqtt_service.disconnect()
        gvl.mqtt_broker_details = orig_details


def test_plc_reconnect_backoff_ip_routing_and_safe_lighting(isolated_logs_and_db):
    _, logs_dir, _ = isolated_logs_and_db

    mgr = plc.PLCConnectionManager(
        port=851,
        ip_map={"5.103.234.244.1.1": "192.168.10.20"},
        min_retry_delay=0.2,
        max_retry_delay=1.0,
    )

    failing_conn = MagicMock()
    failing_conn.open.side_effect = RuntimeError("Failed to open port on AMS router.")
    healthy_conn = MagicMock()

    with patch.object(pyads, "Connection", side_effect=[failing_conn, healthy_conn]) as mock_cls:
        with pytest.raises(RuntimeError):
            mgr.get_connection("5.103.234.244.1.1")

        mock_cls.assert_called_with("5.103.234.244.1.1", 851, ip_address="192.168.10.20")

        # Immediate second call enters reconnect cooldown instead of hammering open()
        with pytest.raises(plc.PLCReconnectBackoffError):
            mgr.get_connection("5.103.234.244.1.1")

        # After cooldown elapses, reconnect succeeds
        time.sleep(0.25)
        conn = mgr.get_connection("5.103.234.244.1.1")
        assert conn is healthy_conn

    mgr.close_all()

    # Lighting helpers must never crash when plc_out is uninitialized
    orig_plc_out = plc.plc_out
    try:
        plc.plc_out = ""
        plc.setLightingAuto(True)
        plc.startLightGroup(1)
        plc.stopLightGroup(1)
    finally:
        plc.plc_out = orig_plc_out

    plc_err = (logs_dir / "plc_errors.log").read_text(encoding="utf-8")
    assert "Failed opening ADS connection" in plc_err


def test_heartbeat_and_worker_watchdog_auto_restart(isolated_logs_and_db, tmp_path):
    store, logs_dir, _ = isolated_logs_and_db
    hb_path = str(tmp_path / "heartbeat.json")

    main.write_heartbeat("running", heartbeat_path=hb_path)
    assert main.check_heartbeat_health(max_age_seconds=30.0, heartbeat_path=hb_path) is True

    main.write_heartbeat("stopped", heartbeat_path=hb_path)
    assert main.check_heartbeat_health(max_age_seconds=30.0, heartbeat_path=hb_path) is False

    # Watchdog detects dead worker and restarts it automatically
    stop_event = threading.Event()
    notifier = main.NotificationWorker()
    syncer = cloud_sync.CloudSyncService(sqlite_store=store, sync_interval_seconds=300)

    assert notifier.is_running() is False
    assert syncer.is_running() is False

    main.ensure_workers_healthy(stop_event, notifier, syncer)
    assert notifier.is_running() is True
    assert syncer.is_running() is True

    stop_event.set()
    syncer.stop(timeout=3.0)
    notifier.stop(timeout=3.0)

    unexpected_text = (logs_dir / "unexpected_errors.log").read_text(encoding="utf-8")
    assert "NotificationWorker stopped unexpectedly; restarting." in unexpected_text
    assert "CloudSyncWorker stopped unexpectedly; restarting." in unexpected_text


@pytest.mark.skipif(os.name != "nt", reason="pumps.bat is a Windows batch launcher")
def test_pumps_bat_auto_restart_and_crash_loop_guard(tmp_path):
    bat_copy = tmp_path / "pumps.bat"
    shutil.copyfile(os.path.join(PROJECT_ROOT, "pumps.bat"), bat_copy)

    counter_file = tmp_path / "runs.txt"
    fake_main = tmp_path / "fake_main.py"
    fake_main.write_text(
        "import os, sys\n"
        f"p = r'{counter_file}'\n"
        "n = int(open(p).read()) if os.path.exists(p) else 0\n"
        "n += 1\n"
        "open(p, 'w').write(str(n))\n"
        "sys.exit(1 if n == 1 else 0)\n",
        encoding="utf-8",
    )

    env = os.environ.copy()
    env["BELLONE_ENTRY_SCRIPT"] = "fake_main.py"
    env["BELLONE_INITIAL_RETRY_DELAY"] = "1"
    env["BELLONE_MAX_RAPID_CRASHES"] = "3"

    res = subprocess.run(
        ["cmd.exe", "/c", str(bat_copy)],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res.returncode == 0
    assert counter_file.read_text(encoding="utf-8").strip() == "2"
    launcher_log = (tmp_path / "logs" / "launcher.log").read_text(encoding="utf-8")
    assert "crashed with exit code 1" in launcher_log
    assert "exited cleanly (code=0" in launcher_log

    # Now verify crash-loop guard stops infinite restarts after max rapid crashes
    counter_file.unlink()
    fake_main.write_text(
        "import os, sys\n"
        f"p = r'{counter_file}'\n"
        "n = int(open(p).read()) if os.path.exists(p) else 0\n"
        "n += 1\n"
        "open(p, 'w').write(str(n))\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    env["BELLONE_MAX_RAPID_CRASHES"] = "2"
    res_loop = subprocess.run(
        ["cmd.exe", "/c", str(bat_copy)],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_loop.returncode == 1
    assert counter_file.read_text(encoding="utf-8").strip() == "2"
    launcher_log = (tmp_path / "logs" / "launcher.log").read_text(encoding="utf-8")
    assert "Crash-loop protection triggered" in launcher_log

    # Verify exit code 3 (duplicate instance) exits immediately without restarting
    counter_file.unlink()
    fake_main.write_text(
        "import os, sys\n"
        f"p = r'{counter_file}'\n"
        "n = int(open(p).read()) if os.path.exists(p) else 0\n"
        "n += 1\n"
        "open(p, 'w').write(str(n))\n"
        "sys.exit(3)\n",
        encoding="utf-8",
    )
    res_dup = subprocess.run(
        ["cmd.exe", "/c", str(bat_copy)],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res_dup.returncode == 3
    assert counter_file.read_text(encoding="utf-8").strip() == "1"


def test_repeated_error_filter_prevents_log_flooding():
    filt = logger_config.RepeatedErrorFilter(cooldown_seconds=0.2)
    rec1 = logging.LogRecord("bellone.plc", logging.ERROR, "plc.py", 10, "PLC timeout", (), None)
    rec2 = logging.LogRecord("bellone.plc", logging.ERROR, "plc.py", 10, "PLC timeout", (), None)
    rec3 = logging.LogRecord("bellone.plc", logging.ERROR, "plc.py", 10, "PLC timeout", (), None)

    assert filt.filter(rec1) is True
    assert filt.filter(rec2) is False
    assert filt.filter(rec3) is False

    time.sleep(0.25)
    rec4 = logging.LogRecord("bellone.plc", logging.ERROR, "plc.py", 10, "PLC timeout", (), None)
    assert filt.filter(rec4) is True
    assert "repeated 2 more time(s)" in rec4.getMessage()


def test_watchdog_detects_hung_main_loop(isolated_logs_and_db, tmp_path):
    stop_event = threading.Event()
    notifier = MagicMock()
    notifier.is_running.return_value = True
    sync_service = MagicMock()
    sync_service.is_running.return_value = True

    hb_file = tmp_path / "heartbeat.json"
    hung_calls = []

    main._main_loop_started.set()
    with main._beat_lock:
        main._last_loop_beat = time.monotonic() - 10.0

    try:
        with patch.object(main, "HEARTBEAT_FILE_PATH", str(hb_file)), patch.object(
            main.mqtt, "ensure_connected"
        ):
            main._heartbeat_loop(
                stop_event,
                notifier,
                sync_service,
                hang_timeout=1.0,
                on_hang=lambda elapsed: hung_calls.append(elapsed),
            )
    finally:
        main._main_loop_started.clear()
        main._update_main_loop_beat()

    assert len(hung_calls) == 1
    assert hung_calls[0] > 1.0
    assert "hung" in hb_file.read_text(encoding="utf-8")


def test_poisoned_row_does_not_block_newer_pending_rows(isolated_logs_and_db):
    store, _, _ = isolated_logs_and_db
    store.insert_alert_record("Poisoned alert", 1)
    store.insert_alert_record("Healthy alert", 3)

    for _ in range(10):
        store.record_sync_failure("alert_records", 1, "Bad data")

    pending = store.get_pending_records("alert_records", limit=10)
    assert [row["id"] for row in pending] == [2, 1]


def test_legacy_local_to_aws_sync_delegates_without_hardcoded_creds():
    import local_to_aws_data_sync

    with patch("cloud_sync.CloudSyncService") as mock_cls:
        mock_cls.return_value.sync_once.return_value = {
            "uploaded": 2,
            "failed": 0,
            "cloud_healthy": True,
        }
        res = local_to_aws_data_sync.sync_records()
    assert res["uploaded"] == 2
    mock_cls.return_value.sync_once.assert_called_once()


def test_cloud_conn_params_accepted_by_real_mysql_connector(monkeypatch):
    monkeypatch.setenv("BELLONE_DB_HOST", "127.0.0.1")
    monkeypatch.setenv("BELLONE_DB_PORT", "1")
    monkeypatch.setenv("BELLONE_DB_USER", "test_user")
    monkeypatch.setenv("BELLONE_DB_PASSWORD", "test_pass")
    monkeypatch.setenv("BELLONE_DB_NAME", "bellona_db")

    params = database.get_cloud_conn_params()
    assert params["connection_timeout"] == database.DEFAULT_CONNECT_TIMEOUT
    params["connection_timeout"] = 1

    # Must raise mysql.connector.Error (connection refused), NOT AttributeError/TypeError
    with pytest.raises(mysql.connector.Error):
        mysql.connector.connect(**params)
