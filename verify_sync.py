"""
Diagnostic verification tool for Bellone Screen 3 SQLite -> MySQL sync.

Usage:
    python verify_sync.py                         # Read-only status check (SQLite + MySQL)
    python verify_sync.py --insert-test-row       # Insert 1 test row into local SQLite
    python verify_sync.py --sync-now              # Run 1 immediate SQLite -> MySQL sync cycle
    python verify_sync.py --insert-test-row --sync-now

To test against the MySQL Workbench table `bellone_s2_pump_test`, set either:
    BELLONE_PUMP_TABLE=bellone_s2_pump_test
or in config.json:
    "database": { ..., "pump_table": "bellone_s2_pump_test" }
"""

import argparse
from datetime import datetime
import sys

import cloud_sync
import database as cloud_db
from local_sqlite import get_sqlite_store
from logger_config import setup_logging


def check_local_sqlite(store) -> dict:
    print("=== Local SQLite Status ===")
    print(f"DB Path      : {store.db_path}")
    print(f"Integrity OK : {store.check_integrity()}")
    pending = store.get_pending_counts()
    print(f"Pending Rows : {pending}")
    return pending


def check_cloud_mysql(table_name: str) -> bool:
    print("\n=== Cloud MySQL Status ===")
    print(f"Target Pump Table : {table_name}")
    params = cloud_db.get_cloud_conn_params()
    if not params:
        print(
            "MySQL Config      : MISSING or placeholder credentials "
            "(update config.json or set BELLONE_DB_* env vars)."
        )
        return False

    conn = None
    cursor = None
    try:
        conn = cloud_db.connect_with_retry(max_retries=1, wait_time=1.0)
        cursor = conn.cursor(dictionary=True)
        cursor.execute(
            "SELECT COUNT(*) AS cnt FROM information_schema.tables "
            "WHERE table_schema = DATABASE() AND table_name = %s",
            (table_name,),
        )
        exists = (cursor.fetchone() or {}).get("cnt", 0) > 0
        if not exists:
            print(
                f"Table Check       : '{table_name}' DOES NOT EXIST in database "
                f"'{params['database']}'. Run sql/bellone_s2_pump_test.sql in MySQL Workbench."
            )
            return False

        cursor.execute(f"SELECT COUNT(*) AS total_rows, MAX(dt) AS latest_dt FROM {table_name}")
        stats = cursor.fetchone() or {}
        print(f"Connection        : OK ({params['host']}:{params['port']}/{params['database']})")
        print(f"Total Rows        : {stats.get('total_rows', 0)}")
        print(f"Latest Record dt  : {stats.get('latest_dt')}")

        cursor.execute(
            f"SELECT pump_id, pump_name, run_status, trip_status, DP_status, actual_status, dt "
            f"FROM {table_name} ORDER BY dt DESC LIMIT 5"
        )
        rows = cursor.fetchall()
        if rows:
            print("Latest 5 Rows:")
            for row in rows:
                print(f"  - {row}")
        return True
    except Exception as exc:
        print(f"Connection/Query  : FAILED -> {exc}")
        return False
    finally:
        cloud_db._safe_close(cursor, conn)


def insert_test_pump_row(store) -> str | None:
    payload = {
        "item_id": "testPumpVerify",
        "item_name": "Test Verification Pump",
        "parameters": {
            "RunStatus": True,
            "TripStatus": False,
            "DPStatus": False,
            "ActualStatus": True,
        },
    }
    dt_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    uid = store.insert_pump_record(payload, dt=dt_str)
    print(f"\nInserted local test pump record: uuid={uid}, dt={dt_str}")
    return uid


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Bellone Screen 3 SQLite -> MySQL sync.")
    parser.add_argument(
        "--insert-test-row",
        action="store_true",
        help="Insert one test pump record (item_id=testPumpVerify) into local SQLite.",
    )
    parser.add_argument(
        "--sync-now",
        action="store_true",
        help="Run one immediate synchronization cycle from SQLite to MySQL.",
    )
    parser.add_argument(
        "--table",
        default="",
        help="Override target pump table for this check (e.g. bellone_s2_pump_test).",
    )
    args = parser.parse_args()

    setup_logging()
    if args.table:
        import os

        os.environ["BELLONE_PUMP_TABLE"] = args.table

    store = get_sqlite_store()
    table_name = cloud_db.get_pump_table_name()

    check_local_sqlite(store)

    if args.insert_test_row:
        uid = insert_test_pump_row(store)
        if not uid:
            print("ERROR: Failed to insert test record into local SQLite.")
            return 1

    if args.sync_now:
        print("\n=== Running One Immediate Sync Cycle ===")
        syncer = cloud_sync.CloudSyncService(
            sqlite_store=store,
            sync_interval_seconds=cloud_sync.get_configured_sync_interval(),
        )
        summary = syncer.sync_once()
        print(f"Sync Summary: {summary}")

    cloud_ok = check_cloud_mysql(table_name)
    return 0 if cloud_ok else 1


if __name__ == "__main__":
    sys.exit(main())
