"""
Legacy MongoDB helper (unused in Bellone Screen 3; SQLite in local_sqlite.py is active).
Updated with logging, timeouts, and error handling so no print() or bare except remains.
"""

import datetime
import pymongo
from logger_config import get_logger

sqlite_log = get_logger("sqlite")


def _get_collection():
    client = pymongo.MongoClient(
        "mongodb://localhost:27017/",
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
    )
    db = client["bellona_local"]
    return client, db["bellona_monitoring_log"]


def insert_param_record(
    device_id, device_name, param_id, param_name, value, setpoint_low, setpoint_high, isAlarm
):
    client = None
    try:
        client, mycol = _get_collection()
        dt = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        mydict = {
            "device_id": device_id,
            "device_name": device_name,
            "param_id": param_id,
            "param_name": param_name,
            "value": value,
            "dt": dt,
            "setpoint_low": setpoint_low,
            "setpoint_high": setpoint_high,
            "isAlarm": isAlarm,
        }
        res = mycol.insert_one(mydict)
        sqlite_log.info(f"Inserted legacy mongo record id={res.inserted_id}")
        return res.inserted_id
    except Exception as exc:
        sqlite_log.error(f"Mongo insert_param_record failed: {exc}", exc_info=True)
        return None
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


def get_all_records():
    client = None
    try:
        client, mycol = _get_collection()
        return list(mycol.find())
    except Exception as exc:
        sqlite_log.error(f"Mongo get_all_records failed: {exc}", exc_info=True)
        return []
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


def delete_record_by_id(record_id):
    client = None
    try:
        client, mycol = _get_collection()
        mycol.delete_one({"_id": record_id})
        sqlite_log.info(f"Deleted legacy mongo record id={record_id}")
    except Exception as exc:
        sqlite_log.error(f"Mongo delete_record_by_id failed: {exc}", exc_info=True)
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
