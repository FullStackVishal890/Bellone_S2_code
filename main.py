"""
Bellone Screen 3 - Main Edge Application.

Key architectural improvements over Screen 2:
    1. Local-First SQLite Storage: Every pump, diesel fuel, and alert record is
       persisted immediately to local_database/bellone.db (WAL + synchronous=FULL).
    2. Independent 5-Minute Cloud Sync: CloudSyncService runs in a background
       thread so internet outages or AWS RDS slowdowns NEVER block PLC reads.
    3. Non-Blocking Notifications: Email, Telegram, and Blu App requests run in
       a dedicated NotificationWorker queue with timeouts.
    4. Multi-File Component Logging: Separate rotating logs in logs/ for
       application, plc, mqtt, sqlite, cloud_sync, and error.
    5. Safe PLC Connection Reuse: Persistent connections per Net ID with clean
       invalidation/reconnection and shutdown cleanup.
"""

from datetime import datetime
import json
import os
import queue
import signal
import sys
import threading
import time

import pyads

import cloud_sync
import database
import gvl
import local_sqlite
from logger_config import get_logger, install_global_exception_hooks, setup_logging
import mqtt_service as mqtt
import plc
import web_service as ws

setup_logging()
install_global_exception_hooks()
app_log = get_logger("application")
plc_log = get_logger("plc")
unexpected_log = get_logger("unexpected")

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
LOCK_FILE_PATH = os.path.join(PROJECT_DIR, "local_database", "bellone.lock")
HEARTBEAT_FILE_PATH = os.path.join(PROJECT_DIR, "local_database", "heartbeat.json")

EXIT_OK = 0
EXIT_CRASH = 1
EXIT_ALREADY_RUNNING = 3

MAIN_LOOP_HANG_TIMEOUT = float(os.environ.get("BELLONE_HANG_TIMEOUT_SECONDS", "120"))
_beat_lock = threading.Lock()
_last_loop_beat = time.monotonic()
_main_loop_started = threading.Event()


def _update_main_loop_beat() -> None:
    global _last_loop_beat
    with _beat_lock:
        _last_loop_beat = time.monotonic()


def _get_main_loop_beat() -> float:
    with _beat_lock:
        return _last_loop_beat


def _flush_all_logs() -> None:
    import logging

    for name in (
        "bellone.application",
        "bellone.plc",
        "bellone.mqtt",
        "bellone.sqlite",
        "bellone.cloud_sync",
        "bellone.database",
        "bellone.unexpected",
    ):
        for handler in logging.getLogger(name).handlers:
            try:
                handler.flush()
            except Exception:
                pass
TELEGRAM_DIR = os.path.join(PROJECT_DIR, "..", "telegram")
if TELEGRAM_DIR not in sys.path:
    sys.path.append(TELEGRAM_DIR)

try:
    import telegram_send_message
    TELEGRAM_AVAILABLE = True
    app_log.info("Telegram module imported successfully.")
except Exception as exc:
    telegram_send_message = None
    TELEGRAM_AVAILABLE = False
    app_log.warning(f"Telegram module not available ({exc}); Telegram alerts will be skipped.")

TELEGRAM_CHAT_ID = "-1002206617641"
DEFAULT_TELEGRAM_IMG = (
    os.path.join(PROJECT_DIR, "pump.jpg")
    if os.path.isfile(os.path.join(PROJECT_DIR, "pump.jpg"))
    else "pump.jpg"
)

TRIP_EMAIL_RECIPIENTS = (
    "pratikyadav6895@gmail.com,gautam@claypot.in, chauhan@claypot.in, "
    "nambiar.abhilash@proton.me,tech-assist@claypot.in, sujata@claypot.in, "
    "yogesh@claypot.in, assurance@claypot.in, nilesh@claypot.in, vishal@claypot.in"
)
COMM_EMAIL_RECIPIENTS = "gautam@claypot.in"

CRITICAL_START_ALERT_PUMPS = {
    "Hydrant Main Pump",
    "Sprinkler Main Pump",
    "Booster Pump 1",
    "Booster Pump 2",
    "Diesel Pump",
}

TANK_OVERHEAD_NET_ID = "5.140.131.40.1.1"
TANK_UNDERGROUND_NET_ID = "5.132.94.203.1.1"


def send_telegram_safe(message: str, image_path: str = DEFAULT_TELEGRAM_IMG) -> None:
    """Send a Telegram alert without ever crashing the caller."""
    if not TELEGRAM_AVAILABLE or telegram_send_message is None:
        app_log.debug("Skipping Telegram alert (telegram_send_message module unavailable).")
        return
    try:
        telegram_send_message.send_to_telegram(message, image_path, TELEGRAM_CHAT_ID)
    except Exception as exc:
        app_log.error(f"Failed to send Telegram alert: {exc}", exc_info=True)


def build_email_html(header_title: str, body_html: str) -> str:
    return (
        "<html><body>"
        "<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' "
        "cellpadding='15' style='border-radius:15px'>"
        "<tr style='background-color:black;color:#fff' class='tableheader'>"
        f"<th colspan='3'>{header_title}</th>"
        "</tr>"
        f"<tr><td style='background-color:orange;color:#fff'><b>{body_html}</b></td></tr>"
        "</table>"
        "<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' "
        "src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
        "&nbsp; &nbsp; <img id='logoImg' "
        "src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' "
        "style='width:150px;height:auto;align:center;'/>"
        "<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
        "<span class='smallText lighText' style='font-size:.9em;color:grey;'>"
        "This is an automated email from the Octopus system. Please do not reply to this email."
        "</span></body></html>"
    )


class NotificationWorker:
    """
    Runs outbound Email, Telegram, and Blu App notifications in a background
    thread so slow HTTP calls never delay the 1-second PLC polling loop.
    """

    def __init__(self, max_queue_size: int = 200):
        self._queue: queue.Queue = queue.Queue(maxsize=max_queue_size)
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="NotificationWorker",
            daemon=True,
        )
        self._thread.start()
        app_log.info("NotificationWorker started.")

    def is_running(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        app_log.info("NotificationWorker stopped.")

    def enqueue(self, task_fn, *args, **kwargs) -> None:
        try:
            self._queue.put_nowait((task_fn, args, kwargs))
        except queue.Full:
            app_log.error("Notification queue is full; dropping oldest/new notification task.")

    def _run(self) -> None:
        while not self._stop_event.is_set() or not self._queue.empty():
            try:
                try:
                    item = self._queue.get(timeout=1.0)
                except queue.Empty:
                    continue

                if item is None:
                    self._queue.task_done()
                    break

                task_fn, args, kwargs = item
                try:
                    task_fn(*args, **kwargs)
                except Exception as exc:
                    app_log.error(f"Error in NotificationWorker task: {exc}", exc_info=True)
                finally:
                    self._queue.task_done()
            except Exception as exc:
                unexpected_log.error(
                    f"Unexpected error in NotificationWorker loop: {exc}", exc_info=True
                )


def _notify_comm_or_sensor_error(
    subject: str,
    header_title: str,
    email_body_html: str,
    recipients: str,
    telegram_message: str,
) -> None:
    ws.sendMail(subject, build_email_html(header_title, email_body_html), recipients)
    send_telegram_safe(telegram_message)


def _notify_trip_event(
    sqlite_store: local_sqlite.LocalSQLiteStore,
    item_name: str,
    tripped: bool,
    formatted_time: str,
    formatted_hr_min: str,
) -> None:
    if tripped:
        subject = "Bellona pump trip alert"
        ticket_id = "N/A"
        blu_app_response = None
        try:
            description = f"{item_name} has tripped"
            name_lower = item_name.lower()
            if "domestic" in name_lower:
                blu_app_response = ws.sendBluAlertforDomestic(description)
            elif "flush" in name_lower:
                blu_app_response = ws.sendBluAlertforFlushing(description)
            if isinstance(blu_app_response, dict):
                data_obj = blu_app_response.get("data")
                if isinstance(data_obj, dict):
                    ticket_id = data_obj.get("id", "N/A")
        except Exception as exc:
            app_log.error(f"Error calling Blu App for '{item_name}': {exc}", exc_info=True)

        sqlite_store.insert_alert_record(
            f"{item_name} has tripped. Blu App ticket raised. Ticket ID: {ticket_id}",
            1,
        )
        r_status_body = f" has tripped @ {formatted_hr_min} with Ticket ID: {ticket_id}"
    else:
        subject = "Bellona pump trip reverted"
        sqlite_store.insert_alert_record(f"{item_name} trip status has been reset", 3)
        r_status_body = (
            f" which had tripped before has been reverted to normal status @ {formatted_hr_min} "
        )

    mqtt.publish("bellona_alerts", "new-alert-notification")
    dynamic_content = f"{item_name} {r_status_body} on {formatted_time}"
    email_html = build_email_html("Pump trip alert", dynamic_content)
    ws.sendMail(subject, email_html, TRIP_EMAIL_RECIPIENTS)

    telegram_message = (
        f"{dynamic_content}\n\n"
        f"<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
    )
    send_telegram_safe(telegram_message)


def _read_tank_levels_safe(
    plc_manager: plc.PLCConnectionManager, is_flushing: bool
) -> tuple[str | int, str | int]:
    """Read overhead and underground tank percentages safely for Telegram alerts."""
    if is_flushing:
        overhead_sym = "GVL.overheadFlushTankLevelPercentage"
        underground_sym = "GVL.underGroundFlushTankLevelPercentage"
    else:
        overhead_sym = "GVL.overheadDomesticTankLevelPercentage"
        underground_sym = "GVL.underGroundDomesticTankLevelPercentage"

    overhead_val: str | int = "N/A"
    underground_val: str | int = "N/A"
    try:
        overhead_val = plc_manager.read_by_name(
            TANK_OVERHEAD_NET_ID, overhead_sym, pyads.PLCTYPE_INT
        )
    except Exception as exc:
        plc_log.warning(f"Unable to read {overhead_sym}: {exc}")

    try:
        underground_val = plc_manager.read_by_name(
            TANK_UNDERGROUND_NET_ID, underground_sym, pyads.PLCTYPE_INT
        )
    except Exception as exc:
        plc_log.warning(f"Unable to read {underground_sym}: {exc}")

    return overhead_val, underground_val


def _get_tank_label(plc_var_name: str, fallback: str) -> str:
    mapping = {
        "underGroundDomesticTankDataError": "Underground Domestic Tank",
        "overheadDomesticTankDataError": "Over Head Domestic Tank",
        "underGroundFlushTankDataError": "Underground Flush Tank",
        "overheadFlushTankDataError": "Overhead Flush Tank",
        "underGroundDomesticTankCommunicationError": "Underground Domestic Tank",
        "overheadDomesticTankCommunicationError": "Over Head Domestic Tank",
        "underGroundFlushTankCommunicationError": "Underground Flush Tank",
        "overheadFlushTankCommunicationError": "Overhead Flush Tank",
    }
    return mapping.get(plc_var_name, fallback)


class SingleInstanceLock:
    """
    Cross-platform OS file lock preventing duplicate Bellone processes.
    OS automatically releases the lock even if the process crashes abruptly.
    """

    def __init__(self, lock_path: str = LOCK_FILE_PATH):
        self.lock_path = lock_path
        self._fp = None

    def acquire(self) -> bool:
        try:
            parent = os.path.dirname(os.path.abspath(self.lock_path))
            os.makedirs(parent, exist_ok=True)
            fp = open(self.lock_path, "a+", encoding="utf-8")
        except OSError as exc:
            app_log.error(f"Could not open lock file '{self.lock_path}': {exc}")
            return False
        try:
            if os.name == "nt":
                import msvcrt

                fp.seek(0)
                msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

            fp.seek(0)
            fp.truncate()
            fp.write(f"{os.getpid()}\n")
            fp.flush()
            self._fp = fp
            return True
        except OSError:
            try:
                fp.close()
            except OSError:
                pass
            return False

    def release(self) -> None:
        if self._fp is None:
            return
        try:
            if os.name == "nt":
                import msvcrt

                self._fp.seek(0)
                msvcrt.locking(self._fp.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._fp.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                self._fp.close()
            except OSError:
                pass
            self._fp = None


def write_heartbeat(status: str = "running", heartbeat_path: str | None = None) -> None:
    """Write periodic heartbeat metadata for cloud container / process healthchecks."""
    heartbeat_path = heartbeat_path or HEARTBEAT_FILE_PATH
    try:
        parent = os.path.dirname(os.path.abspath(heartbeat_path))
        os.makedirs(parent, exist_ok=True)
        payload = {
            "pid": os.getpid(),
            "status": status,
            "timestamp": time.time(),
            "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "mqtt_connected": mqtt.is_connected(),
        }
        tmp_path = f"{heartbeat_path}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
        os.replace(tmp_path, heartbeat_path)
    except Exception as exc:
        app_log.debug(f"Could not write heartbeat file: {exc}")


def check_heartbeat_health(
    max_age_seconds: float = 60.0, heartbeat_path: str | None = None
) -> bool:
    """Return True if heartbeat.json exists and was updated within max_age_seconds."""
    heartbeat_path = heartbeat_path or HEARTBEAT_FILE_PATH
    try:
        with open(heartbeat_path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        age = time.time() - float(data.get("timestamp", 0.0))
        return data.get("status") != "stopped" and age <= max_age_seconds
    except Exception:
        return False


def ensure_workers_healthy(
    stop_event: threading.Event,
    notifier: NotificationWorker,
    sync_service: cloud_sync.CloudSyncService | None = None,
) -> None:
    """Restart critical background threads if any stopped unexpectedly."""
    if stop_event.is_set():
        return
    if notifier is not None and not notifier.is_running():
        unexpected_log.error("NotificationWorker stopped unexpectedly; restarting.")
        notifier.start()
    if sync_service is not None and not sync_service.is_running():
        unexpected_log.error("CloudSyncWorker stopped unexpectedly; restarting.")
        sync_service.start()
    try:
        mqtt.ensure_connected()
    except Exception as exc:
        unexpected_log.error(f"Error checking MQTT health in watchdog: {exc}", exc_info=True)


def data_retrieval_repeater(
    stop_event: threading.Event,
    plc_manager: plc.PLCConnectionManager,
    sqlite_store: local_sqlite.LocalSQLiteStore,
    notifier: NotificationWorker,
    sync_service: cloud_sync.CloudSyncService | None = None,
) -> None:
    """Main 1-second PLC polling and local SQLite persistence loop."""
    db_written = False
    connection_lost_mailsend = False
    iteration_count = 0

    app_log.info("Starting Bellone Screen 3 main PLC polling loop.")
    _main_loop_started.set()
    _update_main_loop_beat()

    while not stop_event.is_set():
        try:
            _update_main_loop_beat()
            iteration_count += 1
            if iteration_count == 1 or iteration_count % 10 == 0:
                write_heartbeat("polling")
            if iteration_count % 30 == 0:
                ensure_workers_healthy(stop_event, notifier, sync_service)

            dt = datetime.now()
            formatted_time = dt.strftime("%a, %d %B %Y")
            formatted_hr_min = dt.strftime("%I:%M %p")

            for device_type in gvl.parameter_list:
                if stop_event.is_set():
                    break

                mqtt_obj = {"device_type": device_type["device_type"], "items": []}
                data_sendable = {"device_type": device_type["device_type"], "data": {}}

                # Check tank PLC connectivity using persistent connections (no handle leaks)
                tank_plc_ok = False
                try:
                    plc_manager.get_connection(TANK_OVERHEAD_NET_ID)
                    plc_manager.get_connection(TANK_UNDERGROUND_NET_ID)
                    tank_plc_ok = True
                    connection_lost_mailsend = False
                except plc.PLCReconnectBackoffError as exc:
                    plc_log.debug(f"Tank PLC reconnect cooling down: {exc}")
                except Exception as exc:
                    plc_log.error(f"Error in tank PLC connection: {exc}")
                    plc_manager.invalidate_connection(TANK_OVERHEAD_NET_ID)
                    plc_manager.invalidate_connection(TANK_UNDERGROUND_NET_ID)

                if not tank_plc_ok and not connection_lost_mailsend:
                    email_body_html = (
                        "Octopus pump automation system has encountered a PLC error."
                        "<br> please contact claypot personnel to investigate the issue."
                    )
                    telegram_msg = (
                        "Octopus pump automation system has encountered a PLC connection error "
                        "with Overhead / Underground Tank PLCs."
                        "\n\nPlease operate the domestic and flushing water pump in manual mode."
                        "\nAlso, please contact claypot personnel to investigate the issue."
                    )
                    notifier.enqueue(
                        _notify_comm_or_sensor_error,
                        "Pump plc connection lost",
                        "Pump communication status",
                        email_body_html,
                        COMM_EMAIL_RECIPIENTS,
                        telegram_msg,
                    )
                    connection_lost_mailsend = True

                for controller in device_type.get("controllers", []):
                    if stop_event.is_set():
                        break

                    net_id = controller.get("controller_net_id")
                    if not net_id:
                        continue
                    try:
                        plc_manager.get_connection(net_id)
                    except plc.PLCReconnectBackoffError as exc:
                        plc_log.debug(
                            f"Controller {controller.get('controller_name')} ({net_id}): {exc}"
                        )
                        continue
                    except Exception as exc:
                        plc_log.error(
                            f"Cannot connect to controller {controller.get('controller_name')} "
                            f"({net_id}): {exc}"
                        )
                        continue

                    for item in controller.get("items", []):
                        has_trip_changed = False
                        has_run_changed = False
                        mqtt_item_data = {
                            "item_id": item["id"],
                            "item_name": item["name"],
                            "parameters": {},
                        }
                        item_table_data = {"id": item["id"], "name": item["name"]}

                        for param in item["parameters"]:
                            try:
                                plc_var = param["PLCVariableName"]
                                x = plc_manager.read_by_name(
                                    net_id, f"GVL.{plc_var}", param["PLCVariableDataType"]
                                )
                                mqtt_item_data["parameters"][param["MQTTVariableName"]] = x

                                col_name = param.get("columnName")

                                if col_name == "data_error":
                                    if param["lastValue"] is not None and x != param["lastValue"]:
                                        gvl.sendMqttData = True
                                        tank = _get_tank_label(plc_var, item["name"])
                                        if x is True:
                                            sqlite_store.insert_alert_record(
                                                f"{item['name']} communication lost", 1
                                            )
                                            mqtt.publish(
                                                "bellona_alerts", "new-alert-notification"
                                            )
                                            email_body_html = (
                                                f"Octopus pump automation system has encountered a sensor error with {tank}"
                                                "<br> Please operate the domestic and flushing water pump in manual mode."
                                                "<br> Also, please contact claypot personnel to investigate the issue."
                                            )
                                            telegram_msg = (
                                                f"Octopus pump automation system has encountered a sensor error in {tank}."
                                                "\n\nPlease operate the domestic and flushing water pump in manual mode."
                                                "\nAlso, please contact claypot personnel to investigate the issue."
                                            )
                                            notifier.enqueue(
                                                _notify_comm_or_sensor_error,
                                                "Pump Automation System Error(Sensor)",
                                                "Pump communication status",
                                                email_body_html,
                                                COMM_EMAIL_RECIPIENTS,
                                                telegram_msg,
                                            )
                                    param["lastValue"] = x

                                elif col_name == "communication_error":
                                    if param["lastValue"] is not None and x != param["lastValue"]:
                                        gvl.sendMqttData = True
                                        tank = _get_tank_label(plc_var, item["name"])
                                        if x is True:
                                            sqlite_store.insert_alert_record(
                                                f"{item['name']} communication lost", 1
                                            )
                                            mqtt.publish(
                                                "bellona_alerts", "new-alert-notification"
                                            )
                                            email_body_html = (
                                                f"Octopus pump automation system has encountered a communication error with {tank}."
                                                "<br> Please operate the domestic and flushing water pump in manual mode."
                                                "<br> Also, please contact claypot personnel to investigate the issue."
                                            )
                                            telegram_msg = (
                                                f"Octopus pump automation system has encountered a communication error with {tank}."
                                                "\n\nPlease operate the domestic and flushing water pump in manual mode."
                                                "\nAlso, please contact claypot personnel to investigate the issue"
                                                f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            )
                                            notifier.enqueue(
                                                _notify_comm_or_sensor_error,
                                                "Pump Automation System Error(Communication)",
                                                "Pump communication status",
                                                email_body_html,
                                                COMM_EMAIL_RECIPIENTS,
                                                telegram_msg,
                                            )
                                    param["lastValue"] = x

                                elif col_name == "trip_status":
                                    if param["lastValue"] is not None and x != param["lastValue"]:
                                        gvl.sendMqttData = True
                                        plc_log.warning(
                                            f"Pump trip status changed for {item['name']}: {param['lastValue']} -> {x}"
                                        )
                                        has_trip_changed = True
                                        notifier.enqueue(
                                            _notify_trip_event,
                                            sqlite_store,
                                            item["name"],
                                            bool(x),
                                            formatted_time,
                                            formatted_hr_min,
                                        )
                                    param["lastValue"] = x

                                elif col_name == "actual_status":
                                    if param["lastValue"] is not None and x != param["lastValue"]:
                                        gvl.sendMqttData = True
                                        r_status = "switched ON" if x else "switched OFF"
                                        plc_log.info(f"{item['name']} {r_status}")

                                        if "domesticPump" in plc_var:
                                            oh, ug = _read_tank_levels_safe(
                                                plc_manager, is_flushing=False
                                            )
                                            tg_msg = (
                                                f"{item['name']} {r_status}"
                                                f"\n\nOverhead domestic tank water level:- {oh}%"
                                                f"\nUnderground domestic tank water level:- {ug}%"
                                                f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            )
                                            notifier.enqueue(send_telegram_safe, tg_msg)
                                        elif "flushingPump" in plc_var:
                                            oh, ug = _read_tank_levels_safe(
                                                plc_manager, is_flushing=True
                                            )
                                            tg_msg = (
                                                f"{item['name']} {r_status}"
                                                f"\n\nOverhead flushing tank water level:- {oh}%"
                                                f"\nUnderground flushing tank water level:- {ug}%"
                                                f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            )
                                            notifier.enqueue(send_telegram_safe, tg_msg)
                                        elif x is True:
                                            tg_msg = (
                                                f"{item['name']} {r_status}"
                                                f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            )
                                            notifier.enqueue(send_telegram_safe, tg_msg)

                                        has_run_changed = True

                                    param["lastValue"] = x
                                    item_table_data[col_name] = x

                                if param.get("dbWrite") and col_name:
                                    item_table_data[col_name] = x

                            except pyads.ADSError as exc:
                                plc_log.error(
                                    f"ADS error reading {param.get('PLCVariableName')} on {net_id}: {exc}"
                                )
                            except Exception as exc:
                                plc_log.error(
                                    f"Error processing {param.get('PLCVariableName')}: {exc}",
                                    exc_info=True,
                                )

                        if "Pump" in item["name"]:
                            mqtt_obj["items"].append(mqtt_item_data)

                        data_sendable["data"] = mqtt_obj

                        if has_trip_changed or has_run_changed:
                            sqlite_store.insert_pump_record(item_table_data)

                        if has_run_changed:
                            actual_status = item_table_data.get("actual_status")
                            pump_name = item_table_data["name"]
                            if actual_status:
                                alert_level = (
                                    1 if pump_name in CRITICAL_START_ALERT_PUMPS else 3
                                )
                                sqlite_store.insert_alert_record(
                                    f"{pump_name} has started", alert_level
                                )
                            else:
                                sqlite_store.insert_alert_record(
                                    f"{pump_name} switched OFF", 3
                                )
                            mqtt.publish("bellona_alerts", "new-alert-notification")

                # Hourly snapshot at minute :30 saved locally in SQLite;
                # background CloudSyncService uploads pending rows every 5 minutes.
                if dt.minute == 30:
                    if not db_written and mqtt_obj["items"]:
                        app_log.info("Minute :30 reached; storing hourly pump/diesel snapshot to SQLite.")
                        for pumps in mqtt_obj["items"]:
                            if pumps.get("item_id") == "dieselPumpFuel":
                                fuel_level = pumps.get("parameters", {}).get("fuelLevel")
                                if fuel_level is not None:
                                    sqlite_store.insert_diesel_fuel_record(round(fuel_level, 2))
                            else:
                                sqlite_store.insert_pump_record(pumps)
                        db_written = True
                else:
                    db_written = False

                if gvl.sendMqttData:
                    mqtt.publish(device_type["mqtt_topic"], json.dumps(data_sendable))
                    gvl.sendMqttData = False

        except Exception as exc:
            app_log.error(
                f"Unexpected error in main PLC loop iteration: {exc}", exc_info=True
            )
            unexpected_log.error(
                f"Unexpected error in main PLC loop iteration: {exc}", exc_info=True
            )

        stop_event.wait(1.0)


def _heartbeat_loop(
    stop_event: threading.Event,
    notifier: NotificationWorker,
    sync_service: cloud_sync.CloudSyncService,
    hang_timeout: float = MAIN_LOOP_HANG_TIMEOUT,
    on_hang=None,
) -> None:
    """Keep heartbeat fresh, restart dead workers, and exit if the main PLC loop hangs."""
    while not stop_event.is_set():
        if _main_loop_started.is_set():
            elapsed = time.monotonic() - _get_main_loop_beat()
            if elapsed > hang_timeout:
                msg = (
                    f"Main PLC polling loop hung (no heartbeat for {elapsed:.1f}s > "
                    f"{hang_timeout:.1f}s). Exiting for supervisor restart."
                )
                app_log.critical(msg)
                unexpected_log.critical(msg)
                write_heartbeat("hung")
                _flush_all_logs()
                if on_hang is not None:
                    on_hang(elapsed)
                    return
                os._exit(EXIT_CRASH)
            write_heartbeat("running")
        else:
            write_heartbeat("starting")

        ensure_workers_healthy(stop_event, notifier, sync_service)
        if stop_event.wait(15.0):
            break


def main() -> int:
    instance_lock = SingleInstanceLock()
    if not instance_lock.acquire():
        app_log.error(
            f"Another Bellone instance is already running (lock: {LOCK_FILE_PATH}); exiting."
        )
        return EXIT_ALREADY_RUNNING

    app_log.info("====================================================")
    app_log.info("Bellone Screen 3 Edge Application starting...")
    app_log.info("====================================================")

    stop_event = threading.Event()
    exit_code = EXIT_OK

    def _handle_shutdown_signal(signum, frame):
        app_log.info(f"Received signal {signum}; initiating graceful shutdown...")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _handle_shutdown_signal)
        except (ValueError, AttributeError):
            pass

    sqlite_store = None
    plc_manager = None
    notifier = None
    sync_service = None

    try:
        sqlite_store = local_sqlite.get_sqlite_store()
        test_mode = database.is_test_mode()
        targets = database.get_target_tables()
        pending_at_start = sqlite_store.get_pending_counts()
        mode_label = "TEST MODE (test tables only)" if test_mode else "PRODUCTION"

        app_log.info(f"Mode        : {mode_label} (TEST_MODE={test_mode})")
        app_log.info(f"Config      : {gvl.CONFIG_JSON_PATH}")
        app_log.info(f"Local DB    : {sqlite_store.db_path}")
        app_log.info(
            f"Pending     : pump={pending_at_start.get('pump_records', 0)}  "
            f"diesel={pending_at_start.get('diesel_fuel_records', 0)}  "
            f"alert={pending_at_start.get('alert_records', 0)}"
        )
        app_log.info(
            f"Target Tbls : pump={targets.get('pump')}  "
            f"diesel={targets.get('diesel')}  "
            f"alert={targets.get('alert')}"
        )

        plc.configure_local_ams()
        plc_manager = plc.PLCConnectionManager(port=gvl.controller_port)
        notifier = NotificationWorker()
        sync_service = cloud_sync.CloudSyncService(
            sqlite_store=sqlite_store,
            sync_interval_seconds=cloud_sync.get_configured_sync_interval(),
        )

        notifier.start()
        sync_service.start()
        mqtt.connect()
        write_heartbeat("starting")

        watchdog_thread = threading.Thread(
            target=_heartbeat_loop,
            args=(stop_event, notifier, sync_service),
            name="HealthWatchdog",
            daemon=True,
        )
        watchdog_thread.start()

        if plc.check_controller_availability(stop_event=stop_event):
            data_retrieval_repeater(
                stop_event=stop_event,
                plc_manager=plc_manager,
                sqlite_store=sqlite_store,
                notifier=notifier,
                sync_service=sync_service,
            )
    except KeyboardInterrupt:
        app_log.info("KeyboardInterrupt received; shutting down...")
        stop_event.set()
        exit_code = EXIT_OK
    except Exception as exc:
        app_log.critical(f"Fatal unhandled exception in main(): {exc}", exc_info=True)
        unexpected_log.critical(f"Fatal unhandled exception in main(): {exc}", exc_info=True)
        exit_code = EXIT_CRASH
    finally:
        stop_event.set()
        write_heartbeat("stopped")
        for label, fn in (
            ("CloudSyncWorker", lambda: sync_service.stop(timeout=10.0) if sync_service else None),
            ("NotificationWorker", lambda: notifier.stop(timeout=5.0) if notifier else None),
            ("PLC connections", lambda: plc_manager.close_all() if plc_manager else None),
            ("MQTT client", mqtt.disconnect),
            ("SQLite WAL checkpoint", lambda: sqlite_store.run_wal_checkpoint() if sqlite_store else None),
            ("Instance lock", instance_lock.release),
        ):
            try:
                fn()
            except Exception as exc:
                app_log.error(f"Error during shutdown cleanup ({label}): {exc}", exc_info=True)
        app_log.info(f"Bellone Screen 3 Edge Application stopped cleanly (exit_code={exit_code}).")
        _flush_all_logs()

    return exit_code


if __name__ == "__main__":
    if "--healthcheck" in sys.argv:
        sys.exit(0 if check_heartbeat_health() else 1)
    sys.exit(main())
