"""
MQTT communication service for Bellone (Screen 3).

Preserves Bellone MQTT topics:
    - Subscribes: "bellonapumps-ask" (payload "send-data" triggers gvl.sendMqttData = True)
    - Publishes : device_type['mqtt_topic'] ("bellonapumps") and "bellona_alerts"

Fixes Screen 2 issues:
    - Compatible with paho-mqtt 2.x (CallbackAPIVersion.VERSION1) and 1.x
    - Configures username/password and TLS BEFORE connect()
    - Attaches on_disconnect callback and uses paho automatic reconnect
    - Non-blocking background connect retry so offline internet never blocks PLC collection
"""

import ssl
import threading

import paho.mqtt.client as mqtt

import gvl
from logger_config import get_logger

mqtt_log = get_logger("mqtt")
_unexpected_log = get_logger("unexpected")

_tls_configured = False
_connected_flag = False
_loop_started = False
_connect_lock = threading.Lock()
_reconnect_thread: threading.Thread | None = None
_stop_event = threading.Event()
_placeholder_warned = False


def handle_message(topic: str, payload: str) -> None:
    try:
        if topic == "bellonapumps-ask":
            mqtt_log.info("Received data request from MQTT client on topic 'bellonapumps-ask'.")
            if payload == "send-data":
                gvl.sendMqttData = True
    except Exception as exc:
        mqtt_log.error(f"Error in handle_message('{topic}'): {exc}", exc_info=True)


def on_connect(client, userdata, flags, reason_code, properties=None):
    global _connected_flag
    is_ok = (reason_code == 0) if isinstance(reason_code, int) else (not reason_code.is_failure)
    if is_ok:
        _connected_flag = True
        mqtt_log.info(
            f"Connected to MQTT broker (reason_code={reason_code}). Subscribing to 'bellonapumps-ask'."
        )
        try:
            client.subscribe("bellonapumps-ask", 0)
        except Exception as exc:
            mqtt_log.error(f"Failed to subscribe to 'bellonapumps-ask': {exc}", exc_info=True)
    else:
        _connected_flag = False
        mqtt_log.error(f"MQTT connection rejected with reason_code={reason_code}.")


def on_disconnect(client, userdata, disconnect_flags, reason_code=0, properties=None):
    global _connected_flag
    _connected_flag = False
    is_clean = (reason_code == 0) if isinstance(reason_code, int) else (str(reason_code) == "Normal disconnection")
    if is_clean:
        mqtt_log.info("MQTT client disconnected cleanly.")
    else:
        mqtt_log.warning(
            f"Unexpected MQTT disconnection (reason_code={reason_code}). Paho loop will attempt reconnect."
        )


def on_message(client, obj, msg):
    try:
        payload = msg.payload.decode("utf-8", errors="replace")
        handle_message(msg.topic, payload)
    except Exception as exc:
        mqtt_log.error(
            f"Error handling MQTT message on topic '{getattr(msg, 'topic', '?')}': {exc}",
            exc_info=True,
        )


def on_publish(client, obj, mid, reason_code=None, properties=None):
    mqtt_log.debug(f"MQTT message published (mid={mid}).")


def on_subscribe(client, obj, mid, reason_code_list, properties=None):
    mqtt_log.info(f"MQTT subscribed (mid={mid}, reason_codes={reason_code_list}).")


def on_log(client, obj, level, string):
    mqtt_log.debug(f"paho-mqtt: {string}")


def _create_client() -> mqtt.Client:
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    else:
        client = mqtt.Client()

    client.on_message = on_message
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_publish = on_publish
    client.on_subscribe = on_subscribe
    client.reconnect_delay_set(min_delay=2, max_delay=60)
    return client


mqttc = _create_client()


def _is_broker_configured(details: dict) -> bool:
    global _placeholder_warned
    host = (details or {}).get("server_url", "")
    port = (details or {}).get("port")
    is_placeholder = getattr(gvl, "is_placeholder_value", lambda v: not bool(str(v or "").strip()))
    if is_placeholder(host) or not port:
        if not _placeholder_warned:
            _placeholder_warned = True
            mqtt_log.error(
                f"MQTT broker host/port missing or placeholder ({host!r}:{port}); "
                "MQTT disabled until configured."
            )
        return False
    _placeholder_warned = False
    return True


def _configure_credentials_and_tls() -> bool:
    global _tls_configured
    details = gvl.mqtt_broker_details or {}
    if not _is_broker_configured(details):
        return False

    try:
        port = int(details.get("port"))
    except (TypeError, ValueError) as exc:
        mqtt_log.error(f"Invalid MQTT port ({details.get('port')!r}): {exc}")
        return False

    user = details.get("user")
    password = details.get("pass")
    if user:
        mqttc.username_pw_set(user, password)

    use_tls = details.get("tls")
    if use_tls is None:
        use_tls = port != 1883

    if use_tls and not _tls_configured:
        try:
            mqttc.tls_set(tls_version=ssl.PROTOCOL_TLSv1_2)
            _tls_configured = True
        except ValueError:
            # Already configured
            _tls_configured = True
        except Exception as exc:
            mqtt_log.error(f"Failed configuring MQTT TLS: {exc}", exc_info=True)
            return False
    return True


def _try_connect_once() -> bool:
    global _loop_started
    with _connect_lock:
        if not _configure_credentials_and_tls():
            return False
        details = gvl.mqtt_broker_details or {}
        host = str(details.get("server_url", "")).strip()
        try:
            port = int(details["port"])
            mqttc.connect(host, port, keepalive=60)
            if not _loop_started:
                mqttc.loop_start()
                _loop_started = True
            mqtt_log.info(f"MQTT connection initiated to {host}:{port}.")
            return True
        except Exception as exc:
            mqtt_log.error(f"Unable to connect to MQTT broker ({host}:{details.get('port')}): {exc}")
            return False


def _background_connect_loop() -> None:
    delay = 5
    while not _stop_event.is_set():
        try:
            if _connected_flag:
                return
            details = gvl.mqtt_broker_details or {}
            if not _is_broker_configured(details):
                return
            if _try_connect_once():
                return
            mqtt_log.info(f"Retrying MQTT connection in {delay}s...")
        except Exception as exc:
            _unexpected_log.error(
                f"Unexpected error in MqttReconnectWorker: {exc}", exc_info=True
            )
            mqtt_log.error(f"Unexpected error in MqttReconnectWorker: {exc}", exc_info=True)

        if _stop_event.wait(delay):
            return
        delay = min(delay * 2, 60)


def connect() -> bool:
    """
    Attempt immediate MQTT connection; if broker/internet is unreachable, start
    a background retry thread so main PLC data collection is NEVER blocked.
    """
    global _reconnect_thread
    _stop_event.clear()
    if not _is_broker_configured(gvl.mqtt_broker_details or {}):
        return False

    if _try_connect_once():
        return True

    if _reconnect_thread is None or not _reconnect_thread.is_alive():
        _reconnect_thread = threading.Thread(
            target=_background_connect_loop,
            name="MqttReconnectWorker",
            daemon=True,
        )
        _reconnect_thread.start()
    return False


def ensure_connected() -> None:
    """Watchdog hook: restart MQTT background reconnect if disconnected and idle."""
    if _stop_event.is_set() or _connected_flag:
        return
    if not _is_broker_configured(gvl.mqtt_broker_details or {}):
        return
    if not _loop_started and (_reconnect_thread is None or not _reconnect_thread.is_alive()):
        connect()


def disconnect() -> None:
    """Cleanly stop MQTT loop and disconnect on application shutdown."""
    global _loop_started, _connected_flag
    _stop_event.set()
    _connected_flag = False
    try:
        mqttc.loop_stop()
        _loop_started = False
        mqttc.disconnect()
        mqtt_log.info("MQTT client disconnected and loop stopped.")
    except Exception as exc:
        mqtt_log.warning(f"Error while disconnecting MQTT: {exc}")


def is_connected() -> bool:
    return _connected_flag


def subscribe(topic: str) -> bool:
    try:
        mqttc.subscribe(topic, 0)
        mqtt_log.info(f"Subscribed to MQTT topic '{topic}'.")
        return True
    except Exception as exc:
        mqtt_log.error(f"Failed to subscribe to '{topic}': {exc}")
        return False


def publish(topic: str, message: str) -> bool:
    """Safely publish an MQTT message; never raises into the PLC loop."""
    if not _connected_flag:
        mqtt_log.warning(f"MQTT not connected; skipping publish to '{topic}'.")
        return False
    try:
        info = mqttc.publish(topic, message)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            mqtt_log.warning(f"MQTT publish to '{topic}' returned rc={info.rc}.")
            return False
        mqtt_log.debug(f"Published MQTT message to '{topic}'.")
        return True
    except Exception as exc:
        mqtt_log.error(f"Error publishing MQTT message to '{topic}': {exc}", exc_info=True)
        return False
