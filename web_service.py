"""
HTTP web service helpers for Bellone (Screen 3):
    - AWS zone data & param data APIs
    - Email alert API (sendMail)
    - Blu App service request alerts (Domestic category 291, Flushing category 292)

Adds explicit HTTP timeouts and structured logging so network issues do not hang
or crash the application.
"""

import json

import requests

import gvl
from logger_config import get_logger

app_log = get_logger("application")

TEMPERATURE_RECIEPT_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/receive-temperature-data"
ZONE_DATA_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-zone-data"
PARAM_DATA_SEND_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-param-data"
BLU_APP_URL = "https://pay.bluapps.in/api/addnewsr.php"
BLU_APP_AUTHKEY = "038692fa-25dd-11ee-be56-0242ac120002"

DEFAULT_HTTP_TIMEOUT = 10


def get_zone_data() -> bool:
    app_log.info(
        f"Connecting to AWS for zone data (client_id={gvl.client_id}, "
        f"location_id={gvl.location_id}, zone_id={gvl.zone_id})..."
    )
    data_json = {
        "client_id": gvl.client_id,
        "location_id": gvl.location_id,
        "zone_id": gvl.zone_id,
    }
    try:
        r = requests.post(
            url=ZONE_DATA_URL,
            json=data_json,
            verify=False,
            timeout=DEFAULT_HTTP_TIMEOUT,
        )
        r.raise_for_status()
        data = r.json()
    except requests.RequestException as exc:
        app_log.error(f"Error fetching zone data from AWS: {exc}")
        return False
    except ValueError as exc:
        app_log.error(f"Invalid JSON received from AWS zone API: {exc}")
        return False

    if not data.get("dataAvailable"):
        app_log.warning("No zone data available from the AWS server.")
        return False

    zone_payload = data.get("data", {})
    gvl.zone_name = zone_payload.get("zone_name", "")
    gvl.controller_net_id = zone_payload.get("controller_address", "")
    gvl.controller_port = zone_payload.get("controller_port", gvl.controller_port)

    app_log.info(
        f"Zone loaded: {gvl.zone_name} ({gvl.controller_net_id}:{gvl.controller_port})"
    )

    if "mqttData" not in zone_payload:
        app_log.error("MQTT Data not available from AWS.")
        return False
    gvl.mqtt_broker_details = zone_payload["mqttData"]

    if "parameter_list" not in zone_payload:
        app_log.error("parameter_list not available from AWS.")
        return False
    gvl.parameter_list = zone_payload["parameter_list"]
    return True


def _send_blu_alert(description: str, category_id: int) -> dict | None:
    app_log.info(f"Sending alert to Blu App (category_id={category_id}): {description}")
    send_data = {
        "owntype": "O",
        "building": "Bellona",
        "wing": "",
        "unitno": "000",
        "name": "Octopus",
        "mobile": "0000000000",
        "email": "octopus-alerts@octopusio.io",
        "category_id": category_id,
        "description": description,
        "authkey": BLU_APP_AUTHKEY,
    }

    try:
        response = requests.post(
            BLU_APP_URL,
            headers={"Content-Type": "application/json"},
            data=json.dumps(send_data),
            timeout=DEFAULT_HTTP_TIMEOUT,
        )
        response.raise_for_status()
        app_log.info(f"Blu App response status={response.status_code}: {response.text}")
        return response.json()
    except requests.RequestException as err:
        app_log.error(f"Error sending alert to Blu App: {err}")
        return None
    except json.JSONDecodeError:
        app_log.error("Invalid JSON received from Blu App.")
        return None


def sendBluAlertforDomestic(description: str) -> dict | None:
    return _send_blu_alert(description, category_id=291)


def sendBluAlertforFlushing(description: str) -> dict | None:
    return _send_blu_alert(description, category_id=292)


def send_param_data(param_id, param_value) -> bool:
    app_log.debug(f"Sending param data to AWS ({param_id}, {param_value})")
    data_json = {"param_id": param_id, "param_value": param_value}
    try:
        r = requests.post(
            url=PARAM_DATA_SEND_URL,
            json=data_json,
            headers={"Connection": "close"},
            timeout=DEFAULT_HTTP_TIMEOUT,
        )
        r.raise_for_status()
        return True
    except requests.RequestException as exc:
        app_log.error(f"Error sending param data ({param_id}) to AWS: {exc}")
        return False


def send_device_type_data(payload) -> None:
    app_log.debug(f"Sending data for device type: {payload}")


def sendMail(subject: str, body: str, recipients: str) -> bool:
    data = {
        "quantumEmailAlert": True,
        "username": gvl.email_details["username"],
        "password": gvl.email_details["password"],
        "emailSubject": subject,
        "emailBody": body,
        "recipients": recipients,
    }
    try:
        response = requests.post(
            gvl.email_details["url"],
            json=data,
            timeout=DEFAULT_HTTP_TIMEOUT,
        )
        response.raise_for_status()
        app_log.info(f"Email sent successfully: '{subject}'")
        return True
    except requests.RequestException as exc:
        app_log.error(f"Error while sending email '{subject}': {exc}")
        return False
