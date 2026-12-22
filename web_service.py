import json
import time
import requests
import gvl
from app_logger import get_logger

logger = get_logger(__name__)

TEMPERATURE_RECIEPT_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/receive-temperature-data"
ZONE_DATA_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-zone-data"
PARAM_DATA_SEND_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-param-data"


def get_zone_data():
    logger.info("Client ID: %s | Location ID: %s | Zone ID: %s", gvl.client_id, gvl.location_id, gvl.zone_id)
    logger.info("Connecting to AWS for zone data...")
    data_json = {"client_id": gvl.client_id, "location_id": gvl.location_id, "zone_id": gvl.zone_id}

    try:
        r = requests.post(url=ZONE_DATA_URL, json=data_json, verify=False, timeout=15)
        r.raise_for_status()
        data = r.json()
    except requests.RequestException as e:
        logger.error("HTTP error while fetching zone data from AWS: %s", e, exc_info=True)
        return False
    except ValueError as e:
        logger.error("Invalid JSON response for zone data from AWS: %s", e, exc_info=True)
        return False
    except Exception as e:
        logger.error("Unexpected error in get_zone_data: %s", e, exc_info=True)
        return False

    logger.info("Reply received from AWS server")
    if "dataAvailable" not in data or not data["dataAvailable"]:
        logger.warning("No data is available from the AWS server")
        return False

    try:
        gvl.zone_name = data["data"]["zone_name"]
        gvl.controller_net_id = data["data"]["controller_address"]
        gvl.controller_port = data["data"]["controller_port"]
        logger.info(
            "Zone Name: %s | Controller AMS NET ID: %s | Controller Port: %s",
            gvl.zone_name,
            gvl.controller_net_id,
            gvl.controller_port,
        )

        if "mqttData" not in data["data"]:
            logger.error("MQTT Data not available from AWS. Cannot continue without MQTT")
            return False
        logger.info("Setting MQTT Data...")
        gvl.mqtt_broker_details = data["data"]["mqttData"]

        if "parameter_list" not in data["data"]:
            logger.error("Devices and Parameters data (parameter_map) not available from AWS")
            return False
        logger.info("Setting Device and Parameter data...")
        gvl.parameter_list = data["data"]["parameter_list"]
        return True
    except KeyError as e:
        logger.error("Missing expected key in AWS zone data response: %s", e, exc_info=True)
        return False


def _send_blu_alert(description, category_id):
    logger.info("Sending alert to Blu App (category_id=%s): %s", category_id, description)
    blu_url = gvl.blu_app_details.get("url", "https://pay.bluapps.in/api/addnewsr.php")
    authkey = gvl.blu_app_details.get("authkey", "")
    if not authkey:
        logger.warning("Blu App authkey is not configured; skipping Blu App alert.")
        return None
    send_data = {
        "owntype": "O",
        "building": "Centaurus",
        "wing": "",
        "unitno": "000",
        "name": "Octopus",
        "mobile": "0000000000",
        "email": "octopus-alerts@octopusio.io",
        "category_id": category_id,
        "description": description,
        "authkey": authkey,
    }

    try:
        response = requests.post(
            blu_url,
            headers={"Content-Type": "application/json"},
            data=json.dumps(send_data),
            timeout=10,
        )
        response.raise_for_status()
        logger.info("Raw Blu App response: %s", response.text)
        return response.json()
    except requests.RequestException as err:
        logger.error("Error sending alert to Blu App: %s", err, exc_info=True)
        return None
    except json.JSONDecodeError:
        logger.error("Invalid JSON received from Blu App.")
        return None
    except Exception as err:
        logger.error("Unexpected error sending alert to Blu App: %s", err, exc_info=True)
        return None


def sendBluAlertforDomestic(description):
    return _send_blu_alert(description, category_id=291)


def sendBluAlertforFlushing(description):
    return _send_blu_alert(description, category_id=292)


def send_param_data(param_id, param_value):
    logger.info("Sending param data to AWS (%s, %s)", param_id, param_value)
    data_json = {"param_id": param_id, "param_value": param_value}
    try:
        r = requests.post(
            url=PARAM_DATA_SEND_URL,
            json=data_json,
            headers={"Connection": "close"},
            timeout=15,
        )
        r.raise_for_status()
        return r
    except requests.RequestException as e:
        logger.error("Failed to send param data (%s) to AWS: %s", param_id, e, exc_info=True)
        return None
    except Exception as e:
        logger.error("Unexpected error sending param data (%s) to AWS: %s", param_id, e, exc_info=True)
        return None


def send_device_type_data(payload_json):
    logger.info("Sending data for all devices of a device type to AWS: %s", payload_json)


def sendMail(subject, body, recipients):
    url = (gvl.email_details.get("url") or "").strip()
    if not url:
        logger.warning("Email API URL not configured; skipping email (subject='%s')", subject)
        return False
    if not gvl.email_details.get("username") or not gvl.email_details.get("password"):
        logger.warning("Email credentials not configured; skipping email (subject='%s')", subject)
        return False
    if isinstance(recipients, (list, tuple)):
        recipients_str = ",".join(str(r).strip() for r in recipients if str(r).strip())
    else:
        recipients_str = ",".join(r.strip() for r in str(recipients or "").split(",") if r.strip())
    if not recipients_str:
        logger.warning("No email recipients configured; skipping email (subject='%s')", subject)
        return False
    data = {
        "quantumEmailAlert": True,
        "username": gvl.email_details["username"],
        "password": gvl.email_details["password"],
        "emailSubject": subject,
        "emailBody": body,
        "recipients": recipients_str,
    }
    try:
        response = requests.post(url, json=data, timeout=15)
        if not (200 <= response.status_code < 300):
            logger.error(
                "Email API returned non-2xx status %s (subject='%s', recipients='%s', body='%s')",
                response.status_code,
                subject,
                recipients_str,
                (response.text or "")[:300],
            )
            return False
        try:
            resp_json = response.json()
            if isinstance(resp_json, dict) and (
                resp_json.get("success") is False
                or str(resp_json.get("status", "")).lower() in ("error", "fail", "failed")
                or (isinstance(resp_json.get("statusCode"), int) and resp_json["statusCode"] >= 400)
            ):
                logger.error(
                    "Email API returned failure payload (subject='%s', recipients='%s', response='%s')",
                    subject,
                    recipients_str,
                    str(resp_json)[:300],
                )
                return False
        except ValueError:
            pass
        logger.info(
            "Email sent successfully (subject='%s', recipients='%s', status=%s)",
            subject,
            recipients_str,
            response.status_code,
        )
        return True
    except requests.RequestException as e:
        logger.error("Error while sending email (subject='%s', recipients='%s'): %s", subject, recipients_str, e, exc_info=True)
        return False
    except Exception as e:
        logger.error("Unexpected error while sending email (subject='%s', recipients='%s'): %s", subject, recipients_str, e, exc_info=True)
        return False
