import os
import sys
import json
import time
import random
import signal
import threading
from datetime import datetime
import pyads
import requests

from app_logger import get_logger, flush_logs
import gvl
import plc
import mqtt_service as mqtt
import web_service as ws
import database as db

logger = get_logger("main")

_base_dir = os.path.dirname(os.path.abspath(__file__))
for _tg_dir in (
    os.path.join(_base_dir, "telegram"),
    os.path.join(_base_dir, "..", "telegram"),
):
    if os.path.isdir(_tg_dir) and _tg_dir not in sys.path:
        sys.path.append(_tg_dir)

telegram_send_message = None
try:
    logger.info("Attempting to import telegram_send_message")
    import telegram_send_message
    logger.info("Telegram module imported and connected")
except ModuleNotFoundError:
    logger.warning("Telegram module ('telegram_send_message') not found; Telegram alerts disabled")
except Exception as e:
    logger.error("Failed to import telegram_send_message: %s", e, exc_info=True)


def safe_send_telegram(message, image="pump.jpg", chat_id="-1003830730280"):
    """Send a Telegram message safely without crashing if Telegram is unavailable."""
    if telegram_send_message is None:
        logger.warning("Telegram module not available; skipping message: %s", message[:80])
        return False
    try:
        telegram_send_message.send_to_telegram(message, image, chat_id)
        return True
    except Exception as e:
        logger.error("Failed to send Telegram message: %s", e, exc_info=True)
        return False


_plc_connections = {}
_plc_lock = threading.Lock()
_last_heartbeat = time.monotonic()
_stop_event = threading.Event()
WATCHDOG_TIMEOUT_SECONDS = 120
MAX_CONSECUTIVE_LOOP_ERRORS = 10
HEARTBEAT_SUMMARY_INTERVAL_SEC = 60
DB_DOWN_ALERT_THRESHOLD_SEC = 600
DB_DOWN_ALERT_COOLDOWN_SEC = 3600
MQTT_DOWN_ALERT_THRESHOLD_SEC = 600
MQTT_DOWN_ALERT_COOLDOWN_SEC = 3600
NO_SAVE_ALERT_THRESHOLD = 3
ALERT_COOLDOWN_SEC = 3600
_last_db_down_alert_monotonic = None
_last_mqtt_down_alert_monotonic = None
_last_no_save_alert_monotonic = None
_last_pending_growth_alert_monotonic = None


def get_plc_connection(net_id, port):
    """Get an open pyads connection for net_id, reconnecting if needed."""
    with _plc_lock:
        conn = _plc_connections.get(net_id)
        if conn is not None:
            try:
                if getattr(conn, "is_open", False):
                    return conn
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass
            _plc_connections.pop(net_id, None)

        conn = pyads.Connection(net_id, port)
        conn.open()
        _plc_connections[net_id] = conn
        logger.info("Opened PLC ADS connection to %s:%s", net_id, port)
        return conn


def reset_plc_connection(net_id):
    """Close and remove a cached PLC connection so it will be reopened on next cycle."""
    with _plc_lock:
        conn = _plc_connections.pop(net_id, None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            logger.warning("Reset PLC ADS connection for %s", net_id)


def close_all_plc_connections():
    """Close all cached PLC connections."""
    with _plc_lock:
        for net_id, conn in list(_plc_connections.items()):
            try:
                conn.close()
                logger.info("Closed PLC connection for %s", net_id)
            except Exception as e:
                logger.warning("Error closing PLC connection for %s: %s", net_id, e)
        _plc_connections.clear()


def cleanup_resources():
    """Safely close PLC, database, and MQTT connections."""
    try:
        db.stop_cloud_sync_worker(timeout=5)
    except Exception as e:
        logger.warning("Error stopping cloud sync worker during cleanup: %s", e)
    close_all_plc_connections()
    try:
        db.close_connections()
    except Exception as e:
        logger.warning("Error closing DB connections during cleanup: %s", e)
    try:
        mqtt.disconnect()
    except Exception as e:
        logger.warning("Error disconnecting MQTT during cleanup: %s", e)
    flush_logs()


def _handle_shutdown_signal(signum, frame):
    """Handle SIGINT/SIGTERM for graceful shutdown."""
    logger.info("Received shutdown signal (%s); stopping service gracefully...", signum)
    _stop_event.set()


def restart_program(reason="Unhandled failure", delay=5):
    """Cleanly close resources and restart the current Python process."""
    logger.critical("Initiating self-restart in %ds. Reason: %s", delay, reason)
    _stop_event.set()
    cleanup_resources()
    time.sleep(delay)
    flush_logs()
    try:
        os.execv(sys.executable, [sys.executable] + sys.argv)
    except Exception as e:
        logger.critical("os.execv failed (%s); exiting with code 1 for batch supervisor restart", e)
        flush_logs()
        os._exit(1)


def _watchdog_loop():
    """Monitor main loop heartbeat and restart process if main loop hangs."""
    logger.info("Watchdog thread started (timeout=%ds)", WATCHDOG_TIMEOUT_SECONDS)
    while not _stop_event.is_set():
        time.sleep(10)
        if _stop_event.is_set():
            break
        elapsed = time.monotonic() - _last_heartbeat
        if elapsed > WATCHDOG_TIMEOUT_SECONDS:
            restart_program(reason=f"Watchdog timeout: main loop stalled for {elapsed:.1f}s")
            break



web_send_counter=300
web_send_threshold = 300
dbWritten = False

# dbAQILastWriteYear = None
# dbAQILastWriteMonth = None
# dbAQILastWriteDay = None
# dbAQILastWriteHour = None
# dbAQILastWriteMinute = None
check_plc_connection = None
connection_lost_mailsend = False
previous_tripstatus = None

# Add this at the top with other global variables
error_tracking = {}  # Format: {error_key: {"start_time": None, "alert_sent": False, "was_error": False}}

def check_error_persistence(item, param, x, error_code=0):
    """Check if error persists for 5 seconds and send alert only once per error occurrence.
    Returns the error message string if error is active, None otherwise."""
    global error_tracking
    
    VALID_ERROR_CODES = {1, 2, 3, 4, 5}
    
    error_messages = {
        1: "ON command issued but pump failed to start",
        2: "Flow detected (DP status TRUE) but pump is not running",
        3: "Pump is running but no flow detected (DP status FALSE)",
        4: "Booster pump actual status TRUE but run status FALSE",
        5: "Booster pump run status TRUE but actual status FALSE"
    }
    
    current_time = datetime.now().astimezone()
    error_key = f"{item['id']}_{param['PLCVariableName']}"
    
    # Initialize tracking for this error if not exists
    if error_key not in error_tracking:
        error_tracking[error_key] = {
            "start_time": None,
            "alert_sent": False,
            "was_error": False,
            "last_error_code": 0,
            "error_message": None
        }
    
    current_is_error = (x == True)
    previous_was_error = error_tracking[error_key]["was_error"]
    
    # Detect transition: False -> True (new error occurrence)
    if current_is_error and not previous_was_error:
        # Only start tracking if error code is valid
        if error_code in VALID_ERROR_CODES:
            error_tracking[error_key]["start_time"] = current_time
            error_tracking[error_key]["alert_sent"] = False
            error_tracking[error_key]["last_error_code"] = error_code
            error_tracking[error_key]["error_message"] = error_messages.get(error_code, f"Unknown error code {error_code}")
            print(f"New error detected on {item['name']} - {param['PLCVariableName']} (Code: {error_code}) at {current_time.strftime('%H:%M:%S')}")
        else:
            print(f"⚠️ Ignoring invalid error code {error_code} for {item['name']} - No alert will be sent")
            error_tracking[error_key]["error_message"] = None
    
    # Check if error is still active and 5 seconds have passed, but alert not sent yet
    elif current_is_error and previous_was_error:
        if error_tracking[error_key]["start_time"] is not None and not error_tracking[error_key]["alert_sent"]:
            elapsed = (current_time - error_tracking[error_key]["start_time"]).total_seconds()
            if elapsed >= 5:
                # Only send alert if error code is valid
                if error_code in VALID_ERROR_CODES:
                    send_error_alert(item, param, error_tracking[error_key]["start_time"], error_code)
                    error_tracking[error_key]["alert_sent"] = True
                    print(f"Alert sent for {item['name']} - {param['PLCVariableName']} after {elapsed:.1f} seconds")
                else:
                    print(f"❌ Alert blocked - Invalid error code {error_code} for {item['name']}")
                    error_tracking[error_key]["alert_sent"] = True  # Mark as sent to prevent further attempts
    
    # Detect transition: True -> False (error resolved)
    elif not current_is_error and previous_was_error:
        # Error resolved - reset for next occurrence
        if error_tracking[error_key]["alert_sent"] and error_tracking[error_key]["last_error_code"] in VALID_ERROR_CODES:
            send_resolution_notification(item, param, error_tracking[error_key]["start_time"], current_time)
        
        # Reset tracking for next error occurrence
        error_tracking[error_key]["start_time"] = None
        error_tracking[error_key]["alert_sent"] = False
        error_tracking[error_key]["error_message"] = None
    
    # Update previous state
    error_tracking[error_key]["was_error"] = current_is_error
    
    # Return the error message if error is currently active and valid
    if current_is_error and error_tracking[error_key]["error_message"]:
        return error_tracking[error_key]["error_message"]
    return None

def send_error_alert(item, param, start_time, error_code=0):
    """Send single error alert email and telegram with specific error code message"""
    global error_tracking
    
    # VALID ERROR CODES ONLY (1, 2, 3, 4, 5)
    VALID_ERROR_CODES = {1, 2, 3, 4, 5}
    
    # DO NOT SEND ALERT for invalid error codes
    if error_code not in VALID_ERROR_CODES:
        print(f"❌ Alert NOT sent - Invalid error code {error_code} for {item['name']}")
        print(f"   Only error codes 1, 2, 3, 4, 5 are valid")
        return  # Exit function without sending alert
    
    current_time = datetime.now().astimezone()
    elapsed = (current_time - start_time).total_seconds()
    formatted_time = current_time.strftime("%a, %d %B %Y")
    formatted_hr_min = current_time.strftime("%I:%M %p")
    device_name = item["name"]
    error_variable = param["PLCVariableName"]
    
    # Error messages for valid codes only
    error_messages = {
        1: "ON command issued but pump failed to start",
        2: "Flow detected (DP status TRUE) but pump is not running",
        3: "Pump is running but no flow detected (DP status FALSE)",
        4: "Booster pump actual status TRUE but run status FALSE",
        5: "Booster pump run status TRUE but actual status FALSE"
    }
    
    description = error_messages[error_code]
    title = f"PUMP ERROR"
    
    # Email content
    email_message = f"<html><body>"
    email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
    email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
    email_message += f"<th colspan='3'>Pump Automation System - Error Alert</th>"
    email_message += f"<tr>"
    email_message += f"<tr><td style='background-color:orange;color:#fff'><b>"
    email_message += f"⚠️ {title} ⚠️<br><br>"
    email_message += f"<strong>Pump : </strong> {device_name}<br>"
    email_message += f"<strong>Error Code : </strong> {error_code}<br>"
    email_message += f"<strong>Issue : </strong> {description}<br><br>"
    email_message += f"<strong>Error Duration:</strong> {elapsed:.1f} seconds<br>"
    email_message += f"<strong>Time Detected:</strong> {formatted_hr_min} on {formatted_time}<br>"
    email_message += f"</b></table></tr>"
    email_message += f"</table>"
    email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
    email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
    email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
    email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated alert from the Octopus Automation System. Please do not reply to this email.</span>"
    email_message += f"</body></html>"
    
    subject = f"CENTAURUS PUMP ERROR ALERT - {device_name}"
    recipients = "octopus.qa.centaurus@gmail.com,vsanam783@gmail.com"
    
    try:
        if ws.sendMail(subject, email_message, recipients):
            logger.info("Error alert email sent for %s - Error Code: %s", device_name, error_code)
        else:
            logger.warning("Error alert email failed for %s - Error Code: %s", device_name, error_code)
    except Exception as e:
        logger.error("Failed to send error email: %s", e, exc_info=True)
    
    # Telegram message
    telegram_message = f"⚠️ *{title}* ⚠️\n\n"
    telegram_message += f"*Pump:* {device_name}\n"
    telegram_message += f"*Issue:* {description}\n\n"
    telegram_message += f"🔧 Please investigate the issue immediately.\n\n"
    telegram_message += f"_{formatted_time}_"
    
    if safe_send_telegram(telegram_message, 'pump.jpg', "-1003830730280"):
        logger.info("Error alert telegram sent for %s - Error Code: %s", device_name, error_code)
    
    # Insert into database
    try:
        alert_message = f"{device_name} - Error Code {error_code}: {description}. Error persisted for {elapsed:.1f} seconds."
        db.insert_pump_trip_alert(alert_message, 1)
        mqtt.publish("centaurus_alerts", "new-alert-notification")
    except Exception as e:
        logger.error("Failed to insert error alert to DB: %s", e, exc_info=True)

# Add this function to collect active error messages
def get_active_error_for_pump(item_id):
    """Get active error message for a specific pump"""
    global error_tracking
    
    for error_key, error_data in error_tracking.items():
        # Check if this error belongs to the pump and is active
        if error_key.startswith(f"{item_id}_") and error_data.get("was_error", False) and error_data.get("alert_sent", False):
            error_message = error_data.get("error_message")
            if error_message:
                return error_message
    
    return None

def send_resolution_notification(item, param, start_time, current_time):
    """Send resolution notification when error clears"""
    if start_time is None:
        return
    
    elapsed = (current_time - start_time).total_seconds()
    formatted_time = current_time.strftime("%a, %d %B %Y")
    formatted_hr_min = current_time.strftime("%I:%M %p")
    device_name = item["name"]
    error_variable = param["PLCVariableName"]
    
    # Only send resolution if error lasted at least 5 seconds and alert was sent
    if elapsed >= 5:
        telegram_message = f"✅ *PUMP ERROR RESOLVED* ✅\n\n"
        telegram_message += f"*Device:* {device_name}\n"
        telegram_message += f"*Error Parameter:* {error_variable}\n"
        telegram_message += f"*Resolution Status:* The error condition has been cleared\n"
        telegram_message += f"*Error Duration:* {elapsed:.1f} seconds\n"
        telegram_message += f"*Time Resolved:* {formatted_hr_min} on {formatted_time}\n\n"
        telegram_message += f"🟢 The system has returned to normal operation. No further action is required at this time.\n\n"
        telegram_message += f"_{formatted_time}_"
        
        if safe_send_telegram(telegram_message, 'pump.jpg', "-1003830730280"):
            logger.info("Resolution telegram sent for %s", device_name)
        
        email_message = f"<html><body>"
        email_message += f"<h3>✅ Pump Error Resolved</h3>"
        email_message += f"<p><strong>Pump:</strong> {device_name}<br>"
        email_message += f"<strong>Error:</strong> {error_variable}<br>"
        email_message += f"<strong>Duration:</strong> {elapsed:.1f} seconds<br>"
        email_message += f"<strong>Time:</strong> {formatted_hr_min} on {formatted_time}</p>"
        email_message += f"<p>The system has returned to normal operation.</p>"
        email_message += f"</body></html>"
        recipients = "octopus.qa.centaurus@gmail.com,vsanam783@gmail.com"
        ws.sendMail(f"PUMP ERROR RESOLVED - {device_name}", email_message, recipients)
        
        # Insert resolution into database
        try:
            db.insert_pump_trip_alert(f"{device_name} - {error_variable} error resolved after {elapsed:.1f} seconds", 3)
            mqtt.publish("centaurus_alerts", "new-alert-notification")
        except Exception as e:
            logger.error("Failed to insert error resolution to DB: %s", e, exc_info=True)


_dummy_trip_step = 0

def _read_plc_or_dummy_value(plcObj, var_name, data_type):
    """Read a variable from PLC or generate realistic dummy data when USE_DUMMY_DATA=True."""
    global _dummy_trip_step
    if getattr(gvl, "USE_DUMMY_DATA", False):
        lower_name = var_name.lower()
        if data_type == pyads.PLCTYPE_BOOL:
            if "trip" in lower_name:
                if (
                    var_name == "aWingDomesticPump1TripStatus"
                    and os.environ.get("CENTAURUS_SIMULATE_TRIP_TEST", "false").strip().lower() in ("1", "true", "yes")
                ):
                    _dummy_trip_step += 1
                    # Poll 1: False (sets lastValue), Poll 2: True (trip alert), Poll 3+: False (trip reverted)
                    return _dummy_trip_step == 2
                return False
            if "error" in lower_name:
                return False
            if "auto" in lower_name:
                return True
            if "runstatus" in lower_name or "actualstatus" in lower_name or "dpstatus" in lower_name:
                return random.choice([True, True, True, False])
            return False
        if data_type == pyads.PLCTYPE_REAL:
            if "diesel" in lower_name or "level" in lower_name:
                return round(random.uniform(65.0, 92.0), 2)
            return round(random.uniform(10.0, 100.0), 2)
        if "percentage" in lower_name:
            return random.randint(45, 85)
        if "capacity" in lower_name:
            return 50000
        if "liters" in lower_name:
            return random.randint(22500, 42500)
        return random.randint(0, 1)
    return plcObj.read_by_name("GVL." + var_name, data_type)


def read_tank_levels():
    """Safely read overhead and underground domestic tank levels."""
    levels = {
        "oh1": "N/A",
        "oh2": "N/A",
        "ug1": "N/A",
        "ug2": "N/A",
    }
    if getattr(gvl, "USE_DUMMY_DATA", False):
        return {
            "oh1": random.randint(45, 85),
            "oh2": random.randint(45, 85),
            "ug1": random.randint(50, 90),
            "ug2": random.randint(50, 90),
        }
    try:
        tank_conn = get_plc_connection(gvl.TANK_PLC_NET_ID, gvl.controller_port)
        levels["oh1"] = tank_conn.read_by_name("GVL.overHeadDomesticTankLevelPercentage3", pyads.PLCTYPE_INT)
        levels["oh2"] = tank_conn.read_by_name("GVL.overHeadDomesticTankLevelPercentage4", pyads.PLCTYPE_INT)
        levels["ug1"] = tank_conn.read_by_name("GVL.underGroundDomesticTankLevelPercentage1", pyads.PLCTYPE_INT)
        levels["ug2"] = tank_conn.read_by_name("GVL.underGroundDomesticTankLevelPercentage2", pyads.PLCTYPE_INT)
    except Exception as e:
        logger.error("Failed to read tank levels from %s: %s", gvl.TANK_PLC_NET_ID, e, exc_info=True)
        reset_plc_connection(gvl.TANK_PLC_NET_ID)
    return levels


def data_retrieval_repeater():
    global dbWritten
    global web_send_counter
    global web_send_threshold
    global check_plc_connection
    global connection_lost_mailsend
    global _last_heartbeat
    global _last_db_down_alert_monotonic
    global _last_mqtt_down_alert_monotonic
    global _last_no_save_alert_monotonic
    global _last_pending_growth_alert_monotonic

    consecutive_errors = 0
    consecutive_no_save_cycles = 0
    prev_pending_total = 0
    service_start_monotonic = time.monotonic()
    last_summary_monotonic = 0.0
    last_save_monotonic = 0.0
    save_interval_sec = float(os.environ.get("CENTAURUS_DB_SAVE_INTERVAL_SEC", "60"))
    controller_statuses = {}
    controller_name_map = {}
    for dev in getattr(gvl, "parameter_list", []) or []:
        for ctrl in dev.get("controllers", []) or []:
            nid = ctrl.get("controller_net_id")
            if nid:
                controller_name_map[nid] = ctrl.get("controller_name", nid)

    while not _stop_event.is_set():
        _last_heartbeat = time.monotonic()
        try:
            if not db.is_cloud_sync_worker_alive():
                logger.warning("CloudSyncThread was not alive; restarting it.")
                db.start_cloud_sync_worker()

            dt = datetime.now().astimezone()
            current_time = datetime.now().astimezone()
            formatted_time = current_time.strftime("%a, %d %B %Y")
            formatted_hr_min = current_time.strftime("%I:%M %p")
            
            complete_database_set = []
            field_list = []
            value_list = []

            mqtt_obj = {"device_type" : gvl.parameter_list[0]["device_type"],"items" : []}
            is_dummy = getattr(gvl, "USE_DUMMY_DATA", False)
            now_mono = time.monotonic()
            emit_cycle_log = (now_mono - last_summary_monotonic) >= HEARTBEAT_SUMMARY_INTERVAL_SEC
          
            for device_type in gvl.parameter_list:
                complete_database_data = []
                if is_dummy:
                    check_plc_connection = True
                    connection_lost_mailsend = False
                else:
                    try:
                        get_plc_connection(gvl.TANK_PLC_NET_ID, gvl.controller_port)
                        check_plc_connection = True
                        connection_lost_mailsend = False
                    except Exception as e:
                        logger.error("Error in tank PLC connection (%s): %s", gvl.TANK_PLC_NET_ID, e)
                        reset_plc_connection(gvl.TANK_PLC_NET_ID)
                        check_plc_connection = False

                if check_plc_connection == False and connection_lost_mailsend == False:
                    try:
                        subject = "Centaurus Pump plc connection lost"
                        email_message = f"<html><body>"
                        email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
                        email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
                        email_message += f"<th colspan='3'>Pump communication status</th>"
                        email_message += f"</tr>"
                        email_message += f"<tr><td style='background-color:orange;color:#fff'><b>Octopus pump automation system has encountered a PLC error."
                        email_message += f"<br> please contact claypot personnel to investigate the issue.</b></td></tr>"
                        email_message += f"</table>"
                        email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
                        email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
                        email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
                        email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
                        email_message += f"</body></html>"

                        email_body = email_message
                        recipients = "octopus.qa.centaurus@gmail.com,centaurus.pm@houseofhiranandani.co.in,centaurus.security@houseofhiranandani.co.in"
                        
                        ws.sendMail(subject, email_body, recipients)
                        telegram_message = "Octopus pump automation system has encountered a sensor error in Tank Level PLC (192.168.20.69.1.1)."
                        telegram_message += "\n\nPlease operate the domestic and flushing water pump in manual mode."
                        telegram_message += " Also, please contact claypot personnel to investigate the issue."
                        safe_send_telegram(telegram_message, 'pump.jpg', "-1003830730280")
                        connection_lost_mailsend = True
                    except Exception as notify_err:
                        logger.error("Failed to send PLC connection lost notification: %s", notify_err, exc_info=True)

                for controller in device_type["controllers"]:
                    controller_net_id = controller["controller_net_id"]
                    controller_name = controller.get("controller_name", controller_net_id)
                    if is_dummy:
                        plcObj = None
                        controller_statuses[controller_net_id] = "DUMMY"
                    else:
                        try:
                            plcObj = get_plc_connection(controller_net_id, gvl.controller_port)
                            controller_statuses[controller_net_id] = "OK"
                        except Exception as conn_err:
                            logger.error("Failed to connect to controller %s (%s): %s", controller_name, controller_net_id, conn_err, exc_info=True)
                            reset_plc_connection(controller_net_id)
                            controller_statuses[controller_net_id] = "DISCONNECTED"
                            continue

                    ctrl_items_read = 0
                    ctrl_ads_failed = False
                    for item in controller['items']:
                        if ctrl_ads_failed:
                            break
                        hasPumpTripStatusChanged = False
                        hasPumpRunStatusChanged = False
                        hasPumpActualRunStatusChanged = False
                        hasPumpDpStatusChanged = False
                        hasPumpAutoManualStatusChanged = False
       ##################   
                        mqtt_item_data = {"item_id" : item["id"], "item_name" : item["name"], "controller_net_id": controller_net_id, "parameters" : {}}
                        item_table_data = {"id" : item["id"],"name" : item["name"], "controller_net_id": controller_net_id}
                        field_list = []
                        value_list = []

                        for param in item['parameters']:
                            try:
                                x = _read_plc_or_dummy_value(plcObj, param["PLCVariableName"], param["PLCVariableDataType"])
                                # print("x:==>", param["PLCVariableName"],x) 
                                # if(param["PLCVariableName"] == "aWingDomesticPump1AutoManualStatus"):
                                    # print("in auto manual ----->",x)
                                parameter_data = {param["MQTTVariableName"]: x}

                                # print("1st x ---->",x)
                                # gvl.update_mqtt_cache(item["id"], param["MQTTVariableName"], x)    #### fast mqtt code
                                mqtt_item_data['parameters'][param["MQTTVariableName"]] = x 

                                
#######=========#######+++++++++######============================##################################################################################
                                
# ################==================================###########################=================###############################################################################
                            
                                is_error_variable = ("Error" in param["PLCVariableName"] or 
                                    param.get("columnName") == "error" or
                                    "error" in param["PLCVariableName"].lower())

                                if is_error_variable:
                                    # For error variables, we need to get the corresponding error code
                                    error_code = 0
                                    
                                    # Find the corresponding error code variable for this pump
                                    error_code_var_name = param["PLCVariableName"] + "Code"
                                    
                                    try:
                                        # Try to read the error code from PLC
                                        error_code = _read_plc_or_dummy_value(plcObj, error_code_var_name, pyads.PLCTYPE_INT)
                                    except Exception:
                                        # If error code variable doesn't exist, try to get from parameter list
                                        error_code = 0
                                        for p in item['parameters']:
                                            if "Code" in p["PLCVariableName"] and param["PLCVariableName"].replace("Error", "") in p["PLCVariableName"]:
                                                try:
                                                    error_code = _read_plc_or_dummy_value(plcObj, p["PLCVariableName"], pyads.PLCTYPE_INT)
                                                    break
                                                except Exception:
                                                    pass
                                    
                                    # Pass error code to check_error_persistence and get error message
                                    error_message = check_error_persistence(item, param, x, error_code)
                                    
                                    # Store the error message to be added to parameters
                                    if error_message:
                                        mqtt_item_data['parameters']['errorMsg'] = error_message
                                    elif 'errorMsg' in mqtt_item_data['parameters']:
                                        # Remove errorMsg if error is resolved
                                        del mqtt_item_data['parameters']['errorMsg']
                                #########################################################################
                                if("columnName" in param and param["columnName"] == "trip_status"):
                                    # print("inside column if")
                                    # print("--",param['lastValue'])
                                    # print("x==>",x,"--->",param['lastValue'])
                                    
                                    if(x != param['lastValue'] and param['lastValue'] != None):
                                        gvl.sendMqttData = True
                                        print("inside lastvalue if")
                                        rStatus = ''
                                        rStatusbody= ""
                                        
                                        if(x == True):

                                            subject = f"Centaurus pump trip alert - {item['name']}"
                                            rStatus = 'has tripped'
                                            # 
                                            # rStatusbody += f" has tripped @ {formatted_hr_min}"
                                            print("rStatsus--",rStatus )
                                            # Commented out Blu App code for deployment testing
                                            # try:
                                            #     print("in blue app try")    
                                            #     description = f"{item['name']} has tripped"
                                            #     print("itemname--",{item['name']})
                                            #     if "Domestic" in item['name']:
                                            #         print("desc==",description)
                                            #         bluAppResponse = ws.sendBluAlertforDomestic(description)
                                            #     if "flush" in item['name']:
                                            #         
                                            #         print(">>>>>>>==>,in flushing") 
                                            #         bluAppResponse = ws.sendBluAlertforFlushing(description)   
                                            #     print("Blu App response:", bluAppResponse)
                                            #     ticket_id = bluAppResponse.get("data", {}).get("id", "N/A") if bluAppResponse else "N/A"
                                            #     print("ticket_id====>",ticket_id)
                                            # except Exception as e:
                                            #     print("Error calling Blu App (Filter Error):", e)
                                            #     bluAppResponse = None
                                            #     ticket_id = "N/A"
                                            # alert_id = db.insert_pump_trip_alert(f"{item['name']} has tripped. Blu App ticket raised. Ticket ID: {ticket_id}", 1)
                                            # rStatusbody += f" has tripped @ {formatted_hr_min} with Ticket ID: {ticket_id}"
                                            alert_id = db.insert_pump_trip_alert(f"{item['name']} has tripped", 1)
                                            rStatusbody += f" has tripped @ {formatted_hr_min}"
                                            print("alert_id==>,",alert_id) 
                                            # if alert_id:
                                                
                                            #     db.insert_blu_ticket_record(alert_id, ticket_id)
                                            
                                            
                                        else:  
                                            subject = f"Centaurus pump trip reverted - {item['name']}"
                                            rStatus = 'Trip status reverted.'
                                            rStatusbody += f" which had tripped before has been reverted to normal status @ {formatted_hr_min} "
                                            db.insert_pump_trip_alert(f"{item['name']} trip status has been reset", 3)
                                        
                                        mqtt.publish("centaurus_alerts", "new-alert-notification")    
                                        print("rStatsus",rStatus )
                                        # ws.sendMail()
                                        dynamic_content = f"{item['name']} {rStatusbody} on {formatted_time}"
                                        print("dynamic-=->",dynamic_content)
                                        email_message = f"<html><body>"
                                        # email_message += f"<h2 style='color:darkgreen'>Centaurus Pump</h2>"
                                        email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
                                        email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
                                        email_message += f"<th colspan='3'>Pump  trip alert</th>"
                                        email_message += f"</tr>"
                                        email_message += f"<tr><td style='background-color:orange;color:#fff'><b>{dynamic_content}</b></td></tr>"
                                        email_message += f"</table>"
                                        email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
                                        email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
                                        email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
                                        email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
                                        email_message += f"</body></html>"

                                        # subject = "Centaurus pump trip alert"
                                        email_body = email_message
                                        # recipients = "octopus.qa.centaurus@gmail.com,centaurus.pm@houseofhiranandani.co.in,centaurus.security@houseofhiranandani.co.in"
                                        recipients = "octopus.qa.centaurus@gmail.com,vsanam783@gmail.com"
                                        
                                        ws.sendMail(subject, email_body, recipients)
                                        # mailContent = "<html><body>"
                                        # mailContent += "<br/><br/>"
                                        # mailContent += f"<p>{dynamic_content}</p>"
                                        # mailContent += "<br/><br/>"
                                        # mailContent += '<img id="kidsImg" style="width:300px;height:auto;align:center;" src="https://www.octopus-automation.com/apps/eqi/images/kids.png"/>'
                                        # mailContent += "&nbsp; &nbsp;"
                                        # mailContent += '<img id="logoImg" src="https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png" style="width:150px;height:auto;align:center;"/>'
                                        # mailContent += '<h5>"CLEANER ENVIRONMENT FOR FUTURE GENERATIONS"</h5>'
                                        # mailContent += '<span class="smallText lighText" style="font-size:.9em;color:grey;">This is an automated email from the Octopus system. Please do not reply to this email</span>'
                                        # mailContent += "</body></html>"
                                        # ws.sendMail("Centaurus: " + item["name"] + " " + rStatus, dynamic_content, "vsanam783@gmail.com")
                                        print("sending mail")
                                        # telegramMessage = dynamic_content
                                        # telegramMessage += '\n\n<i>* This is an automated AI message by Octopus @ '
                                        # telegramMessage += f"{current_time.strftime('%a, %d %B %Y %H:%M:%S')}"
                                        # telegramMessage += ' *</i>'
                                        # telegram_send_message.send_to_telegram( telegramMessage,"pump.jpg","-1003830730280")
                                        telegram_message = f"{dynamic_content}"
                                        telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                        telegramImg = 'pump.jpg'
                                        safe_send_telegram(telegram_message, telegramImg, "-1003830730280")
                                        
                                        hasPumpTripStatusChanged = True
                                        

                                    param['lastValue'] = x

####################################_=======================================>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
                                elif ("columnName" in param and param["columnName"] == "actual_status"):
                                    # Debug print to track value changes
                                    # print(f"Checking {param['PLCVariableName']}: x={x}, lastValue={param.get('lastValue')}")
                                    
                                    if(x != param.get('lastValue') and param.get('lastValue') is not None):
                                        print(f"Value CHANGED for {param['PLCVariableName']} from {param.get('lastValue')} to {x}")
                                        gvl.sendMqttData = True
                                        print("inside lastvalue if")
                                        rStatus = ''
                                        
                                        # Initialize email tracking flags if not present
                                        if 'email_sent_for_on' not in param:
                                            param['email_sent_for_on'] = False
                                        if 'email_sent_for_off' not in param:
                                            param['email_sent_for_off'] = False
                                        
                                        if(x == True and "Pump" in param["PLCVariableName"]):
                                            # Check if this is a fire pump (hydrant, diesel, booster, sprinkler)
                                            is_fire_pump = any(keyword in param["PLCVariableName"].lower() for keyword in 
                                                            ["hydrantMain", "diesel", "booster", "sprinklerMain"])
                                            is_all_fire_pump = any(keyword in param["PLCVariableName"].lower() for keyword in 
                                                            ["hydrant", "diesel", "booster", "sprinkler"])
                                            
                                            if is_fire_pump:
                                                print(f"Fire pump ON detected: {item['name']}")
                                                
                                                # Only send email if not already sent for ON state
                                                if not param.get('email_sent_for_on', False):
                                                    print(f"Sending ON email for {item['name']}")
                                                    dynamic_content = f"{item['name']} switched ON"
                                                    
                                                    email_message = f"<html><body>"
                                                    email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
                                                    email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
                                                    email_message += f"<th colspan='3'>Fire Pump Status Alert</th>"
                                                    email_message += f"</tr>"
                                                    email_message += f"<tr><td style='background-color:orange;color:#fff'><b>{dynamic_content}</b></td></tr>"                                                    
                                                    email_message += f"</table>"
                                                    email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
                                                    email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
                                                    email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
                                                    email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
                                                    email_message += f"</body></html>"
                                                    
                                                    email_body = email_message
                                                    subject = f"Centaurus Fire Pump Alert - {item['name']} switched ON"
                                                    recipients = "vsanam783@gmail.com,gautam@claypot.in"
                                                    
                                                    # Send the email
                                                    if ws.sendMail(subject, email_body, recipients):
                                                        # Mark that email has been sent for ON state
                                                        param['email_sent_for_on'] = True
                                                        param['email_sent_for_off'] = False  # Reset OFF flag
                                                        print(f"Email sent for {item['name']} ON")
                                                    else:
                                                        logger.warning("Failed to send ON email for %s", item['name'])
                                                else:
                                                    print(f"Email already sent for {item['name']} ON state - skipping duplicate")
                                            
                                            # Continue with existing logic for tank level readings and Telegram
                                            rStatus += " switched ON"
                                            tank_levels = read_tank_levels()
                                            overhead_domestic_tank_level1 = tank_levels["oh1"]
                                            overhead_domestic_tank_level2 = tank_levels["oh2"]
                                            underground_domestic_tank_level1 = tank_levels["ug1"]
                                            underground_domestic_tank_level2 = tank_levels["ug2"]

                                            telegram_message = f"{item['name']} {rStatus}"
                                            if not is_all_fire_pump : 
                                                telegram_message += f"\n\nOverhead domestic tank water level 1:- {overhead_domestic_tank_level1}%"
                                                telegram_message += f"\n\nOverhead domestic tank water level 2:- {overhead_domestic_tank_level2}%"
                                                telegram_message += f"\nUnderground domestic tank water level 1:- {underground_domestic_tank_level1}%"
                                                telegram_message += f"\nUnderground domestic tank water level 2:- {underground_domestic_tank_level2}%"
                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'
                                            safe_send_telegram(telegram_message, telegramImg, "-1003830730280")

                                        elif(x == False and "Pump" in param["PLCVariableName"]):
                                            # Check if this is a fire pump (hydrant, diesel, booster, sprinkler)
                                            is_fire_pump = any(keyword in param["PLCVariableName"].lower() for keyword in 
                                                            ["hydrant", "diesel", "booster", "sprinkler"])
                                            is_all_fire_pump = any(keyword in param["PLCVariableName"].lower() for keyword in 
                                                            ["hydrant", "diesel", "booster", "sprinkler"])               
                                            
                                            if is_fire_pump:
                                                print(f"Fire pump OFF detected: {item['name']}")
                                                
                                                # Only send email if not already sent for OFF state
                                                if not param.get('email_sent_for_off', False):
                                                    print(f"Sending OFF email for {item['name']}")
                                                    dynamic_content = f"{item['name']} switched OFF"
                                                    
                                                    email_message = f"<html><body>"
                                                    email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
                                                    email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
                                                    email_message += f"<th colspan='3'>Fire Pump Status Alert</th>"
                                                    email_message += f"</tr>"
                                                    email_message += f"<tr><td style='background-color:orange;color:#fff'><b>{dynamic_content}</b></td></tr>"
                                                    email_message += f"</table>"
                                                    email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
                                                    email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
                                                    email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
                                                    email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
                                                    email_message += f"</body></html>"
                                                    
                                                    email_body = email_message
                                                    subject = f"Centaurus Fire Pump Alert - {item['name']} switched OFF"
                                                    recipients = "vsanam783@gmail.com,gautam@claypot.in"
                                                    
                                                    # Send the email
                                                    if ws.sendMail(subject, email_body, recipients):
                                                        # Mark that email has been sent for OFF state
                                                        param['email_sent_for_off'] = True
                                                        param['email_sent_for_on'] = False  # Reset ON flag
                                                        print(f"Email sent for {item['name']} OFF")
                                                    else:
                                                        logger.warning("Failed to send OFF email for %s", item['name'])
                                                else:
                                                    print(f"Email already sent for {item['name']} OFF state - skipping duplicate")
                                            
                                            # Continue with existing logic for tank level readings and Telegram
                                            rStatus += " switched OFF"
                                            tank_levels = read_tank_levels()
                                            overhead_domestic_tank_level1 = tank_levels["oh1"]
                                            overhead_domestic_tank_level2 = tank_levels["oh2"]
                                            underground_domestic_tank_level1 = tank_levels["ug1"]
                                            underground_domestic_tank_level2 = tank_levels["ug2"]
                                            
                                            telegram_message = f"{item['name']} {rStatus}"
                                            if not is_all_fire_pump:
                                                telegram_message += f"\n\nOverhead domestic tank water level 1:- {overhead_domestic_tank_level1}%"
                                                telegram_message += f"\n\nOverhead domestic tank water level 2:- {overhead_domestic_tank_level2}%"
                                                telegram_message += f"\nUnderground domestic tank water level 1:- {underground_domestic_tank_level1}%"
                                                telegram_message += f"\nUnderground domestic tank water level 2:- {underground_domestic_tank_level2}%"

                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'
                                            safe_send_telegram(telegram_message, telegramImg, "-1003830730280")

                                        # Track if pump status changed for database insertion
                                        hasPumpActualRunStatusChanged = True

                                    # Always update lastValue when value is read, even if it didn't change
                                    param['lastValue'] = x
                                    
                                    # Always update the column data if columnName exists
                                    if("columnName" in param):
                                        item_table_data[param["columnName"]] = x

##################################_++++++++++===================================================>>>>>>>>>>>>>.

####################################    sending telegram on dp and run stauts change  start here #######################################################

                                elif ("columnName" in param and param["columnName"] == "run_status" 
                                        ):
                                    # print("inside  run column if")
                                    if(x != param['lastValue'] and param['lastValue'] != None):
                                        gvl.sendMqttData = True
                                        print("inside lastvalue if")
                                        rStatus = ''
                                        
                                        # if(x == True and  "feeder" not in param["PLCVariableName"]
                                        # and "flushingPump" not in param["PLCVariableName"]):
                                        #     rStatus += " switched ON"

                                        #     # db.insert_pump_trip_alert(f"{item["name"]} has started", 3)
                                        # elif(x == False and  "domesticPump" not in param["PLCVariableName"]
                                        # and "flushingPump" not in param["PLCVariableName"]):
                                        #     rStatus += " switched OFF"

                                        if(x == True and "Feed" in param["PLCVariableName"]):
                                            rStatus += " switched ON"
                                            telegram_message = f"{item['name']} {rStatus}"

                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'
                                            safe_send_telegram(telegram_message, telegramImg, "-1003830730280")

                                        elif(x == False and "Feed" in param["PLCVariableName"]):
                                            rStatus += " switched OFF"
                                            telegram_message = f"{item['name']} {rStatus}"

                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'
                                            safe_send_telegram(telegram_message, telegramImg, "-1003830730280")
                                            
                                     
                                        # print("item ==>,",item,item["id"])
                                        print("item id==>,",item["id"])
                                        print("paramet==>",)

                                        hasPumpRunStatusChanged = True
                                       

                                    param['lastValue'] = x
                                    if("columnName" in param):
                                        item_table_data[param["columnName"]] = x

                                elif ("columnName" in param and param["columnName"] == "auto"):
                                    if (x != param.get('lastValue') and param.get('lastValue') is not None):
                                        gvl.sendMqttData = True
                                        hasPumpAutoManualStatusChanged = True
                                    param['lastValue'] = x
                                    item_table_data[param["columnName"]] = x

                            


                                
    ####################################    sending telegram on dp and run stauts change  end here #######################################################                            
                                
                                if param["dbWrite"] and "columnName" in param:
                                    item_table_data[param["columnName"]] = x
                                    field_list.append(param["columnName"])
                                    value_list.append(x)
                            except pyads.ADSError as ads_err:
                                logger.error("ADS error reading %s on %s: %s", param['PLCVariableName'], controller_net_id, ads_err)
                                reset_plc_connection(controller_net_id)
                                controller_statuses[controller_net_id] = "ADS_ERROR"
                                ctrl_ads_failed = True
                                break
                            except Exception as e:
                                logger.error("Error reading %s: %s", param['PLCVariableName'], e, exc_info=True)

                        # print("=+=+=>",mqtt_item_data)

                        if "Pump" in item["name"]:
                            mqtt_obj["items"].append(mqtt_item_data)
                            
                            # Check if item_id already exists in gvl.data_sendable_from_gvl["data"]
                            existing_item_index = None
                            for index, existing_item in enumerate(gvl.data_sendable_from_gvl["data"]):
                                if existing_item.get("item_id") == item["id"]:
                                    existing_item_index = index
                                    break
                            
                            if existing_item_index is not None:
                                # Update existing item's parameters with new values
                                gvl.data_sendable_from_gvl["data"][existing_item_index]["parameters"].update(mqtt_item_data["parameters"])
                                # print(f"Updated existing item {item['id']} with new parameters")
                            else:
                                # Append new item if not exists
                                gvl.data_sendable_from_gvl["data"].append(mqtt_item_data)
                                # print(f"Added new item {item['id']} to MQTT data")

                        if item.get("dbWrite") :
                            complete_database_set.append(item_table_data)
                        # print("mqtttobject==>",mqtt_obj)  
                        # data_sendable["data"] = mqtt_obj  
                        # hasPumpTripStatusChanged = True
                        if (hasPumpTripStatusChanged == True ):
                            db.insert_record(item_table_data)
                            print("trip status changed ==>",item_table_data)
                            hasPumpTripStatusChanged = False


                        if (hasPumpActualRunStatusChanged == True ):
                                db.insert_record(item_table_data, controller_name=controller_name_map.get(item_table_data.get("controller_net_id")))
                                # print("run status changed==> data inserted in cloud")
                                actualstatus = (item_table_data['actual_status'])
                                if actualstatus:
                                    print("itemdata====>",item_table_data)
                                    pump_name = item_table_data['name']
                                    if pump_name in ["Hydrant Main Pump", "Sprinkler Main Pump", "Booster Pump 1","Booster Pump 2","Diesel Pump"]:
                                        db.insert_pump_trip_alert(f"{pump_name} has started", 1)
                                    else:
                                        db.insert_pump_trip_alert(f"{pump_name} has started", 3)
                                    # db.insert_pump_trip_alert(f"{item_table_data['name']} has started", 3)
                                    # print("insert actual status == true in alert table")
                                    ws.sendMail("Centaurus pump status - " + item["name"], item["name"] + " has started at " + time.ctime(), "octopus.qa.centaurus@gmail.com,vsanam783@gmail.com")
                                    mqtt.publish("centaurus_alerts", "new-alert-notification")
                                else:
                                    #  print("itemdata====>",item_table_data)
                                     
                                     db.insert_pump_trip_alert(f"{item_table_data['name']} switched OFF", 3)
                                     print("insert actual status == False in alert table")
                                     ws.sendMail("Centaurus pump status - " + item["name"], item["name"] + " switched OFF at " + time.ctime(), "octopus.qa.centaurus@gmail.com,vsanam783@gmail.com")
                                     mqtt.publish("centaurus_alerts", "new-alert-notification") 
                                hasPumpActualRunStatusChanged = False


                        if (hasPumpAutoManualStatusChanged == True ):
                                db.insert_record(item_table_data, controller_name=controller_name_map.get(item_table_data.get("controller_net_id")))
                                # print("run status changed==> data inserted in cloud")
                                autoManualstatus = (item_table_data['auto'])
                                if autoManualstatus:
                                    print("itemdata====>",item_table_data)
                                    pump_name = item_table_data['name']
                                    if pump_name in ["Hydrant Main Pump", "Sprinkler Main Pump", "Booster Pump 1","Booster Pump 2","Diesel Pump"]:
                                        db.insert_pump_trip_alert(f"{pump_name} has changed to Auto mode", 3)
                                    else:
                                        db.insert_pump_trip_alert(f"{pump_name} has changed to Auto mode", 3)
                                    # db.insert_pump_trip_alert(f"{item_table_data['name']} has started", 3)
                                    # print("insert actual status == true in alert table")
                                    ws.sendMail("Centaurus pump status - " + item["name"], item["name"] + " has changed to Auto mode at " + time.ctime(), "octopus.qa.centaurus@gmail.com,vsanam783@gmail.com")
                                    mqtt.publish("centaurus_alerts", "new-alert-notification")
                                else:
                                    #  print("itemdata====>",item_table_data)
                                     
                                     db.insert_pump_trip_alert(f"{item_table_data['name']} changed to Manual mode", 3)
                                     print("insert auto manual status == False in alert table")
                                     ws.sendMail("Centaurus pump status - " + item["name"], item["name"] + " changed to Manual mode at " + time.ctime(), "octopus.qa.centaurus@gmail.com,vsanam783@gmail.com")
                                     mqtt.publish("centaurus_alerts", "new-alert-notification") 
                                hasPumpAutoManualStatusChanged = False


                        
                        complete_database_data.append(item_table_data)
                        ctrl_items_read += 1

                    if emit_cycle_log:
                        logger.info(
                            "PLC read cycle [%s | %s]: status=%s, items_read=%d/%d",
                            controller_name,
                            controller_net_id,
                            controller_statuses.get(controller_net_id, "UNKNOWN"),
                            ctrl_items_read,
                            len(controller.get("items", [])),
                        )
            # check_interne7_and_insert(data)  
            # if(dt.minute==0):
            #     if(dbWritten==False):
            #         db.transfer_and_delete_data(db.local_conn_params, db.cloud_conn_params, db.local_table, db.cloud_table)
            #         for pump in mqtt_obj['items']:     
            #             # print("$$$$$====>",pump)
            #             db.insert_record(pump)
            #             if pump["item_id"] == "dieselPump":
            #                db.insert_dieselpump_fuel_record(pump)
            #             dbWritten = True
            # else:
            #     dbWritten = False

            # In your main.py, update the pump insertion logic:

            # Save to local SQLite on the first cycle right after startup, then every 60 seconds
            should_save_batch = False
            if (now_mono - last_save_monotonic) >= save_interval_sec:
                should_save_batch = True
                last_save_monotonic = now_mono

            if should_save_batch:
                try:
                    pumps_by_ctrl = {}
                    diesel_by_ctrl = {}
                    for pump in mqtt_obj['items']:
                        nid = pump.get("controller_net_id", "")
                        pumps_by_ctrl.setdefault(nid, []).append(pump)
                        if pump.get("item_id") == "dieselPump":
                            diesel_by_ctrl[nid] = pump

                    # Persist each controller's records to local SQLite first (isolated per controller)
                    saved_any = False
                    first_sync_pending = db.get_db_status_summary().get("last_sync_monotonic") is None
                    for nid, ctrl_pumps in pumps_by_ctrl.items():
                        ctrl_name = controller_name_map.get(nid, nid or "unknown")
                        if db.insert_pump_records_batch(
                            ctrl_pumps,
                            diesel_by_ctrl.get(nid),
                            trigger_sync=first_sync_pending,
                            controller_name=ctrl_name,
                        ):
                            saved_any = True
                    if saved_any:
                        consecutive_no_save_cycles = 0
                    else:
                        plc_reads_ok = any(st in ("OK", "DUMMY") for st in controller_statuses.values())
                        if plc_reads_ok:
                            consecutive_no_save_cycles += 1
                            logger.error(
                                "No-silent-data-loss guard: PLC reads OK but 0 rows saved to SQLite (%d/%d consecutive save cycles)",
                                consecutive_no_save_cycles,
                                NO_SAVE_ALERT_THRESHOLD,
                            )
                            if (
                                consecutive_no_save_cycles >= NO_SAVE_ALERT_THRESHOLD
                                and (
                                    _last_no_save_alert_monotonic is None
                                    or (now_mono - _last_no_save_alert_monotonic) >= ALERT_COOLDOWN_SEC
                                )
                            ):
                                _last_no_save_alert_monotonic = now_mono
                                safe_send_telegram(
                                    f"ALERT: Centaurus PLC reads are OK, but 0 rows were saved to SQLite for "
                                    f"{consecutive_no_save_cycles} consecutive save cycles!"
                                )
                except Exception as db_err:
                    logger.error("Error during DB batch save: %s", db_err, exc_info=True)

            # Publish to MQTT AFTER SQLite persistence; MQTT errors never block DB saves
            if gvl.sendMqttData == True:
                try:
                    if mqtt.is_configured() and mqtt.is_connected():
                        mqtt_topic = gvl.parameter_list[0].get('mqtt_topic', 'centauruspumps') if gvl.parameter_list else 'centauruspumps'
                        logger.info("Sending MQTT data to topic '%s'", mqtt_topic)
                        mqtt.publish(mqtt_topic, json.dumps(gvl.data_sendable_from_gvl))
                    elif mqtt.is_configured():
                        mqtt_topic = gvl.parameter_list[0].get('mqtt_topic', 'centauruspumps') if gvl.parameter_list else 'centauruspumps'
                        mqtt.publish(mqtt_topic, "")  # triggers 1/min rate-limited skip warning
                    gvl.sendMqttData = False
                except Exception as mqtt_err:
                    logger.error("Error publishing MQTT data: %s", mqtt_err, exc_info=True)

            if emit_cycle_log:
                last_summary_monotonic = now_mono
                stats = db.get_local_db_stats()
                db_status = db.get_db_status_summary()
                db_info = db.get_masked_cloud_db_info()
                pending_total = stats["pumps_pending"] + stats["fuel_pending"] + stats["alerts_pending"]
                synced_total = stats["pumps_synced"] + stats["fuel_synced"] + stats["alerts_synced"]
                local_db_str = "OK" if db_status.get("local_ok", True) else "ERROR"
                if not db_status["configured"]:
                    cloud_db_str = "NOT_CONFIGURED"
                elif db_status["down"]:
                    cloud_db_str = f"DOWN(attempts={db_status['retry_attempts']}, down={int(db_status['down_seconds'])}s)"
                elif db_status.get("connected"):
                    cloud_db_str = "CONNECTED"
                else:
                    cloud_db_str = "IDLE"
                mqtt_state_str = mqtt.get_status_with_reason()
                logger.info(
                    "HEARTBEAT | target_table=%s | local_db=%s | cloud_db=%s | last_saved_to_sqlite=%s | last_sync=%s | pending_rows=%d (pumps=%d, fuel=%d, alerts=%d) | synced_rows=%d | mqtt=%s | controllers=%s",
                    db_info["table"],
                    local_db_str,
                    cloud_db_str,
                    db_status["last_saved_str"],
                    db_status["last_sync_str"],
                    pending_total,
                    stats["pumps_pending"],
                    stats["fuel_pending"],
                    stats["alerts_pending"],
                    synced_total,
                    mqtt_state_str,
                    controller_statuses,
                )

                # Guard: pending_rows keeps growing and last_sync is older than 2x sync interval
                sync_interval = max(db._get_retry_interval(), int(getattr(gvl, "SYNC_INTERVAL_SECONDS", 300)))
                last_sync_mono = db_status.get("last_sync_monotonic")
                sync_age = (now_mono - last_sync_mono) if last_sync_mono is not None else (now_mono - service_start_monotonic)
                if pending_total > 0 and pending_total > prev_pending_total and sync_age > (2 * sync_interval):
                    logger.error(
                        "No-silent-data-loss guard: pending_rows growing (%d -> %d) and last_sync is %.0fs old (> 2x sync interval %ds)",
                        prev_pending_total,
                        pending_total,
                        sync_age,
                        2 * sync_interval,
                    )
                    if (
                        _last_pending_growth_alert_monotonic is None
                        or (now_mono - _last_pending_growth_alert_monotonic) >= ALERT_COOLDOWN_SEC
                    ):
                        _last_pending_growth_alert_monotonic = now_mono
                        safe_send_telegram(
                            f"ALERT: Centaurus pending_rows growing ({prev_pending_total} -> {pending_total}) and "
                            f"last cloud sync was {int(sync_age)}s ago (> 2x {sync_interval}s)!"
                        )
                prev_pending_total = pending_total

                # Guard: MQTT down > 10 minutes
                mqtt_down_secs = mqtt.get_down_seconds()
                if (
                    mqtt_down_secs >= MQTT_DOWN_ALERT_THRESHOLD_SEC
                    and (
                        _last_mqtt_down_alert_monotonic is None
                        or (now_mono - _last_mqtt_down_alert_monotonic) >= MQTT_DOWN_ALERT_COOLDOWN_SEC
                    )
                ):
                    _last_mqtt_down_alert_monotonic = now_mono
                    mqtt.mark_down_alert_sent()
                    safe_send_telegram(
                        f"ALERT: Centaurus MQTT broker unreachable for {int(mqtt_down_secs // 60)} min "
                        f"({mqtt_state_str}). Local PLC & SQLite monitoring continue."
                    )

                if (
                    db_status["down"]
                    and db_status["down_seconds"] >= DB_DOWN_ALERT_THRESHOLD_SEC
                    and (
                        _last_db_down_alert_monotonic is None
                        or (now_mono - _last_db_down_alert_monotonic) >= DB_DOWN_ALERT_COOLDOWN_SEC
                    )
                ):
                    _last_db_down_alert_monotonic = now_mono
                    safe_send_telegram(
                        f"ALERT: Centaurus Cloud DB sync failing for {int(db_status['down_seconds'] // 60)} min "
                        f"(attempts={db_status['retry_attempts']}, pending_rows={pending_total}). "
                        f"Records are safely buffered in local SQLite."
                    )

                # Safety net: if Cloud DB stays down longer than MAX_OUTAGE_BEFORE_RESTART_SECONDS (30 min), restart once to recover
                try:
                    max_outage_sec = max(60, int(getattr(gvl, "MAX_OUTAGE_BEFORE_RESTART_SECONDS", 1800)))
                    if db_status["down"] and db_status["down_seconds"] >= max_outage_sec:
                        logger.critical(
                            "Cloud DB unreachable for %.0fs (>= MAX_OUTAGE_BEFORE_RESTART_SECONDS=%ds); restarting service to recover.",
                            db_status["down_seconds"],
                            max_outage_sec,
                            extra={"status_color": "red"},
                        )
                        restart_program(
                            reason=f"Cloud DB outage exceeded {max_outage_sec}s ({int(db_status['down_seconds'])}s down)"
                        )
                        return
                except Exception as outage_err:
                    logger.error("Error in max-outage restart guard: %s", outage_err, exc_info=True)

            consecutive_errors = 0
        except Exception as loop_err:
            consecutive_errors += 1
            logger.error(
                "Unhandled error in data_retrieval_repeater iteration (%d/%d): %s",
                consecutive_errors,
                MAX_CONSECUTIVE_LOOP_ERRORS,
                loop_err,
                exc_info=True,
            )
            if consecutive_errors >= MAX_CONSECUTIVE_LOOP_ERRORS:
                restart_program(
                    reason=f"Exceeded {MAX_CONSECUTIVE_LOOP_ERRORS} consecutive loop errors: {loop_err}"
                )
            time.sleep(2)

        time.sleep(0.01)


def main():
    global _last_db_down_alert_monotonic, _last_mqtt_down_alert_monotonic, _last_no_save_alert_monotonic, _last_pending_growth_alert_monotonic
    logger.info(
        "Starting Centaurus Pump Automation Service (PID=%s, USE_DUMMY_DATA=%s, DB_RETRY_INTERVAL_SEC=%s)",
        os.getpid(),
        getattr(gvl, "USE_DUMMY_DATA", False),
        getattr(gvl, "DB_RETRY_INTERVAL_SEC", 120),
    )
    signal.signal(signal.SIGINT, _handle_shutdown_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_shutdown_signal)

    gvl.log_config_safety_table()
    db_info = db.get_masked_cloud_db_info()
    logger.info(
        "Cloud DB target (masked): host=%s | port=%s | database=%s | table=%s | alerts_table=%s",
        db_info["host"],
        db_info["port"],
        db_info["database"],
        db_info["table"],
        db_info["alerts_table"],
    )
    allowed, guard_reason = db.validate_dummy_target_table(db_info["table"], db_info["alerts_table"])
    if not allowed:
        logger.critical(guard_reason)
        flush_logs()
        sys.exit(1)

    def _on_mqtt_recovery(down_seconds, host, port):
        safe_send_telegram(
            f"RECOVERED: Centaurus MQTT broker ({host}:{port}) reconnected after {int(down_seconds // 60)} min outage."
        )

    mqtt.set_recovery_callback(_on_mqtt_recovery)

    local_ready = db.init_local_db()
    cloud_ok = db.test_cloud_connection_at_startup()
    db.start_cloud_sync_worker()
    watchdog_thread = threading.Thread(target=_watchdog_loop, name="WatchdogThread", daemon=True)
    watchdog_thread.start()

    try:
        if not plc.check_controller_availability(stop_event=_stop_event):
            logger.info("Shutdown requested before controller became available.")
            cleanup_resources()
            return
        mqtt_ok = mqtt.connect(stop_event=_stop_event, background=True)

        total_ctrls = sum(len(d.get("controllers", [])) for d in (getattr(gvl, "parameter_list", []) or []))
        is_dummy = getattr(gvl, "USE_DUMMY_DATA", False)
        plc_banner = f"DUMMY MODE ({total_ctrls}/{total_ctrls} simulated)" if is_dummy else f"{total_ctrls}/{total_ctrls} connected"
        cloud_banner = (
            "NOT CONFIGURED"
            if not db.is_cloud_db_configured()
            else ("CONNECTED" if cloud_ok else "DOWN (retrying every 120s)")
        )
        mqtt_banner = "CONNECTED" if (mqtt_ok and mqtt.is_connected()) else f"DISCONNECTED ({mqtt.get_status_with_reason()})"

        logger.info("================ STARTUP SUMMARY ================")
        logger.info("Cloud Target    : %s.%s", db_info["database"], db_info["table"])
        logger.info("PLC controllers : %s", plc_banner, extra={"status_color": "green" if total_ctrls > 0 else "red"})
        logger.info("Local SQLite    : %s", "READY" if local_ready else "ERROR", extra={"status_color": "green" if local_ready else "red"})
        logger.info(
            "Cloud MySQL     : %s",
            cloud_banner,
            extra={"status_color": "green" if cloud_ok else ("yellow" if db.is_cloud_db_configured() else "red")},
        )
        logger.info(
            "MQTT            : %s",
            mqtt_banner,
            extra={"status_color": "green" if (mqtt_ok and mqtt.is_connected()) else "yellow"},
        )
        logger.info("=================================================")

        data_retrieval_repeater()
        logger.info("Main loop exited cleanly; cleaning up resources.")
        cleanup_resources()
    except KeyboardInterrupt:
        logger.info("Shutdown requested via KeyboardInterrupt")
        _stop_event.set()
        cleanup_resources()
        sys.exit(0)
    except Exception as e:
        logger.critical("Fatal error in main(): %s", e, exc_info=True)
        restart_program(reason=f"Fatal error in main(): {e}")


if __name__ == "__main__":
    main()

