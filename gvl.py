import json
import pyads
import os
from app_logger import get_logger

logger = get_logger(__name__)

client_id = 15
location_id = 7
zone_id = 11
zone_name = ''

#controller_net_id="5.103.235.210.1.1"
controller_port = 851 # use 801 for tc2, use 851 for tc3
plc_val_prefix = '.' # use . for tc2, use .GVL for tc3
TANK_PLC_NET_ID = os.environ.get("CENTAURUS_TANK_PLC_NET_ID", "192.168.20.69.1.1")

# ============================================================
# RELIABILITY, RETRY & TEST MODE SETTINGS
# ============================================================
# Wait 120 seconds before retrying Cloud DB after a connection failure
DB_RETRY_INTERVAL_SEC = 120
# Sync local SQLite data to Cloud MySQL once every 2 minutes (120 seconds)
SYNC_INTERVAL_SECONDS = max(10, int(os.environ.get("CENTAURUS_SYNC_INTERVAL_SEC", "120")))
# Restart the app if Cloud DB stays unreachable for 30 minutes (1800 seconds)
MAX_OUTAGE_BEFORE_RESTART_SECONDS = max(60, int(os.environ.get("CENTAURUS_MAX_OUTAGE_BEFORE_RESTART_SEC", "1800")))
USE_DUMMY_DATA = os.environ.get("CENTAURUS_USE_DUMMY_DATA", "false").strip().lower() in ("1", "true", "yes")
LOCAL_DB_RETENTION_DAYS = int(os.environ.get("CENTAURUS_LOCAL_DB_RETENTION_DAYS", "7"))
MEMORY_BUFFER_MAX_SIZE = int(os.environ.get("CENTAURUS_MEMORY_BUFFER_MAX_SIZE", "500"))

# LOAD EXTERNAL CONFIGURATION
# ============================================================

# Current project directory
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Parent directory where config.json is located
PARENT_DIR = os.path.dirname(PROJECT_DIR)

# External config.json path (env var, parent dirs, or project dir)
_env_config_path = os.environ.get("CENTAURUS_CONFIG_PATH")
if _env_config_path:
    CONFIG_JSON_PATH = _env_config_path
else:
    _candidates = [
        os.path.join(PROJECT_DIR, "config.json"),
        os.path.join(PARENT_DIR, "config.json"),
    ]
    _cur = PARENT_DIR
    for _ in range(3):
        _nxt = os.path.dirname(_cur)
        if _nxt == _cur:
            break
        _candidates.append(os.path.join(_nxt, "config.json"))
        _cur = _nxt
    CONFIG_JSON_PATH = next((p for p in _candidates if os.path.isfile(p) and os.access(p, os.R_OK)), _candidates[0])

# Load configuration safely (fall back to environment variables if config.json is absent)
config = {}
try:
    with open(CONFIG_JSON_PATH, "r", encoding="utf-8") as file:
        config = json.load(file)
    logger.info("External configuration loaded successfully from %s", CONFIG_JSON_PATH)
except FileNotFoundError:
    logger.warning("Configuration file not found at %s; using environment variables / defaults", CONFIG_JSON_PATH)
except Exception as e:
    logger.error("Failed to load configuration from %s: %s; using environment variables / defaults", CONFIG_JSON_PATH, e, exc_info=True)


# ============================================================
# MQTT CONFIGURATION
# ============================================================

_cfg_mqtt = config.get("mqtt", {})
mqtt_broker_details = {
    "server_url": os.environ.get("CENTAURUS_MQTT_URL", _cfg_mqtt.get("server_url", "")),
    "user": os.environ.get("CENTAURUS_MQTT_USER", _cfg_mqtt.get("user", "")),
    "pass": os.environ.get("CENTAURUS_MQTT_PASS", _cfg_mqtt.get("pass", "")),
    "port": os.environ.get("CENTAURUS_MQTT_PORT", _cfg_mqtt.get("port", 8883)),
}
try:
    mqtt_broker_details["port"] = int(mqtt_broker_details["port"])
except (TypeError, ValueError):
    pass

# ============================================================
# DATABASE & SERVICE CREDENTIALS (env vars override config.json)
# ============================================================

_cfg_db = config.get("database", {})
cloud_db_config = {
    "host": os.environ.get("CENTAURUS_DB_HOST", _cfg_db.get("host", "")),
    "user": os.environ.get("CENTAURUS_DB_USER", _cfg_db.get("user", "")),
    "password": os.environ.get("CENTAURUS_DB_PASSWORD", _cfg_db.get("password", "")),
    "database": os.environ.get("CENTAURUS_DB_NAME", _cfg_db.get("database", "")),
    "port": int(os.environ.get("CENTAURUS_DB_PORT", _cfg_db.get("port", 3306) or 3306)),
    "charset": "utf8mb4",
}

# Single config key for target pumps table: database.table (or CENTAURUS_CLOUD_TABLE env override)
_raw_pumps_table = os.environ.get("CENTAURUS_CLOUD_TABLE")
if _raw_pumps_table is None:
    _raw_pumps_table = _cfg_db.get("table", "")
cloud_db_tables = {
    "pumps": str(_raw_pumps_table or "").strip() or "centaurus_water_pumps",
    "fuel": os.environ.get("CENTAURUS_FUEL_TABLE", _cfg_db.get("fuel_table", "centaurusDieselpumpFuel")) or "centaurusDieselpumpFuel",
    "alerts": os.environ.get("CENTAURUS_ALERTS_TABLE", _cfg_db.get("alerts_table", "centaurus_alerts")) or "centaurus_alerts",
}

ALLOW_DUMMY_ON_PROD_TABLE = str(
    os.environ.get("CENTAURUS_ALLOW_DUMMY_ON_PROD_TABLE", _cfg_db.get("allow_dummy_on_prod_table", False))
).strip().lower() in ("1", "true", "yes")


def _mask_config_value(key_name, value, is_secret=False):
    """Return a safely masked representation of a config value for startup logging."""
    s = str(value if value is not None else "").strip()
    if not s:
        return "<empty>"
    if is_secret:
        return f"*** (len={len(s)})"
    if "host" in key_name and "." in s:
        parts = s.split(".")
        if len(parts) >= 3:
            return f"{parts[0][:6]}***.***.{parts[-2]}.{parts[-1]}"
    if "user" in key_name and len(s) > 2:
        return f"{s[:2]}***"
    return s


def log_config_safety_table():
    """Print a masked table of required/optional config keys and emit one ERROR per missing required key.

    Returns list of missing/empty required key names.
    """
    specs = [
        ("database.host", True, os.environ.get("CENTAURUS_DB_HOST") is not None or "host" in _cfg_db, cloud_db_config.get("host", ""), False),
        ("database.user", True, os.environ.get("CENTAURUS_DB_USER") is not None or "user" in _cfg_db, cloud_db_config.get("user", ""), False),
        ("database.password", True, os.environ.get("CENTAURUS_DB_PASSWORD") is not None or "password" in _cfg_db, cloud_db_config.get("password", ""), True),
        ("database.database", True, os.environ.get("CENTAURUS_DB_NAME") is not None or "database" in _cfg_db, cloud_db_config.get("database", ""), False),
        ("database.table", True, os.environ.get("CENTAURUS_CLOUD_TABLE") is not None or "table" in _cfg_db, _raw_pumps_table, False),
        ("mqtt.server_url", True, os.environ.get("CENTAURUS_MQTT_URL") is not None or "server_url" in _cfg_mqtt, mqtt_broker_details.get("server_url", ""), False),
        ("mqtt.port", True, os.environ.get("CENTAURUS_MQTT_PORT") is not None or "port" in _cfg_mqtt, mqtt_broker_details.get("port", ""), False),
        ("mqtt.user", False, os.environ.get("CENTAURUS_MQTT_USER") is not None or "user" in _cfg_mqtt, mqtt_broker_details.get("user", ""), False),
        ("mqtt.pass", False, os.environ.get("CENTAURUS_MQTT_PASS") is not None or "pass" in _cfg_mqtt, mqtt_broker_details.get("pass", ""), True),
        ("CENTAURUS_TELEGRAM_BOT_TOKEN", False, "CENTAURUS_TELEGRAM_BOT_TOKEN" in os.environ, os.environ.get("CENTAURUS_TELEGRAM_BOT_TOKEN", ""), True),
    ]

    missing_required = []
    logger.info("================ CONFIG SAFETY CHECK ================")
    logger.info("%-30s | %-8s | %-8s | %s", "KEY", "REQUIRED", "STATUS", "VALUE (MASKED)")
    logger.info("-" * 76)
    for key_name, required, key_present, val, is_secret in specs:
        val_str = str(val if val is not None else "").strip()
        if not key_present:
            status = "MISSING"
        elif not val_str:
            status = "EMPTY"
        else:
            status = "PRESENT"

        masked = _mask_config_value(key_name, val_str, is_secret=is_secret) if status == "PRESENT" else f"<{status.lower()}>"
        logger.info("%-30s | %-8s | %-8s | %s", key_name, "YES" if required else "NO", status, masked)

        if required and status != "PRESENT":
            missing_required.append((key_name, status))

    logger.info("=====================================================")
    for key_name, status in missing_required:
        logger.error("Missing or empty required configuration key: '%s' (status=%s). Check config.json or environment variables.", key_name, status)
    return [k for k, _ in missing_required]

_cfg_mongo = config.get("mongo", {})
mongo_db_config = {
    "uri": os.environ.get("CENTAURUS_MONGO_URI", _cfg_mongo.get("uri", "mongodb://localhost:27017/")),
    "database": os.environ.get("CENTAURUS_MONGO_DB", _cfg_mongo.get("database", "octopus")),
    "collection": os.environ.get("CENTAURUS_MONGO_COLLECTION", _cfg_mongo.get("collection", "octopus-server-room-monitoring-log")),
}

data_sendable_from_gvl = {
    "device_type": "pumps",
    "data": []
}

_cfg_email = config.get("email", {})
email_details = {
    "url": os.environ.get("CENTAURUS_EMAIL_URL") or _cfg_email.get("url") or "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/device_update_status",
    "username": os.environ.get("CENTAURUS_EMAIL_USER") or _cfg_email.get("username") or "quantum_email_alerts_username",
    "password": os.environ.get("CENTAURUS_EMAIL_PASSWORD") or _cfg_email.get("password") or "pwd_email_alerts_user",
}

_cfg_blu = config.get("blu_app", {})
blu_app_details = {
    "url": os.environ.get("CENTAURUS_BLU_URL") or _cfg_blu.get("url") or "https://pay.bluapps.in/api/addnewsr.php",
    "authkey": os.environ.get("CENTAURUS_BLU_AUTHKEY") or _cfg_blu.get("authkey") or "038692fa-25dd-11ee-be56-0242ac120002",
}

sendMqttData = True

parameter_list = [
    {
        "device_type": "pumps",
        "mqtt_topic": "centauruspumps",
        "table": cloud_db_tables["pumps"],
        "frequency": 3600,
        "counter": 0,
        "controllers": [
            {
                "controller_name": "DOMESTIC-PLC-PANEL",
                "controller_net_id": '192.168.20.69.1.1',
                "dbWrite": True,
                "controllerObj": None,
                "items": [
                    {
                        "id": " AwingOverheadDomesticTankSensor1",
                        "name": "Overhead Domestic Tank sensor 1(A wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "overHeadDomesticTankLevelTotalCapacity3",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLevelTotalCapacity3",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankLevelPercentage3",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLevelPercentage3",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankLiters3",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLiters3",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankTrend3",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankTrend3",
                                "dbWrite": True,
                            }
                        ]
                    },
                    {
                        "id": "AwingOverheadDomesticTankSensor2",
                        "name": "Overhead Domestic Tank sensor 2 (A Wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "overHeadDomesticTankLevelTotalCapacity4",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLevelTotalCapacity4",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankLevelPercentage4",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLevelPercentage4",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankLiters4",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLiters4",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankTrend4",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankTrend4",
                                "dbWrite": True,
                            }
                        ]
                    },
                    {
                        "id": "BwingOverheadDomesticTankSensor1",
                        "name": "Overhead Domestic Tank Sensor 1 (B Wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "overHeadDomesticTankLevelTotalCapacity5",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLevelTotalCapacity5",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankLevelPercentage5",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLevelPercentage5",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankLiters5",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLiters5",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankTrend5",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankTrend5",
                                "dbWrite": True,
                            }
                        ]
                    },
                    {
                        "id": "BwingOverheadDomesticTankSensor2",
                        "name": "Overhead Domestic Tank Sensor 1 (B Wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "overHeadDomesticTankLevelTotalCapacity6",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLevelTotalCapacity6",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankLevelPercentage6",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLevelPercentage6",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankLiters6",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankLiters6",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadDomesticTankTrend6",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadDomesticTankTrend6",
                                "dbWrite": True,
                            }
                        ]
                    },
                    {
                        "id": "underGroundDomesticTank1",
                        "name": "under Ground Domestic Tank 1",
                        "parameters": [
                            {
                                "PLCVariableName": "underGroundDomesticTankLevelTotalCapacity1",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundDomesticTankLevelTotalCapacity1",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundDomesticTankLevelPercentage1",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundDomesticTankLevelPercentage1",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundDomesticTankLiters1",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundDomesticTankLiters1",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundDomesticTankTrend1",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundDomesticTankTrend1",
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "underGroundDomesticTank2",
                        "name": "under Ground Domestic Tank 2",
                        "parameters": [
                            {
                                "PLCVariableName": "underGroundDomesticTankLevelTotalCapacity2",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundDomesticTankLevelTotalCapacity2",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundDomesticTankLevelPercentage2",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundDomesticTankLevelPercentage2",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundDomesticTankLiters2",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundDomesticTankLiters2",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundDomesticTankTrend2",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundDomesticTankTrend2",
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "AwingdomesticPump1",
                        "name": "Domestic Pump 1 (A wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "aWingDomesticPump1RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump1TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump1DpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump1ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump1OnOffCommand",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "onoffCommand",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump1AutoMatualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                             {
                                "PLCVariableName": "aWingDomesticPump1Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },

                        ]
                    },
                    {
                        "id": "AwingdomesticPump2",
                        "name": "Domestic Pump 2 (A wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "aWingDomesticPump2RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump2TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump2DpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump2ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump2OnOffCommand",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "onoffCommand",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump2AutoMatualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingDomesticPump2Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "BwingdomesticPump1",
                        "name": "Domestic Pump 1 (B wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "bWingDomesticPump1RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump1TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump1DpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump1ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump1OnOffCommand",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "onoffCommand",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump1AutoMatualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump1Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "BwingdomesticPump2",
                        "name": "Domestic Pump 2 (B wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "bWingDomesticPump2RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump2TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump2DpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump2ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump2OnOffCommand",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "onoffCommand",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump2AutoMatualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingDomesticPump2Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                ]
            },
            {
                "controller_name": "FLUSHING-CX",
                "controller_net_id": '192.168.20.71.1.1',
                "dbWrite": True,
                "controllerObj": None,
                "items": [
                    {
                        "id": " AwingOverheadFlushingTankSensor1",
                        "name": "Overhead Domestic Tank sensor 1(A wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "overHeadFlushTankLevelTotalCapacity3",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadFlushTankLevelTotalCapacity3",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadFlushTankLevelPercentage3",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadFlushTankLevelPercentage3",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadFlushTankLiters3",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadFlushTankLiters3",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadFlushTankTrend3",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadFlushTankTrend3",
                                "dbWrite": True,
                            },
                            # {
                            #     "PLCVariableName": "aWingDomesticPump1Error",
                            #     "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName": "pumpError",
                            #     "columnName": "error",
                            #     "lastValue": None,
                            #     "dbWrite": True,
                            # },
                        ]
                    },
                   
                   
                    {
                        "id": " BwingOverheadFlushingTankSensor1",
                        "name": "Overhead Domestic Tank sensor 1(B wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "overHeadFlushTankLevelTotalCapacity5",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadFlushTankLevelTotalCapacity5",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadFlushTankLevelPercentage5",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadFlushTankLevelPercentage5",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadFlushTankLiters5",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadFlushTankLiters5",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "overHeadFlushTankTrend5",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "overHeadFlushTankTrend5",
                                "dbWrite": True,
                            }
                        ]
                    },
                   
                    {
                        "id": "undergroundHVACTankSensor1",
                        "name": "underground HVAC Tank sensor 1(B wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "underGroundHvacTankLevelTotalCapacity",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundHvacTankLevelTotalCapacity",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundHvacTankLevelPercentage",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundHvacTankLevelPercentage",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundHvacTankLiters",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundHvacTankLiters",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundHvacTankTrend",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundHvacTankTrend",
                                "dbWrite": True,
                            }
                        ]
                    },
                    {
                        "id": "undergroundSTPTankSensor1",
                        "name": "underground STP Tank sensor 1(B wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "underGroundStpTank1LevelTotalCapacity",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundStpTank1LevelTotalCapacity",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundStpTank1LevelPercentage",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundStpTank1LevelPercentage",
                                "columnName": "tank_level_percentage",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundStpTank1Liters",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundStpTank1Trend",
                                "columnName": "tank_level_litres",
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "underGroundHvacTankTrend",
                                "PLCVariableDataType": pyads.PLCTYPE_INT,
                                "MQTTVariableName": "underGroundHvacTankTrend",
                                "dbWrite": True,
                            }
                        ]
                    },
                    {
                        "id": "AwingflushingPump1",
                        "name": "Flushing Pump 1 (A wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "aWingFlushPump1RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingFlushPump1TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingFlushPump1DpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingFlushPump1ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            # {
                            #     "PLCVariableName": "aWingFlushingPump1OnOffCommand",
                            #     "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName": "onoffCommand",
                            #     "lastValue": None,
                            #     "dbWrite": True,
                            # },
                            {
                                "PLCVariableName": "aWingFlushPump1AutoMatualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingFlushPump1Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "AwingflushingPump2",
                        "name": "Flushing Pump 2 (A wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "aWingFlushPump2RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingFlushPump2TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingFlushPump2DpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingFlushPump2ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            # {
                            #     "PLCVariableName": "aWingFlushingPump2OnOffCommand",
                            #     "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName": "onoffCommand",
                            #     "lastValue": None,
                            #     "dbWrite": True,
                            # },
                            {
                                "PLCVariableName": "aWingFlushPump2AutoMatualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "aWingFlushPump2Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "BwingflushingPump1",
                        "name": "Flushing Pump 1 (B wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "bWingFlushPump1RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingFlushPump1TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingFlushPump1DpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingFlushPump1ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            # {
                            #     "PLCVariableName": "bWingFlushingPump1OnOffCommand",
                            #     "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName": "onoffCommand",
                            #     "lastValue": None,
                            #     "dbWrite": True,
                            # },
                            {
                                "PLCVariableName": "bWingFlushPump1AutoMatualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingFlushPump1Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },

                        ]
                    },
                    {
                        "id": "BwingflushingPump2",
                        "name": "Flushing Pump 2 (B wing)",
                        "parameters": [
                            {
                                "PLCVariableName": "bWingFlushPump2RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingFlushPump2TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingFlushPump2DpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingFlushPump2ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            # {
                            #     "PLCVariableName": "bWingFlushingump2OnOffCommand",
                            #     "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName": "onoffCommand",
                            #     "lastValue": None,
                            #     "dbWrite": True,
                            # },
                            {
                                "PLCVariableName": "bWingFlushPump2AutoMatualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "bWingFlushPump2Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    # {
                    #     "id": "dcpPump1",
                    #     "name": "dcp Pump 2",
                    #     "parameters": [
                    #         {
                    #             "PLCVariableName": "dcpPump1RunStatus",
                    #             "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                    #             "MQTTVariableName": "RunStatus",
                    #             "columnName": "run_status",
                    #             "lastValue": None,
                    #             "dbWrite": True,
                    #         },
                    #         {
                    #             "PLCVariableName": "dcpPump1TripStatus",
                    #             "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                    #             "MQTTVariableName": "TripStatus",
                    #             "columnName": "trip_status",
                    #             "lastValue": None,
                    #             "dbWrite": True,
                    #         },
                           
                            
                           
                    #     ]
                    # },
                    #  {
                    #     "id": "dcpPump2",
                    #     "name": "dcp Pump 2",
                    #     "parameters": [
                    #         {
                    #             "PLCVariableName": "dcpPump2RunStatus",
                    #             "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                    #             "MQTTVariableName": "RunStatus",
                    #             "columnName": "run_status",
                    #             "lastValue": None,
                    #             "dbWrite": True,
                    #         },
                    #         {
                    #             "PLCVariableName": "dcpPump2TripStatus",
                    #             "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                    #             "MQTTVariableName": "TripStatus",
                    #             "columnName": "trip_status",
                    #             "lastValue": None,
                    #             "dbWrite": True,
                    #         },
                  
                    #     ]
                    # }
                ]
            },
            {
                "controller_name": "FIRE-FIGHTING-PLC-PANEL",
                "controller_net_id": "192.168.20.68.1.1",
                "dbWrite": True,
                "controllerObj": None,
                "items": [
                    {
                        "id": "sprinklerJockeyPump",
                        "name": "Sprinkler Jockey Pump",
                        "parameters": [
                            {
                                "PLCVariableName": "sprinklerJockeyPumpRunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerJockeyPumpTripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerJockeyPumpDpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerJockeyPumpActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerJockeyPumpAutoManualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerJockeyPumpError",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "sprinklerMainPump",
                        "name": "Sprinkler Main Pump",
                        "parameters": [
                            {
                                "PLCVariableName": "sprinklerMainPumpRunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerMainPumpTripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerMainPumpDpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerMainPumpActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerMainAutoManualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "sprinklerMainPumpError",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            
                        ]
                    },
                    {
                        "id": "boosterPump1",
                        "name": "Booster Pump 1",
                        "parameters": [
                            {
                                "PLCVariableName": "boosterPump1RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "boosterPump1TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            # {
                            #     "PLCVariableName": "boosterPump1DpStatus",
                            #     "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName": "DPStatus",
                            #     "columnName": "DP_status",
                            #     "lastValue": None,
                            #     "dbWrite": True,
                            # },
                            {
                                "PLCVariableName": "boosterPump1ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "boosterPump1AutoManualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "boosterPump1Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "boosterPump2",
                        "name": "Booster Pump 2",
                        "parameters": [
                            {
                                "PLCVariableName": "boosterPump2RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "boosterPump2TripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            # {
                            #     "PLCVariableName": "boosterPump2DpStatus",
                            #     "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName": "DPStatus",
                            #     "columnName": "DP_status",
                            #     "lastValue": None,
                            #     "dbWrite": True,
                            # },
                            {
                                "PLCVariableName": "boosterPump2ActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "boosterPump2AutoManualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "boosterPump2Error",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "hydrantJockeyPump",
                        "name": "Hydrant Jockey Pump",
                        "parameters": [
                            {
                                "PLCVariableName": "hydrantJockeyPumpRunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantJockeyPumpTripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantJockeyPumpDpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantJockeyPumpActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantJockeyPumpAutoManualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantJockeyPumpError",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "hydrantMainPump",
                        "name": "Hydrant Main Pump",
                        "parameters": [
                            {
                                "PLCVariableName": "hydrantMainPumpRunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantMainPumpTripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantMainPumpDpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantMainPumpActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantMainPumpAutoManualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "hydrantMainPumpError",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                        ]
                    },
                    {
                        "id": "dieselPump",
                        "name": "Diesel Pump",
                        "parameters": [
                            {
                                "PLCVariableName": "dieselPumpRunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "dieselPumpTripStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "TripStatus",
                                "columnName": "trip_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "dieselPumpDpStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "DPStatus",
                                "columnName": "DP_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "dieselPumpActualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "ActualStatus",
                                "columnName": "actual_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "dieselPumpAutoManualStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "AutoManualStatus",
                                "columnName": "auto",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            {
                                "PLCVariableName": "diesellevel",
                                "PLCVariableDataType": pyads.PLCTYPE_REAL,
                                "MQTTVariableName": "diesellevel",
                                "columnName": "fuel_level",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                             {
                                "PLCVariableName": "dieselPumpError",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "pumpError",
                                "columnName": "error",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                            
                        ]
                    }
                ]
            },
            {
                "controller_name": "WTP-PLANT-CX",
                "controller_net_id": "192.168.20.82.1.1",
                "dbWrite": True,
                "controllerObj": None,
                "items": [
                    {
                        "id": "FilterFeedPump1",
                        "name": "Filter Feed Pump 1",
                        "parameters": [
                            {
                                "PLCVariableName": "FilterFeedPump1RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                       
                        ]
                  
                    },
                    {
                        "id": "FilterFeedPump2",
                        "name": "Filter Feed Pump 2",
                        "parameters": [
                            {
                                "PLCVariableName": "FilterFeedPump2RunStatus",
                                "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                                "MQTTVariableName": "RunStatus",
                                "columnName": "run_status",
                                "lastValue": None,
                                "dbWrite": True,
                            },
                       
                        ]
                  
                    },
                    # {
                    #     "id": "FilterFeedPump3",
                    #     "name": "Filter Feed Pump 3",
                    #     "parameters": [
                    #         {
                    #             "PLCVariableName": "MixerForBRTankRunStatus",
                    #             "PLCVariableDataType": pyads.PLCTYPE_BOOL,
                    #             "MQTTVariableName": "RunStatus",
                    #             "columnName": "run_status",
                    #             "lastValue": None,
                    #             "dbWrite": True,
                    #         },
                       
                    #     ]
                  
                    # },
                ]
            },
        ]
    }
]
#=======================================================================================================

#===============================================================================================================
pyads_datatype_map = {
    'REAL' : pyads.PLCTYPE_REAL,
    'BOOL' : pyads.PLCTYPE_BOOL
}

previous_temperature_reading = 0
temperature_difference_trigger = 0.005
fan_trigger_temperature = 30
fan_mode = 0 #0- auto,1-manual
fan_status=0