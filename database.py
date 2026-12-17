import json
import os
import sqlite3
import threading
from datetime import datetime
import mysql.connector
from app_logger import get_logger

logger = get_logger(__name__)
logger.info("database module loaded")

# Get the directory where database.py is located
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Go one level up to the parent folder
PARENT_DIR = os.path.dirname(PROJECT_DIR)

# Path to external config.json
CONFIG_JSON_PATH = os.path.join(PARENT_DIR, "config.json")

# Local SQLite database file path
LOCAL_SQLITE_DB_PATH = os.path.join(PROJECT_DIR, "local_centaurus.db")

# Load database configuration
try:
    with open(CONFIG_JSON_PATH, "r", encoding="utf-8") as file:
        db_config = json.load(file)
    cloud_conn_params = db_config["database"]
    logger.info("Database configuration loaded successfully from %s", CONFIG_JSON_PATH)
except Exception as e:
    logger.critical("Failed to load database configuration from %s: %s", CONFIG_JSON_PATH, e, exc_info=True)
    raise

local_conn_params = {
    "db_path": LOCAL_SQLITE_DB_PATH,
}

local_table = "local_centaurus_water_pumps"
cloud_table = "centaurus_water_pumps"

# Connection management
_cloud_connection = None
_local_connection = None
_local_db_lock = threading.Lock()
_local_db_initialized = False


def init_local_db():
    """Initialize local SQLite database and create required tables if they do not exist."""
    global _local_db_initialized
    with _local_db_lock:
        if _local_db_initialized:
            return True
        conn = None
        try:
            conn = sqlite3.connect(LOCAL_SQLITE_DB_PATH, timeout=15, check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS local_centaurus_water_pumps (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pump_id TEXT,
                    pump_name TEXT,
                    run_status INTEGER,
                    trip_status INTEGER,
                    dt TEXT,
                    DP_status INTEGER,
                    actual_status INTEGER,
                    auto INTEGER
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS local_centaurus_diesel_fuel (
                    local_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pump_id TEXT,
                    fuelLevel REAL,
                    dt TEXT,
                    tm TEXT,
                    dttm TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS local_centaurus_alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dt TEXT,
                    type INTEGER,
                    message TEXT,
                    ack INTEGER
                )
                """
            )
            conn.commit()
            _local_db_initialized = True
            logger.info("Local SQLite database initialized at %s", LOCAL_SQLITE_DB_PATH)
            return True
        except Exception as e:
            logger.error("Failed to initialize local SQLite database: %s", e, exc_info=True)
            return False
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


def get_cloud_connection():
    """Get or create cloud MySQL database connection."""
    global _cloud_connection
    try:
        if _cloud_connection is None or not _cloud_connection.is_connected():
            params = dict(cloud_conn_params)
            params.setdefault("connection_timeout", 15)
            _cloud_connection = mysql.connector.connect(**params)
            logger.info("Created new cloud database connection")
        return _cloud_connection
    except Exception as e:
        logger.error("Failed to get cloud connection: %s", e, exc_info=True)
        _cloud_connection = None
        return None


def get_local_connection():
    """Get or create local SQLite database connection."""
    global _local_connection
    try:
        init_local_db()
        if _local_connection is None:
            _local_connection = sqlite3.connect(
                LOCAL_SQLITE_DB_PATH,
                timeout=15,
                check_same_thread=False,
            )
            logger.info("Created new local SQLite connection (%s)", LOCAL_SQLITE_DB_PATH)
        return _local_connection
    except Exception as e:
        logger.error("Failed to get local SQLite connection: %s", e, exc_info=True)
        _local_connection = None
        return None


def close_connections():
    """Close all cloud and local database connections."""
    global _cloud_connection, _local_connection

    try:
        if _cloud_connection and _cloud_connection.is_connected():
            _cloud_connection.close()
            logger.info("Closed cloud database connection")
    except Exception as e:
        logger.warning("Error closing cloud connection: %s", e)
    finally:
        _cloud_connection = None

    try:
        if _local_connection is not None:
            _local_connection.close()
            logger.info("Closed local SQLite connection")
    except Exception as e:
        logger.warning("Error closing local SQLite connection: %s", e)
    finally:
        _local_connection = None


def _extract_pump_tuple(pump, timestamp):
    """Normalize a pump dict (status-change or MQTT-style) into an 8-column DB tuple."""
    if "run_status" in pump:
        return (
            pump.get("id"),
            pump.get("name"),
            int(bool(pump.get("run_status", False))),
            int(bool(pump.get("trip_status", False))),
            timestamp,
            int(bool(pump.get("DP_status", False))),
            int(bool(pump.get("actual_status", False))),
            int(bool(pump.get("auto", False))),
        )

    params = pump.get("parameters", {})
    item_id = pump.get("item_id", "")
    item_name = pump.get("item_name")

    if "FilterFeedPump" in str(item_id):
        return (
            item_id,
            item_name,
            int(bool(params.get("RunStatus", False))),
            0,
            timestamp,
            0,
            0,
            0,
        )

    return (
        item_id,
        item_name,
        int(bool(params.get("RunStatus", False))),
        int(bool(params.get("TripStatus", False))),
        timestamp,
        int(bool(params.get("DPStatus", False))) if "DP_status" in pump or "DPStatus" in params else 0,
        int(bool(params.get("ActualStatus", False))),
        int(bool(params.get("AutoManualStatus", False))),
    )


def insert_pump_batch_to_local(pump_list, diesel_pump_data=None):
    """Insert batch of pump records and diesel fuel record to local SQLite database."""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    pump_values = []
    failed_pumps = []

    for pump in pump_list:
        try:
            pump_values.append(_extract_pump_tuple(pump, timestamp))
        except Exception as e:
            pump_id = pump.get("item_id", pump.get("id", "unknown"))
            logger.warning("Failed to prepare pump %s for local DB: %s", pump_id, e)
            failed_pumps.append(pump_id)

    with _local_db_lock:
        connection = None
        cursor = None
        try:
            connection = get_local_connection()
            if not connection:
                logger.error("Failed to connect to local SQLite database")
                return False

            cursor = connection.cursor()

            if pump_values:
                sql_pump = """
                    INSERT INTO local_centaurus_water_pumps
                    (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """
                cursor.executemany(sql_pump, pump_values)
                logger.info("Inserted %d water pump records to local SQLite DB", len(pump_values))

            if diesel_pump_data:
                try:
                    params = diesel_pump_data.get("parameters", {})
                    if "diesellevel" in params:
                        fuel_level_rounded = round(float(params["diesellevel"]), 2)
                        dt, tm = timestamp.split(" ")
                        sql_fuel = """
                            INSERT INTO local_centaurus_diesel_fuel (pump_id, fuelLevel, dt, tm, dttm)
                            VALUES (?, ?, ?, ?, ?)
                        """
                        val_fuel = (
                            diesel_pump_data.get("item_id"),
                            fuel_level_rounded,
                            dt,
                            tm,
                            timestamp,
                        )
                        cursor.execute(sql_fuel, val_fuel)
                        logger.info("Inserted diesel pump fuel record (%s) to local SQLite DB", fuel_level_rounded)
                    else:
                        logger.warning("Diesel pump data missing 'diesellevel' field: %s", diesel_pump_data)
                except Exception as diesel_err:
                    logger.error("Error inserting diesel pump record to local SQLite DB: %s", diesel_err, exc_info=True)

            connection.commit()
            if failed_pumps:
                logger.warning("Skipped %d pumps due to preparation errors: %s", len(failed_pumps), failed_pumps)
            return True
        except Exception as e:
            logger.error("Error in local SQLite batch insert: %s", e, exc_info=True)
            if connection:
                try:
                    connection.rollback()
                except Exception:
                    pass
            return False
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass


def insert_pump_batch_to_cloud(pump_list, diesel_pump_data=None):
    """Insert batch of pump records directly to cloud MySQL database."""
    connection = None
    cursor = None

    try:
        connection = get_cloud_connection()
        if not connection:
            logger.error("Failed to connect to cloud database")
            return False

        cursor = connection.cursor()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        sql_pump = """
            INSERT INTO centaurus_water_pumps
            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """

        pump_values = []
        failed_pumps = []

        for pump in pump_list:
            try:
                pump_values.append(_extract_pump_tuple(pump, timestamp))
            except Exception as e:
                pump_id = pump.get("item_id", pump.get("id", "unknown"))
                logger.warning("Failed to prepare pump %s: %s", pump_id, e)
                failed_pumps.append(pump_id)

        if pump_values:
            try:
                cursor.executemany(sql_pump, pump_values)
                connection.commit()
                logger.info("Inserted %d water pump records to cloud", len(pump_values))
                if failed_pumps:
                    logger.warning("Skipped %d pumps due to preparation errors: %s", len(failed_pumps), failed_pumps)
            except Exception as e:
                logger.error("Error executing cloud batch insert: %s", e, exc_info=True)
                connection.rollback()
                success_count = 0
                for idx, val in enumerate(pump_values):
                    try:
                        cursor.execute(sql_pump, val)
                        connection.commit()
                        success_count += 1
                    except Exception as insert_error:
                        logger.error("Failed to insert record %d: %s", idx + 1, insert_error)
                        connection.rollback()
                logger.info("Successfully inserted %d out of %d records individually", success_count, len(pump_values))
        elif not diesel_pump_data:
            logger.warning("No valid pump records to insert")
            return False

        if diesel_pump_data:
            try:
                if "parameters" in diesel_pump_data and "diesellevel" in diesel_pump_data["parameters"]:
                    fuel_level_rounded = round(float(diesel_pump_data["parameters"]["diesellevel"]), 2)
                    sql_fuel = """
                        INSERT INTO centaurusDieselpumpFuel (id, fuelLevel, dt, tm, dttm)
                        VALUES (%s, %s, %s, %s, %s)
                    """
                    dt, tm = timestamp.split(" ")
                    val_fuel = (
                        diesel_pump_data.get("item_id"),
                        fuel_level_rounded,
                        dt,
                        tm,
                        timestamp,
                    )
                    cursor.execute(sql_fuel, val_fuel)
                    connection.commit()
                    logger.info("Inserted diesel pump fuel record: %s", fuel_level_rounded)
                else:
                    logger.warning("Diesel pump data missing 'diesellevel' field: %s", diesel_pump_data)
            except Exception as e:
                logger.error("Error inserting diesel pump record: %s", e, exc_info=True)

        return True
    except Exception as e:
        logger.error("Error in cloud batch insert: %s", e, exc_info=True)
        if connection:
            try:
                connection.rollback()
            except Exception:
                pass
        return False
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                pass


def insert_pump_records_batch(pump_list, diesel_pump_data=None):
    """
    Local-first persistence:
    1. Save pump & diesel fuel records to local SQLite DB first.
    2. Sync pending local records to Cloud MySQL DB.
    If cloud is unreachable, records remain safely in local SQLite until the next sync cycle.
    """
    logger.info("Saving %d pump records locally before cloud sync", len(pump_list))
    local_saved = insert_pump_batch_to_local(pump_list, diesel_pump_data)

    if local_saved:
        synced = transfer_and_delete_data(local_conn_params, cloud_conn_params, local_table, cloud_table)
        if not synced:
            logger.warning("Cloud sync deferred; records remain safely stored in local SQLite DB")
        return synced

    # Fallback: if local SQLite write failed, attempt direct cloud insert
    logger.warning("Local SQLite insert failed; attempting direct cloud insert")
    return insert_pump_batch_to_cloud(pump_list, diesel_pump_data)


def transfer_and_delete_data(local_conn_params=None, cloud_conn_params_arg=None, local_table_arg=None, cloud_table_arg=None):
    """Transfer all buffered records from local SQLite DB to Cloud MySQL DB and delete synced rows."""
    target_cloud_params = cloud_conn_params_arg or cloud_conn_params
    target_local_table = local_table_arg or local_table
    target_cloud_table = cloud_table_arg or cloud_table

    logger.info("Checking local SQLite DB for pending records to sync to cloud...")
    init_local_db()

    cloud_conn = None
    cloud_cursor = None

    with _local_db_lock:
        local_conn = None
        local_cursor = None
        try:
            local_conn = sqlite3.connect(LOCAL_SQLITE_DB_PATH, timeout=15, check_same_thread=False)
            local_cursor = local_conn.cursor()

            local_cursor.execute(
                f"SELECT id, pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto FROM {target_local_table}"
            )
            pump_rows = local_cursor.fetchall()

            local_cursor.execute(
                "SELECT local_id, pump_id, fuelLevel, dt, tm, dttm FROM local_centaurus_diesel_fuel"
            )
            fuel_rows = local_cursor.fetchall()

            local_cursor.execute(
                "SELECT id, dt, type, message, ack FROM local_centaurus_alerts"
            )
            alert_rows = local_cursor.fetchall()

            total_pending = len(pump_rows) + len(fuel_rows) + len(alert_rows)
            if total_pending == 0:
                logger.info("No pending local records to transfer to cloud.")
                return True

            logger.info(
                "Found pending local records: pumps=%d, diesel_fuel=%d, alerts=%d",
                len(pump_rows),
                len(fuel_rows),
                len(alert_rows),
            )

            params = dict(target_cloud_params)
            params.setdefault("connection_timeout", 15)
            cloud_conn = mysql.connector.connect(**params)
            cloud_cursor = cloud_conn.cursor()

            # 1. Sync water pump records
            if pump_rows:
                pump_ids = [row[0] for row in pump_rows]
                pump_payload = [row[1:] for row in pump_rows]
                sql_pump = (
                    f"INSERT INTO {target_cloud_table} "
                    "(pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
                )
                cloud_cursor.executemany(sql_pump, pump_payload)
                cloud_conn.commit()
                placeholders = ",".join(["?"] * len(pump_ids))
                local_cursor.execute(f"DELETE FROM {target_local_table} WHERE id IN ({placeholders})", pump_ids)
                local_conn.commit()
                logger.info("Transferred and cleared %d pump records from local SQLite to cloud", len(pump_rows))

            # 2. Sync diesel fuel records
            if fuel_rows:
                fuel_ids = [row[0] for row in fuel_rows]
                fuel_payload = [row[1:] for row in fuel_rows]
                sql_fuel = (
                    "INSERT INTO centaurusDieselpumpFuel (id, fuelLevel, dt, tm, dttm) "
                    "VALUES (%s, %s, %s, %s, %s)"
                )
                cloud_cursor.executemany(sql_fuel, fuel_payload)
                cloud_conn.commit()
                placeholders = ",".join(["?"] * len(fuel_ids))
                local_cursor.execute(f"DELETE FROM local_centaurus_diesel_fuel WHERE local_id IN ({placeholders})", fuel_ids)
                local_conn.commit()
                logger.info("Transferred and cleared %d diesel fuel records from local SQLite to cloud", len(fuel_rows))

            # 3. Sync buffered alert records
            if alert_rows:
                alert_ids = [row[0] for row in alert_rows]
                alert_payload = [row[1:] for row in alert_rows]
                sql_alert = "INSERT INTO centaurus_alerts (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
                cloud_cursor.executemany(sql_alert, alert_payload)
                cloud_conn.commit()
                placeholders = ",".join(["?"] * len(alert_ids))
                local_cursor.execute(f"DELETE FROM local_centaurus_alerts WHERE id IN ({placeholders})", alert_ids)
                local_conn.commit()
                logger.info("Transferred and cleared %d alert records from local SQLite to cloud", len(alert_rows))

            return True
        except mysql.connector.Error as error:
            logger.error("MySQL error during local-to-cloud data transfer: %s", error, exc_info=True)
            if cloud_conn is not None:
                try:
                    cloud_conn.rollback()
                except Exception:
                    pass
            return False
        except Exception as error:
            logger.error("Unexpected error during local-to-cloud data transfer: %s", error, exc_info=True)
            return False
        finally:
            if local_cursor is not None:
                try:
                    local_cursor.close()
                except Exception:
                    pass
            if local_conn is not None:
                try:
                    local_conn.close()
                except Exception:
                    pass
            if cloud_cursor is not None:
                try:
                    cloud_cursor.close()
                except Exception:
                    pass
            if cloud_conn is not None and cloud_conn.is_connected():
                try:
                    cloud_conn.close()
                except Exception:
                    pass


def insert_record(data):
    """Single record insert (local-first then cloud sync)."""
    logger.debug("insert_record called for %s", data.get("id", data.get("item_id", "unknown")))
    insert_pump_records_batch([data])


def insert_dieselpump_fuel_record(data):
    """Single diesel pump record (local-first then cloud sync)."""
    logger.debug("insert_dieselpump_fuel_record called")
    insert_pump_records_batch([], data)


def insert_blu_ticket_record(alert_id, blu_ticket_id):
    mydb = None
    mycursor = None
    try:
        params = dict(cloud_conn_params)
        params.setdefault("connection_timeout", 15)
        mydb = mysql.connector.connect(**params)
        mycursor = mydb.cursor()

        sql = "INSERT INTO centaurus_blu_app_ticket_record (alert_id, blu_id, resolved) VALUES (%s, %s, %s)"
        val = (alert_id, blu_ticket_id, 0)

        mycursor.execute(sql, val)
        mydb.commit()
        logger.info("%s Blu ticket record inserted. Alert ID = %s, Blu ID = %s", mycursor.rowcount, alert_id, blu_ticket_id)
        return True
    except Exception as e:
        logger.error("Error inserting into blu_app_ticket_record: %s", e, exc_info=True)
        return False
    finally:
        if mycursor is not None:
            try:
                mycursor.close()
            except Exception:
                pass
        if mydb is not None and mydb.is_connected():
            try:
                mydb.close()
            except Exception:
                pass


def get_previous_em_records():
    mydb = None
    mycursor = None
    try:
        params = dict(cloud_conn_params)
        params.setdefault("connection_timeout", 15)
        mydb = mysql.connector.connect(**params)
        mycursor = mydb.cursor()

        sql = "SELECT kwh FROM quantum_electric_meters WHERE meter_id='em5' and kwh>0 ORDER BY id desc LIMIT 1"
        mycursor.execute(sql)
        x = mycursor.fetchall()
        em5PrevKwh = x[0][0] if x else 0

        sql = "SELECT kwh FROM quantum_electric_meters WHERE meter_id='em6' and kwh>0 ORDER BY id desc LIMIT 1"
        mycursor.execute(sql)
        x = mycursor.fetchall()
        em6PrevKwh = x[0][0] if x else 0

        sql = "SELECT kwh FROM quantum_electric_meters WHERE meter_id='em8' and kwh>0 ORDER BY id desc LIMIT 1"
        mycursor.execute(sql)
        x = mycursor.fetchall()
        em8PrevKwh = x[0][0] if x else 0

        return [em5PrevKwh, em6PrevKwh, em8PrevKwh]
    except Exception as e:
        logger.error("Error while retrieving em5,em6,em8 data from database: %s", e, exc_info=True)
        return [0, 0, 0]
    finally:
        if mycursor is not None:
            try:
                mycursor.close()
            except Exception:
                pass
        if mydb is not None and mydb.is_connected():
            try:
                mydb.close()
            except Exception:
                pass


def _insert_alert_to_local(timestamp, level, msg):
    """Buffer an alert in local SQLite if cloud DB is unreachable."""
    init_local_db()
    with _local_db_lock:
        conn = None
        cursor = None
        try:
            conn = sqlite3.connect(LOCAL_SQLITE_DB_PATH, timeout=15, check_same_thread=False)
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO local_centaurus_alerts (dt, type, message, ack) VALUES (?, ?, ?, ?)",
                (timestamp, level, msg, 0),
            )
            conn.commit()
            alert_id = cursor.lastrowid
            logger.info("Alert buffered in local SQLite with local ID %s", alert_id)
            return alert_id
        except Exception as e:
            logger.error("Failed to buffer alert in local SQLite: %s", e, exc_info=True)
            return None
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


def insert_pump_trip_alert(msg, level):
    mydb = None
    mycursor = None
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        params = dict(cloud_conn_params)
        params.setdefault("connection_timeout", 15)
        mydb = mysql.connector.connect(**params)
        mycursor = mydb.cursor()

        sql = "INSERT INTO centaurus_alerts (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
        val = (timestamp, level, msg, 0)
        mycursor.execute(sql, val)
        mydb.commit()

        alert_id = mycursor.lastrowid
        logger.info("%s alert record inserted to cloud with ID %s.", mycursor.rowcount, alert_id)
        return alert_id
    except Exception as e:
        logger.error("Error while inserting alert to cloud DB (%s); buffering locally", e, exc_info=True)
        _insert_alert_to_local(timestamp, level, msg)
        return None
    finally:
        if mycursor is not None:
            try:
                mycursor.close()
            except Exception:
                pass
        if mydb is not None and mydb.is_connected():
            try:
                mydb.close()
            except Exception:
                pass
