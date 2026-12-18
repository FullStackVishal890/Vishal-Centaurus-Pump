import contextlib
import os
import sqlite3
import threading
import time
from collections import deque
from datetime import datetime, timedelta
import mysql.connector
import gvl
from app_logger import get_logger

logger = get_logger(__name__)
logger.info("database module loaded")

# Get the directory where database.py is located
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Local SQLite database file paths (dummy data is strictly isolated in its own DB file)
LOCAL_SQLITE_DB_PATH = os.path.join(PROJECT_DIR, "local_centaurus.db")
DUMMY_SQLITE_DB_PATH = os.path.join(PROJECT_DIR, "local_centaurus_dummy.db")

# Cloud DB connection parameters from gvl (env vars / config.json)
cloud_conn_params = dict(gvl.cloud_db_config)

local_conn_params = {
    "db_path": LOCAL_SQLITE_DB_PATH,
}

local_table = "local_centaurus_water_pumps"
cloud_table = "centaurus_water_pumps"

# Connection & synchronization primitives
_cloud_connection = None
_cloud_db_lock = threading.RLock()
_local_db_lock = threading.RLock()
_initialized_db_paths = set()

# Bounded in-memory fallback buffer if local SQLite is temporarily unavailable
_memory_buffer = deque(maxlen=getattr(gvl, "MEMORY_BUFFER_MAX_SIZE", 500))
_memory_buffer_lock = threading.Lock()

# Cloud DB 120-second retry/reconnect state
_retry_state_lock = threading.Lock()
_last_cloud_attempt_monotonic = None
_cloud_db_down = False

# Background cloud sync worker
_sync_thread = None
_sync_stop_event = threading.Event()
_sync_trigger_event = threading.Event()


def _now_tz():
    """Return timezone-aware local datetime."""
    return datetime.now().astimezone()


def _format_dt(dt_obj=None):
    """Format timezone-aware datetime as YYYY-MM-DD HH:MM:SS for MySQL/SQLite compatibility."""
    dt_obj = dt_obj or _now_tz()
    return dt_obj.strftime("%Y-%m-%d %H:%M:%S")


def _get_active_sqlite_path():
    """Return isolated dummy DB path when USE_DUMMY_DATA is True, else real local DB path."""
    if getattr(gvl, "USE_DUMMY_DATA", False):
        return DUMMY_SQLITE_DB_PATH
    return LOCAL_SQLITE_DB_PATH


def is_cloud_db_configured():
    """Return True if a cloud MySQL host is configured."""
    return bool(getattr(gvl, "cloud_db_config", {}).get("host"))


def _get_retry_interval():
    """Return configured DB retry interval in seconds (default 120)."""
    return max(1, int(getattr(gvl, "DB_RETRY_INTERVAL_SEC", 120)))


def _can_attempt_cloud_db():
    """Enforce minimum DB_RETRY_INTERVAL_SEC between failed cloud DB reconnect attempts."""
    with _retry_state_lock:
        if not _cloud_db_down or _last_cloud_attempt_monotonic is None:
            return True
        elapsed = time.monotonic() - _last_cloud_attempt_monotonic
        return elapsed >= _get_retry_interval()


def _record_cloud_failure(err_msg):
    """Record cloud DB failure and log next retry wall-clock time."""
    global _last_cloud_attempt_monotonic, _cloud_db_down
    interval = _get_retry_interval()
    with _retry_state_lock:
        _last_cloud_attempt_monotonic = time.monotonic()
        _cloud_db_down = True
    next_retry_dt = _now_tz() + timedelta(seconds=interval)
    logger.error(
        "Cloud DB connection/sync failed: %s. Next retry at %s (in %ds).",
        err_msg,
        next_retry_dt.strftime("%Y-%m-%d %H:%M:%S %Z"),
        interval,
    )


def _record_cloud_success():
    """Clear cloud DB down state and log recovery if it was previously down."""
    global _last_cloud_attempt_monotonic, _cloud_db_down
    with _retry_state_lock:
        was_down = _cloud_db_down
        _cloud_db_down = False
        _last_cloud_attempt_monotonic = time.monotonic()
    if was_down:
        logger.info("Cloud DB connection restored and sync succeeded.")


def _ensure_synced_column(conn, table_name):
    """Add synced column to existing SQLite table if upgrading from an older schema."""
    cursor = conn.execute(f"PRAGMA table_info({table_name})")
    columns = {row[1] for row in cursor.fetchall()}
    if "synced" not in columns:
        conn.execute(f"ALTER TABLE {table_name} ADD COLUMN synced INTEGER NOT NULL DEFAULT 0")
        logger.info("Migrated table %s to include 'synced' column", table_name)


@contextlib.contextmanager
def _open_local_conn(db_path=None):
    """Context manager yielding a thread-safe SQLite connection that always closes."""
    target_path = db_path or _get_active_sqlite_path()
    conn = sqlite3.connect(target_path, timeout=15, check_same_thread=False)
    try:
        yield conn
    finally:
        try:
            conn.close()
        except Exception:
            pass


def init_local_db(db_path=None):
    """Initialize local SQLite database and create required tables if they do not exist."""
    target_path = db_path or _get_active_sqlite_path()
    with _local_db_lock:
        if target_path in _initialized_db_paths and os.path.exists(target_path):
            return True
        try:
            with _open_local_conn(target_path) as conn:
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
                        auto INTEGER,
                        synced INTEGER NOT NULL DEFAULT 0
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
                        dttm TEXT,
                        synced INTEGER NOT NULL DEFAULT 0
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
                        ack INTEGER,
                        synced INTEGER NOT NULL DEFAULT 0
                    )
                    """
                )
                _ensure_synced_column(conn, "local_centaurus_water_pumps")
                _ensure_synced_column(conn, "local_centaurus_diesel_fuel")
                _ensure_synced_column(conn, "local_centaurus_alerts")
                conn.commit()
            _initialized_db_paths.add(target_path)
            logger.info("Local SQLite database initialized at %s", target_path)
            return True
        except Exception as e:
            logger.error("Failed to initialize local SQLite database (%s): %s", target_path, e, exc_info=True)
            return False


def get_cloud_connection():
    """Get or create cloud MySQL database connection, respecting 120s retry cooldown."""
    global _cloud_connection
    if getattr(gvl, "USE_DUMMY_DATA", False):
        logger.debug("Dummy mode active: real cloud DB connection is disabled.")
        return None

    with _cloud_db_lock:
        if _cloud_connection is not None:
            try:
                if _cloud_connection.is_connected():
                    return _cloud_connection
            except Exception:
                _cloud_connection = None

        if not _can_attempt_cloud_db():
            return None

        params = dict(gvl.cloud_db_config or cloud_conn_params)
        if not params.get("host"):
            logger.warning("Cloud DB host is not configured; skipping cloud connection.")
            return None

        try:
            params.setdefault("connection_timeout", 15)
            _cloud_connection = mysql.connector.connect(**params)
            _record_cloud_success()
            logger.info("Created new cloud database connection")
            return _cloud_connection
        except Exception as e:
            _cloud_connection = None
            _record_cloud_failure(str(e))
            return None


def get_local_connection():
    """Get a local SQLite database connection (caller should close it)."""
    try:
        target_path = _get_active_sqlite_path()
        init_local_db(target_path)
        return sqlite3.connect(target_path, timeout=15, check_same_thread=False)
    except Exception as e:
        logger.error("Failed to get local SQLite connection: %s", e, exc_info=True)
        return None


def close_connections():
    """Close cached cloud database connection."""
    global _cloud_connection
    with _cloud_db_lock:
        try:
            if _cloud_connection and _cloud_connection.is_connected():
                _cloud_connection.close()
                logger.info("Closed cloud database connection")
        except Exception as e:
            logger.warning("Error closing cloud connection: %s", e)
        finally:
            _cloud_connection = None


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


def _flush_memory_buffer_locked(cursor):
    """Flush any in-memory buffered records into SQLite inside an active transaction."""
    with _memory_buffer_lock:
        if not _memory_buffer:
            return 0
        flushed = 0
        sql_pump = """
            INSERT INTO local_centaurus_water_pumps
            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto, synced)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)
        """
        while _memory_buffer:
            entry = _memory_buffer.popleft()
            kind = entry[0]
            if kind == "pump":
                cursor.execute(sql_pump, entry[1])
                flushed += 1
            elif kind == "fuel":
                cursor.execute(
                    "INSERT INTO local_centaurus_diesel_fuel (pump_id, fuelLevel, dt, tm, dttm, synced) VALUES (?, ?, ?, ?, ?, 0)",
                    entry[1],
                )
                flushed += 1
            elif kind == "alert":
                cursor.execute(
                    "INSERT INTO local_centaurus_alerts (dt, type, message, ack, synced) VALUES (?, ?, ?, 0, 0)",
                    entry[1],
                )
                flushed += 1
        if flushed:
            logger.info("Flushed %d buffered records from memory into local SQLite", flushed)
        return flushed


def get_local_db_stats():
    """Return counts of total, pending (synced=0), and synced (synced=1) rows in local SQLite."""
    target_path = _get_active_sqlite_path()
    init_local_db(target_path)
    stats = {
        "db_path": target_path,
        "pumps_total": 0,
        "pumps_pending": 0,
        "pumps_synced": 0,
        "fuel_total": 0,
        "fuel_pending": 0,
        "fuel_synced": 0,
        "alerts_total": 0,
        "alerts_pending": 0,
        "alerts_synced": 0,
    }
    with _local_db_lock:
        try:
            with _open_local_conn(target_path) as conn:
                with contextlib.closing(conn.cursor()) as cur:
                    for key_prefix, tbl in [
                        ("pumps", "local_centaurus_water_pumps"),
                        ("fuel", "local_centaurus_diesel_fuel"),
                        ("alerts", "local_centaurus_alerts"),
                    ]:
                        cur.execute(
                            f"SELECT COUNT(*), COALESCE(SUM(CASE WHEN synced = 0 THEN 1 ELSE 0 END), 0), "
                            f"COALESCE(SUM(CASE WHEN synced = 1 THEN 1 ELSE 0 END), 0) FROM {tbl}"
                        )
                        total, pending, synced = cur.fetchone()
                        stats[f"{key_prefix}_total"] = total or 0
                        stats[f"{key_prefix}_pending"] = pending or 0
                        stats[f"{key_prefix}_synced"] = synced or 0
        except Exception as e:
            logger.error("Failed to read local DB stats: %s", e, exc_info=True)
    return stats


def insert_pump_batch_to_local(pump_list, diesel_pump_data=None):
    """Insert batch of pump records and diesel fuel record to local SQLite database."""
    timestamp = _format_dt()
    pump_values = []
    failed_pumps = []

    for pump in pump_list:
        try:
            pump_values.append(_extract_pump_tuple(pump, timestamp))
        except Exception as e:
            pump_id = pump.get("item_id", pump.get("id", "unknown"))
            logger.warning("Failed to prepare pump %s for local DB: %s", pump_id, e)
            failed_pumps.append(pump_id)

    fuel_tuple = None
    if diesel_pump_data:
        try:
            params = diesel_pump_data.get("parameters", {})
            if "diesellevel" in params:
                fuel_level_rounded = round(float(params["diesellevel"]), 2)
                dt_part, tm_part = timestamp.split(" ")
                fuel_tuple = (
                    diesel_pump_data.get("item_id"),
                    fuel_level_rounded,
                    dt_part,
                    tm_part,
                    timestamp,
                )
            else:
                logger.warning("Diesel pump data missing 'diesellevel' field: %s", diesel_pump_data)
        except Exception as diesel_err:
            logger.error("Error preparing diesel pump record: %s", diesel_err, exc_info=True)

    target_path = _get_active_sqlite_path()
    init_local_db(target_path)

    with _local_db_lock:
        try:
            with _open_local_conn(target_path) as connection:
                with contextlib.closing(connection.cursor()) as cursor:
                    _flush_memory_buffer_locked(cursor)

                    if pump_values:
                        sql_pump = """
                            INSERT INTO local_centaurus_water_pumps
                            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto, synced)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)
                        """
                        cursor.executemany(sql_pump, pump_values)
                        for rec in pump_values:
                            logger.info(
                                "Saved local record: pump_id=%s, pump_name=%s, run=%s, trip=%s, dp=%s, actual=%s, auto=%s, dt=%s, synced=0",
                                rec[0], rec[1], rec[2], rec[3], rec[5], rec[6], rec[7], rec[4],
                            )

                    if fuel_tuple is not None:
                        sql_fuel = """
                            INSERT INTO local_centaurus_diesel_fuel (pump_id, fuelLevel, dt, tm, dttm, synced)
                            VALUES (?, ?, ?, ?, ?, 0)
                        """
                        cursor.execute(sql_fuel, fuel_tuple)
                        logger.info(
                            "Saved local diesel fuel record: pump_id=%s, fuelLevel=%s, dt=%s, synced=0",
                            fuel_tuple[0], fuel_tuple[1], fuel_tuple[4],
                        )

                    connection.commit()

            if failed_pumps:
                logger.warning("Skipped %d pumps due to preparation errors: %s", len(failed_pumps), failed_pumps)

            stats = get_local_db_stats()
            logger.info(
                "Local DB counts (%s): pumps[stored=%d, pending=%d, synced=%d], fuel[stored=%d, pending=%d, synced=%d]",
                os.path.basename(target_path),
                stats["pumps_total"], stats["pumps_pending"], stats["pumps_synced"],
                stats["fuel_total"], stats["fuel_pending"], stats["fuel_synced"],
            )
            return True
        except Exception as e:
            logger.error("Error in local SQLite batch insert (%s); buffering in memory: %s", e, exc_info=True)
            with _memory_buffer_lock:
                for rec in pump_values:
                    _memory_buffer.append(("pump", rec))
                if fuel_tuple is not None:
                    _memory_buffer.append(("fuel", fuel_tuple))
            return False


def insert_pump_batch_to_cloud(pump_list, diesel_pump_data=None):
    """Insert batch of pump records directly to cloud MySQL database (never in dummy mode)."""
    if getattr(gvl, "USE_DUMMY_DATA", False):
        logger.warning("Blocked direct cloud insert because USE_DUMMY_DATA=True")
        return False

    connection = None
    cursor = None

    with _cloud_db_lock:
        try:
            connection = get_cloud_connection()
            if not connection:
                logger.error("Failed to connect to cloud database")
                return False

            cursor = connection.cursor()
            timestamp = _format_dt()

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
                    try:
                        connection.rollback()
                    except Exception:
                        pass
                    success_count = 0
                    for idx, val in enumerate(pump_values):
                        try:
                            cursor.execute(sql_pump, val)
                            connection.commit()
                            success_count += 1
                        except Exception as insert_error:
                            logger.error("Failed to insert record %d: %s", idx + 1, insert_error)
                            try:
                                connection.rollback()
                            except Exception:
                                pass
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
                        dt_part, tm_part = timestamp.split(" ")
                        val_fuel = (
                            diesel_pump_data.get("item_id"),
                            fuel_level_rounded,
                            dt_part,
                            tm_part,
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
            _record_cloud_failure(str(e))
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


def insert_pump_records_batch(pump_list, diesel_pump_data=None, trigger_sync=True):
    """
    Local-first persistence:
    1. Save pump & diesel fuel records to local SQLite DB with synced=0.
    2. Signal background cloud sync worker (non-blocking).
    """
    logger.info("Saving %d pump records locally before cloud sync", len(pump_list))
    local_saved = insert_pump_batch_to_local(pump_list, diesel_pump_data)
    if local_saved and trigger_sync:
        _sync_trigger_event.set()
    return local_saved


def cleanup_old_synced_records(retention_days=None):
    """Delete local SQLite rows already marked synced=1 older than retention_days."""
    days = retention_days if retention_days is not None else getattr(gvl, "LOCAL_DB_RETENTION_DAYS", 7)
    if days <= 0:
        return 0
    cutoff_dt = (_now_tz() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    target_path = _get_active_sqlite_path()
    deleted_total = 0

    with _local_db_lock:
        try:
            with _open_local_conn(target_path) as conn:
                with contextlib.closing(conn.cursor()) as cur:
                    cur.execute(
                        "DELETE FROM local_centaurus_water_pumps WHERE synced = 1 AND dt < ?",
                        (cutoff_dt,),
                    )
                    deleted_total += cur.rowcount or 0
                    cur.execute(
                        "DELETE FROM local_centaurus_diesel_fuel WHERE synced = 1 AND dttm < ?",
                        (cutoff_dt,),
                    )
                    deleted_total += cur.rowcount or 0
                    cur.execute(
                        "DELETE FROM local_centaurus_alerts WHERE synced = 1 AND dt < ?",
                        (cutoff_dt,),
                    )
                    deleted_total += cur.rowcount or 0
                conn.commit()
            if deleted_total > 0:
                logger.info("Cleaned up %d synced local rows older than %d days (cutoff=%s)", deleted_total, days, cutoff_dt)
        except Exception as e:
            logger.error("Error cleaning up old synced local records: %s", e, exc_info=True)
    return deleted_total


def transfer_and_delete_data(local_conn_params=None, cloud_conn_params_arg=None, local_table_arg=None, cloud_table_arg=None):
    """
    Transfer pending (synced=0) records from local SQLite DB to Cloud MySQL DB,
    and mark them synced=1 ONLY AFTER the cloud confirms the write.
    Respects DB_RETRY_INTERVAL_SEC (120s) cooldown on connection failure.
    In USE_DUMMY_DATA mode, simulates sync confirmation locally without touching real cloud DB.
    """
    target_cloud_params = cloud_conn_params_arg or dict(gvl.cloud_db_config or cloud_conn_params)
    target_local_table = local_table_arg or local_table
    target_cloud_table = cloud_table_arg or cloud_table
    target_path = (local_conn_params or {}).get("db_path") if (local_conn_params and not getattr(gvl, "USE_DUMMY_DATA", False)) else _get_active_sqlite_path()

    init_local_db(target_path)

    if not getattr(gvl, "USE_DUMMY_DATA", False) and not _can_attempt_cloud_db():
        logger.debug("Cloud DB in retry cooldown (%ds); skipping sync attempt", _get_retry_interval())
        return False

    cloud_conn = None
    cloud_cursor = None

    with _local_db_lock:
        try:
            with _open_local_conn(target_path) as local_conn:
                with contextlib.closing(local_conn.cursor()) as local_cursor:
                    local_cursor.execute(
                        f"SELECT id, pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto "
                        f"FROM {target_local_table} WHERE synced = 0"
                    )
                    pump_rows = local_cursor.fetchall()

                    local_cursor.execute(
                        "SELECT local_id, pump_id, fuelLevel, dt, tm, dttm FROM local_centaurus_diesel_fuel WHERE synced = 0"
                    )
                    fuel_rows = local_cursor.fetchall()

                    local_cursor.execute(
                        "SELECT id, dt, type, message, ack FROM local_centaurus_alerts WHERE synced = 0"
                    )
                    alert_rows = local_cursor.fetchall()

                    total_pending = len(pump_rows) + len(fuel_rows) + len(alert_rows)
                    if total_pending == 0:
                        logger.debug("No pending (synced=0) local records to transfer.")
                        return True

                    logger.info(
                        "Syncing pending local records (synced=0): pumps=%d, diesel_fuel=%d, alerts=%d",
                        len(pump_rows), len(fuel_rows), len(alert_rows),
                    )

                    is_dummy = getattr(gvl, "USE_DUMMY_DATA", False)
                    if not is_dummy:
                        if not target_cloud_params.get("host"):
                            logger.warning("Cloud DB host is not configured; skipping cloud sync (records remain buffered locally).")
                            return False
                        params = dict(target_cloud_params)
                        params.setdefault("connection_timeout", 15)
                        cloud_conn = mysql.connector.connect(**params)
                        cloud_cursor = cloud_conn.cursor()

                    # 1. Sync water pump records
                    if pump_rows:
                        pump_ids = [row[0] for row in pump_rows]
                        pump_payload = [row[1:] for row in pump_rows]
                        if not is_dummy:
                            sql_pump = (
                                f"INSERT INTO {target_cloud_table} "
                                "(pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto) "
                                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
                            )
                            cloud_cursor.executemany(sql_pump, pump_payload)
                            cloud_conn.commit()
                        placeholders = ",".join(["?"] * len(pump_ids))
                        local_cursor.execute(
                            f"UPDATE {target_local_table} SET synced = 1 WHERE id IN ({placeholders})",
                            pump_ids,
                        )
                        local_conn.commit()
                        logger.info(
                            "%s %d pump records as synced=1",
                            "[DUMMY SYNC] Marked" if is_dummy else "Synced to cloud and marked",
                            len(pump_rows),
                        )

                    # 2. Sync diesel fuel records
                    if fuel_rows:
                        fuel_ids = [row[0] for row in fuel_rows]
                        fuel_payload = [row[1:] for row in fuel_rows]
                        if not is_dummy:
                            sql_fuel = (
                                "INSERT INTO centaurusDieselpumpFuel (id, fuelLevel, dt, tm, dttm) "
                                "VALUES (%s, %s, %s, %s, %s)"
                            )
                            cloud_cursor.executemany(sql_fuel, fuel_payload)
                            cloud_conn.commit()
                        placeholders = ",".join(["?"] * len(fuel_ids))
                        local_cursor.execute(
                            f"UPDATE local_centaurus_diesel_fuel SET synced = 1 WHERE local_id IN ({placeholders})",
                            fuel_ids,
                        )
                        local_conn.commit()
                        logger.info(
                            "%s %d diesel fuel records as synced=1",
                            "[DUMMY SYNC] Marked" if is_dummy else "Synced to cloud and marked",
                            len(fuel_rows),
                        )

                    # 3. Sync buffered alert records
                    if alert_rows:
                        alert_ids = [row[0] for row in alert_rows]
                        alert_payload = [row[1:] for row in alert_rows]
                        if not is_dummy:
                            sql_alert = "INSERT INTO centaurus_alerts (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
                            cloud_cursor.executemany(sql_alert, alert_payload)
                            cloud_conn.commit()
                        placeholders = ",".join(["?"] * len(alert_ids))
                        local_cursor.execute(
                            f"UPDATE local_centaurus_alerts SET synced = 1 WHERE id IN ({placeholders})",
                            alert_ids,
                        )
                        local_conn.commit()
                        logger.info(
                            "%s %d alert records as synced=1",
                            "[DUMMY SYNC] Marked" if is_dummy else "Synced to cloud and marked",
                            len(alert_rows),
                        )

                    if not is_dummy:
                        _record_cloud_success()

            stats = get_local_db_stats()
            logger.info(
                "Post-sync local DB counts: pumps[stored=%d, pending=%d, synced=%d], fuel[stored=%d, pending=%d, synced=%d], alerts[stored=%d, pending=%d, synced=%d]",
                stats["pumps_total"], stats["pumps_pending"], stats["pumps_synced"],
                stats["fuel_total"], stats["fuel_pending"], stats["fuel_synced"],
                stats["alerts_total"], stats["alerts_pending"], stats["alerts_synced"],
            )
            cleanup_old_synced_records()
            return True
        except mysql.connector.Error as error:
            _record_cloud_failure(str(error))
            if cloud_conn is not None:
                try:
                    cloud_conn.rollback()
                except Exception:
                    pass
            return False
        except Exception as error:
            _record_cloud_failure(str(error))
            return False
        finally:
            if cloud_cursor is not None:
                try:
                    cloud_cursor.close()
                except Exception:
                    pass
            if cloud_conn is not None:
                try:
                    if cloud_conn.is_connected():
                        cloud_conn.close()
                except Exception:
                    pass


def _cloud_sync_worker_loop():
    """Background worker that retries cloud sync on DB_RETRY_INTERVAL_SEC without blocking PLC/MQTT."""
    logger.info("Cloud sync background worker started (retry_interval=%ds)", _get_retry_interval())
    _warned_unconfigured = False
    while not _sync_stop_event.is_set():
        try:
            triggered = _sync_trigger_event.is_set()
            if triggered:
                _sync_trigger_event.clear()

            is_dummy = getattr(gvl, "USE_DUMMY_DATA", False)
            if not is_dummy and not is_cloud_db_configured():
                if not _warned_unconfigured:
                    logger.warning("Cloud DB host is not configured; cloud sync paused (records buffered locally in SQLite).")
                    _warned_unconfigured = True
            else:
                _warned_unconfigured = False
                stats = get_local_db_stats()
                has_pending = (stats["pumps_pending"] + stats["fuel_pending"] + stats["alerts_pending"]) > 0
                if has_pending and (_can_attempt_cloud_db() or is_dummy):
                    transfer_and_delete_data()
        except Exception as e:
            logger.error("Unexpected error in cloud sync worker: %s", e, exc_info=True)

        _sync_stop_event.wait(timeout=5)
    logger.info("Cloud sync background worker stopped")


def start_cloud_sync_worker():
    """Start (or restart) the background cloud sync worker thread."""
    global _sync_thread
    if _sync_thread is not None and _sync_thread.is_alive():
        return _sync_thread
    _sync_stop_event.clear()
    _sync_thread = threading.Thread(target=_cloud_sync_worker_loop, name="CloudSyncThread", daemon=True)
    _sync_thread.start()
    return _sync_thread


def stop_cloud_sync_worker(timeout=5):
    """Signal the background cloud sync worker to stop and wait briefly."""
    _sync_stop_event.set()
    _sync_trigger_event.set()
    if _sync_thread is not None and _sync_thread.is_alive():
        _sync_thread.join(timeout=timeout)


def is_cloud_sync_worker_alive():
    """Return True if the background cloud sync worker thread is running."""
    return _sync_thread is not None and _sync_thread.is_alive()


def insert_record(data):
    """Single record insert (local-first then background cloud sync)."""
    logger.debug("insert_record called for %s", data.get("id", data.get("item_id", "unknown")))
    return insert_pump_records_batch([data])


def insert_dieselpump_fuel_record(data):
    """Single diesel pump record (local-first then background cloud sync)."""
    logger.debug("insert_dieselpump_fuel_record called")
    return insert_pump_records_batch([], data)


def insert_blu_ticket_record(alert_id, blu_ticket_id):
    if getattr(gvl, "USE_DUMMY_DATA", False):
        logger.info("[DUMMY] Skipping Blu ticket DB insert (alert_id=%s, blu_id=%s)", alert_id, blu_ticket_id)
        return True
    params = dict(gvl.cloud_db_config or cloud_conn_params)
    if not params.get("host"):
        logger.warning("Cloud DB host is not configured; skipping Blu ticket DB insert.")
        return False
    mydb = None
    mycursor = None
    try:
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
        if mydb is not None:
            try:
                if mydb.is_connected():
                    mydb.close()
            except Exception:
                pass


def get_previous_em_records():
    if getattr(gvl, "USE_DUMMY_DATA", False):
        return [0, 0, 0]
    params = dict(gvl.cloud_db_config or cloud_conn_params)
    if not params.get("host"):
        logger.warning("Cloud DB host is not configured; returning default EM records [0, 0, 0].")
        return [0, 0, 0]
    mydb = None
    mycursor = None
    try:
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
    except mysql.connector.Error as e:
        logger.warning("Cloud DB unavailable while retrieving EM records (returning [0, 0, 0]): %s", e)
        return [0, 0, 0]
    except Exception as e:
        logger.error("Error while retrieving em5,em6,em8 data from database: %s", e, exc_info=True)
        return [0, 0, 0]
    finally:
        if mycursor is not None:
            try:
                mycursor.close()
            except Exception:
                pass
        if mydb is not None:
            try:
                if mydb.is_connected():
                    mydb.close()
            except Exception:
                pass


def _insert_alert_to_local(timestamp, level, msg):
    """Buffer an alert in local SQLite with synced=0."""
    target_path = _get_active_sqlite_path()
    init_local_db(target_path)
    with _local_db_lock:
        try:
            with _open_local_conn(target_path) as conn:
                with contextlib.closing(conn.cursor()) as cursor:
                    cursor.execute(
                        "INSERT INTO local_centaurus_alerts (dt, type, message, ack, synced) VALUES (?, ?, ?, ?, 0)",
                        (timestamp, level, msg, 0),
                    )
                    alert_id = cursor.lastrowid
                conn.commit()
            logger.info("Alert saved to local SQLite (id=%s, synced=0): %s", alert_id, msg)
            _sync_trigger_event.set()
            return alert_id
        except Exception as e:
            logger.error("Failed to save alert in local SQLite; buffering in memory: %s", e, exc_info=True)
            with _memory_buffer_lock:
                _memory_buffer.append(("alert", (timestamp, level, msg)))
            return None


def insert_pump_trip_alert(msg, level):
    """Save pump alert locally first (non-blocking), then let background worker sync to cloud."""
    timestamp = _format_dt()
    return _insert_alert_to_local(timestamp, level, msg)
