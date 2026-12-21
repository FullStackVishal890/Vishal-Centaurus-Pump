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
cloud_table = getattr(gvl, "cloud_db_tables", {}).get("pumps", "centaurus_water_pumps")
SYNC_BATCH_SIZE = 200

# Connection & synchronization primitives
_cloud_connection = None
_cloud_db_lock = threading.RLock()
_local_db_lock = threading.RLock()
_initialized_db_paths = set()
_verified_cloud_tables = set()

# Bounded in-memory fallback buffer if local SQLite is temporarily unavailable
_memory_buffer = deque(maxlen=getattr(gvl, "MEMORY_BUFFER_MAX_SIZE", 500))
_memory_buffer_lock = threading.Lock()

# Cloud DB 120-second retry/reconnect state
_retry_state_lock = threading.Lock()
_last_cloud_attempt_monotonic = None
_cloud_db_down = False
_cloud_db_connected = False
_local_db_ok = True
_cloud_retry_attempts = 0
_cloud_down_since_monotonic = None
_last_sync_success_dt = None
_last_sync_success_monotonic = None
_last_saved_to_sqlite_dt = None
_last_saved_to_sqlite_monotonic = None
_last_sync_error = None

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


def _mask_host(host):
    """Mask host string for safe logging (keep prefix and TLD/suffix)."""
    h = str(host or "").strip()
    if not h:
        return "<not_configured>"
    if len(h) <= 8:
        return h[:2] + "***"
    parts = h.split(".")
    if len(parts) >= 3:
        return f"{parts[0][:6]}***.***.{parts[-2]}.{parts[-1]}"
    return h[:4] + "***" + h[-4:]


def validate_dummy_target_table(table_name=None, alerts_table_name=None):
    """Return (allowed, reason). Dummy mode must target `test_` tables unless explicitly allowed."""
    if not getattr(gvl, "USE_DUMMY_DATA", False):
        return True, ""
    tables_cfg = getattr(gvl, "cloud_db_tables", {}) or {}
    tbl = table_name or tables_cfg.get("pumps", cloud_table)
    alerts_tbl = alerts_table_name or tables_cfg.get("alerts", "centaurus_alerts")
    allow_prod = getattr(gvl, "ALLOW_DUMMY_ON_PROD_TABLE", False)
    if not allow_prod:
        if not str(tbl).startswith("test_"):
            return False, (
                f"Refusing to run USE_DUMMY_DATA=True against non-test target table '{tbl}'. "
                "Set a 'test_' prefixed table in config.json ('database.table') or set "
                "'database.allow_dummy_on_prod_table': true / CENTAURUS_ALLOW_DUMMY_ON_PROD_TABLE=true."
            )
        if not str(alerts_tbl).startswith("test_"):
            return False, (
                f"Refusing to run USE_DUMMY_DATA=True against non-test alerts table '{alerts_tbl}'. "
                "Set a 'test_' prefixed table in config.json ('database.alerts_table') or set "
                "'database.allow_dummy_on_prod_table': true / CENTAURUS_ALLOW_DUMMY_ON_PROD_TABLE=true."
            )
    return True, ""


def get_masked_cloud_db_info():
    """Return masked cloud DB host, port, database name, and exact target pumps table."""
    cfg = dict(getattr(gvl, "cloud_db_config", None) or cloud_conn_params or {})
    tables = getattr(gvl, "cloud_db_tables", {}) or {}
    return {
        "host": _mask_host(cfg.get("host", "")),
        "port": cfg.get("port", 3306),
        "database": cfg.get("database", "") or "<not_configured>",
        "table": tables.get("pumps", cloud_table),
        "fuel_table": tables.get("fuel", "centaurusDieselpumpFuel"),
        "alerts_table": tables.get("alerts", "centaurus_alerts"),
    }


def _record_cloud_failure(err_msg):
    """Record cloud DB failure and log next retry wall-clock time."""
    global _last_cloud_attempt_monotonic, _cloud_db_down, _cloud_db_connected, _cloud_retry_attempts, _cloud_down_since_monotonic, _last_sync_error
    interval = _get_retry_interval()
    now_mono = time.monotonic()
    with _retry_state_lock:
        _last_cloud_attempt_monotonic = now_mono
        if not _cloud_db_down:
            _cloud_down_since_monotonic = now_mono
        _cloud_db_down = True
        _cloud_db_connected = False
        _cloud_retry_attempts += 1
        attempt_no = _cloud_retry_attempts
        _last_sync_error = str(err_msg)
    next_retry_dt = _now_tz() + timedelta(seconds=interval)
    logger.error(
        "Cloud DB connection/sync failed (attempt #%d): %s. Next retry at %s (in %ds).",
        attempt_no,
        err_msg,
        next_retry_dt.strftime("%Y-%m-%d %H:%M:%S %Z"),
        interval,
        extra={"status_color": "red"},
    )


def _record_cloud_connected_only():
    """Mark cloud DB reachable at startup without updating last_sync (which tracks real row syncs)."""
    global _cloud_db_down, _cloud_db_connected, _cloud_retry_attempts, _cloud_down_since_monotonic, _last_sync_error
    with _retry_state_lock:
        _cloud_db_down = False
        _cloud_db_connected = True
        _cloud_retry_attempts = 0
        _cloud_down_since_monotonic = None
        _last_sync_error = None


def _record_cloud_success():
    """Clear cloud DB down state and log recovery if it was previously down."""
    global _last_cloud_attempt_monotonic, _cloud_db_down, _cloud_db_connected, _cloud_retry_attempts, _cloud_down_since_monotonic, _last_sync_success_dt, _last_sync_success_monotonic, _last_sync_error
    with _retry_state_lock:
        was_down = _cloud_db_down
        prev_attempts = _cloud_retry_attempts
        _cloud_db_down = False
        _cloud_db_connected = True
        _cloud_retry_attempts = 0
        _cloud_down_since_monotonic = None
        _last_cloud_attempt_monotonic = time.monotonic()
        _last_sync_success_dt = _now_tz()
        _last_sync_success_monotonic = time.monotonic()
        _last_sync_error = None
    if was_down:
        logger.info("Cloud DB connection restored and sync succeeded after %d failed attempt(s).", prev_attempts)


def get_db_status_summary():
    """Return a dict summarizing local/cloud DB state, retry attempts, and last sync/save times."""
    with _retry_state_lock:
        down_seconds = 0.0
        if _cloud_db_down and _cloud_down_since_monotonic is not None:
            down_seconds = max(0.0, time.monotonic() - _cloud_down_since_monotonic)
        return {
            "local_ok": _local_db_ok,
            "configured": is_cloud_db_configured(),
            "connected": _cloud_db_connected,
            "down": _cloud_db_down,
            "retry_attempts": _cloud_retry_attempts,
            "down_seconds": down_seconds,
            "last_sync_str": _last_sync_success_dt.strftime("%Y-%m-%d %H:%M:%S") if _last_sync_success_dt else "never",
            "last_sync_monotonic": _last_sync_success_monotonic,
            "last_saved_str": _last_saved_to_sqlite_dt.strftime("%Y-%m-%d %H:%M:%S") if _last_saved_to_sqlite_dt else "never",
            "last_saved_monotonic": _last_saved_to_sqlite_monotonic,
            "last_error": _last_sync_error,
        }


def _ensure_column(conn, table_name, column_name, column_def):
    """Add a column to an existing SQLite table if missing."""
    cursor = conn.execute(f"PRAGMA table_info({table_name})")
    columns = {row[1] for row in cursor.fetchall()}
    if column_name not in columns:
        conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_def}")
        logger.info("Migrated table %s to include '%s' column", table_name, column_name)


def _ensure_synced_column(conn, table_name):
    """Add synced column to existing SQLite table if upgrading from an older schema."""
    _ensure_column(conn, table_name, "synced", "INTEGER NOT NULL DEFAULT 0")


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


def _backfill_controller_net_id(conn):
    """Backfill NULL/empty controller_net_id in local SQLite from gvl.parameter_list mapping."""
    pump_to_ctrl = {}
    try:
        for dev in getattr(gvl, "parameter_list", []) or []:
            for ctrl in dev.get("controllers", []) or []:
                net_id = str(ctrl.get("controller_net_id") or "").strip()
                if not net_id:
                    continue
                for item in ctrl.get("items", []) or []:
                    item_id = str(item.get("id") or "").strip()[:45]
                    if item_id:
                        pump_to_ctrl[item_id] = net_id
    except Exception:
        return

    if not pump_to_ctrl:
        return

    cur = conn.execute(
        "SELECT DISTINCT pump_id FROM local_centaurus_water_pumps WHERE controller_net_id IS NULL OR controller_net_id = ''"
    )
    missing_ids = [r[0] for r in cur.fetchall() if r[0] in pump_to_ctrl]
    for pid in missing_ids:
        conn.execute(
            "UPDATE local_centaurus_water_pumps SET controller_net_id = ? "
            "WHERE pump_id = ? AND (controller_net_id IS NULL OR controller_net_id = '')",
            (pump_to_ctrl[pid], pid),
        )
    if missing_ids:
        logger.info("Backfilled controller_net_id for %d pump_id(s) in local SQLite", len(missing_ids))


def init_local_db(db_path=None):
    """Initialize local SQLite database and create required tables if they do not exist."""
    global _local_db_ok
    target_path = db_path or _get_active_sqlite_path()
    with _local_db_lock:
        if target_path in _initialized_db_paths and os.path.exists(target_path):
            _local_db_ok = True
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
                        controller_net_id TEXT DEFAULT '',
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
                _ensure_column(conn, "local_centaurus_water_pumps", "controller_net_id", "TEXT DEFAULT ''")
                _ensure_synced_column(conn, "local_centaurus_diesel_fuel")
                _ensure_synced_column(conn, "local_centaurus_alerts")
                conn.execute("UPDATE local_centaurus_water_pumps SET synced = 0 WHERE synced IS NULL")
                conn.execute("UPDATE local_centaurus_diesel_fuel SET synced = 0 WHERE synced IS NULL")
                conn.execute("UPDATE local_centaurus_alerts SET synced = 0 WHERE synced IS NULL")
                _backfill_controller_net_id(conn)
                conn.commit()
            _initialized_db_paths.add(target_path)
            _local_db_ok = True
            logger.info("Local SQLite database initialized at %s", target_path)
            return True
        except Exception as e:
            _local_db_ok = False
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
            params.setdefault("charset", "utf8mb4")
            _cloud_connection = mysql.connector.connect(**params)
            _record_cloud_success()
            logger.info(
                "Cloud MySQL: connected (%s:%s/%s -> %s)",
                _mask_host(params.get("host")),
                params.get("port", 3306),
                params.get("database", ""),
                getattr(gvl, "cloud_db_tables", {}).get("pumps", cloud_table),
            )
            return _cloud_connection
        except Exception as e:
            _cloud_connection = None
            _record_cloud_failure(str(e))
            return None


def test_cloud_connection_at_startup():
    """Verify cloud MySQL connectivity and table schema at startup (non-fatal)."""
    if not is_cloud_db_configured():
        return False
    is_dummy = getattr(gvl, "USE_DUMMY_DATA", False)
    dummy_sync_cloud = os.environ.get("CENTAURUS_DUMMY_SYNC_CLOUD", "false").strip().lower() in ("1", "true", "yes")
    if is_dummy and not dummy_sync_cloud:
        return False

    params = dict(gvl.cloud_db_config or cloud_conn_params)
    params.setdefault("connection_timeout", 10)
    params.setdefault("charset", "utf8mb4")
    tables_cfg = getattr(gvl, "cloud_db_tables", {})
    pumps_tbl = tables_cfg.get("pumps", cloud_table)
    fuel_tbl = tables_cfg.get("fuel", "centaurusDieselpumpFuel")
    alerts_tbl = tables_cfg.get("alerts", "centaurus_alerts")

    conn = None
    try:
        conn = mysql.connector.connect(**params)
        ensure_cloud_tables(conn, pumps_tbl, fuel_tbl, alerts_tbl)
        _record_cloud_connected_only()
        logger.info(
            "Cloud MySQL: connected (%s:%s/%s -> %s)",
            _mask_host(params.get("host")),
            params.get("port", 3306),
            params.get("database", ""),
            pumps_tbl,
        )
        return True
    except Exception as e:
        _record_cloud_failure(str(e))
        return False
    finally:
        if conn is not None:
            try:
                if conn.is_connected():
                    conn.close()
            except Exception:
                pass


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
    """Normalize a pump dict into a 9-element local DB tuple (first 8 match cloud columns)."""
    ctrl_id = str(pump.get("controller_net_id") or "")
    if "run_status" in pump:
        return (
            str(pump.get("id") or "")[:45],
            str(pump.get("name") or "")[:45],
            int(bool(pump.get("run_status", False))),
            int(bool(pump.get("trip_status", False))),
            timestamp,
            int(bool(pump.get("DP_status", False))),
            int(bool(pump.get("actual_status", False))),
            int(bool(pump.get("auto", False))),
            ctrl_id,
        )

    params = pump.get("parameters", {})
    item_id = str(pump.get("item_id") or "")[:45]
    item_name = str(pump.get("item_name") or "")[:45]

    if "FilterFeedPump" in item_id:
        return (
            item_id,
            item_name,
            int(bool(params.get("RunStatus", False))),
            0,
            timestamp,
            0,
            0,
            0,
            ctrl_id,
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
        ctrl_id,
    )


def _flush_memory_buffer_locked(cursor):
    """Flush any in-memory buffered records into SQLite inside an active transaction."""
    with _memory_buffer_lock:
        if not _memory_buffer:
            return 0
        flushed = 0
        sql_pump = """
            INSERT INTO local_centaurus_water_pumps
            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto, controller_net_id, synced)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
        """
        while _memory_buffer:
            entry = _memory_buffer.popleft()
            kind = entry[0]
            if kind == "pump":
                row = entry[1] if len(entry[1]) == 9 else (*entry[1], "")
                cursor.execute(sql_pump, row)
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


def insert_pump_batch_to_local(pump_list, diesel_pump_data=None, controller_name=None):
    """Save pump and diesel fuel records into local SQLite first (with synced=0)."""
    global _local_db_ok, _last_saved_to_sqlite_dt, _last_saved_to_sqlite_monotonic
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
                            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto, controller_net_id, synced)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                        """
                        cursor.executemany(sql_pump, pump_values)
                        for rec in pump_values:
                            logger.info(
                                "Saved local record: ctrl=%s, pump_id=%s, pump_name=%s, run=%s, trip=%s, dp=%s, actual=%s, auto=%s, dt=%s, synced=0",
                                rec[8], rec[0], rec[1], rec[2], rec[3], rec[5], rec[6], rec[7], rec[4],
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
            _local_db_ok = True

            if failed_pumps:
                logger.warning("Skipped %d pumps due to preparation errors: %s", len(failed_pumps), failed_pumps)

            fuel_saved = 1 if fuel_tuple is not None else 0
            total_saved = len(pump_values) + fuel_saved
            if total_saved > 0:
                with _retry_state_lock:
                    _last_saved_to_sqlite_dt = _now_tz()
                    _last_saved_to_sqlite_monotonic = time.monotonic()
            logger.info(
                "SQLite: saved %d rows (pumps=%d, fuel=%d, alerts=0) for %s",
                total_saved,
                len(pump_values),
                fuel_saved,
                controller_name or "all",
            )
            stats = get_local_db_stats()
            logger.info(
                "Local DB counts (%s): pumps[stored=%d, pending=%d, synced=%d], fuel[stored=%d, pending=%d, synced=%d]",
                os.path.basename(target_path),
                stats["pumps_total"], stats["pumps_pending"], stats["pumps_synced"],
                stats["fuel_total"], stats["fuel_pending"], stats["fuel_synced"],
            )
            return True
        except Exception as e:
            _local_db_ok = False
            logger.error("Error in local SQLite batch insert; buffering in memory: %s", e, exc_info=True)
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
            target_cloud_table = getattr(gvl, "cloud_db_tables", {}).get("pumps", cloud_table)
            ensure_cloud_tables(
                connection,
                target_cloud_table,
                getattr(gvl, "cloud_db_tables", {}).get("fuel", "centaurusDieselpumpFuel"),
                getattr(gvl, "cloud_db_tables", {}).get("alerts", "centaurus_alerts"),
            )

            sql_pump = f"""
                INSERT INTO `{target_cloud_table}`
                (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto, controller_net_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """

            pump_values = []
            failed_pumps = []

            for pump in pump_list:
                try:
                    t = _extract_pump_tuple(pump, timestamp)
                    pump_values.append((*t[:8], t[8] or None))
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
                        fuel_table = getattr(gvl, "cloud_db_tables", {}).get("fuel", "centaurusDieselpumpFuel")
                        sql_fuel = f"""
                            INSERT INTO `{fuel_table}` (fuelLevel, dt, tm, dttm)
                            VALUES (%s, %s, %s, %s)
                        """
                        dt_part, tm_part = timestamp.split(" ")
                        val_fuel = (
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


def insert_pump_records_batch(pump_list, diesel_pump_data=None, trigger_sync=True, controller_name=None):
    """
    Local-first persistence:
    1. Save pump & diesel fuel records to local SQLite DB with synced=0.
    2. Signal background cloud sync worker (non-blocking).
    """
    logger.debug("Saving %d pump records locally before cloud sync", len(pump_list))
    local_saved = insert_pump_batch_to_local(pump_list, diesel_pump_data, controller_name=controller_name)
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


def ensure_cloud_tables(cloud_conn, pumps_table, fuel_table, alerts_table):
    """Verify required cloud MySQL tables and columns exist, creating/migrating idempotently."""
    key = (pumps_table, fuel_table, alerts_table)
    if key in _verified_cloud_tables:
        return
    ddl_map = {
        pumps_table: f"""
            CREATE TABLE IF NOT EXISTS `{pumps_table}` (
                `id` int NOT NULL AUTO_INCREMENT,
                `pump_id` varchar(45) NOT NULL,
                `pump_name` varchar(45) NOT NULL,
                `run_status` tinyint NOT NULL,
                `trip_status` tinyint NOT NULL,
                `dt` datetime NOT NULL,
                `DP_status` tinyint NOT NULL,
                `actual_status` tinyint NOT NULL,
                `auto` tinyint NOT NULL DEFAULT '0',
                `controller_net_id` varchar(64) DEFAULT NULL,
                PRIMARY KEY (`id`),
                KEY `idx_centaurus_pump_dt` (`pump_id`, `dt`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """,
        fuel_table: f"""
            CREATE TABLE IF NOT EXISTS `{fuel_table}` (
                `id` int NOT NULL AUTO_INCREMENT,
                `fuelLevel` float DEFAULT NULL,
                `dt` date DEFAULT NULL,
                `tm` time DEFAULT NULL,
                `dttm` datetime DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (`id`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """,
        alerts_table: f"""
            CREATE TABLE IF NOT EXISTS `{alerts_table}` (
                `id` int NOT NULL AUTO_INCREMENT,
                `dt` datetime NOT NULL,
                `type` int NOT NULL,
                `message` varchar(300) NOT NULL,
                `ack` tinyint DEFAULT NULL,
                PRIMARY KEY (`id`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """,
    }
    cur = cloud_conn.cursor()
    try:
        for tbl_name, ddl in ddl_map.items():
            cur.execute("SHOW TABLES LIKE %s", (tbl_name,))
            exists = cur.fetchone() is not None
            if not exists:
                cur.execute(ddl)
                cloud_conn.commit()
                logger.info("Created missing cloud MySQL table `%s`", tbl_name)

        # Idempotent schema migration: ensure controller_net_id exists on pumps_table
        cur.execute(
            "SELECT COUNT(*) FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s AND COLUMN_NAME = 'controller_net_id'",
            (pumps_table,),
        )
        col_exists = (cur.fetchone() or [0])[0] > 0
        if not col_exists:
            cur.execute(f"ALTER TABLE `{pumps_table}` ADD COLUMN `controller_net_id` VARCHAR(64) NULL DEFAULT NULL")
            cloud_conn.commit()
            logger.info("Migrated cloud MySQL table `%s` to include 'controller_net_id' column", pumps_table)

        _verified_cloud_tables.add(key)
    finally:
        cur.close()


def _mark_local_synced(target_path, table_name, id_col, ids):
    """Mark a batch of local SQLite rows synced=1 after cloud commit succeeds."""
    if not ids:
        return
    placeholders = ",".join(["?"] * len(ids))
    with _local_db_lock:
        with _open_local_conn(target_path) as local_conn:
            with contextlib.closing(local_conn.cursor()) as local_cursor:
                local_cursor.execute(
                    f"UPDATE {table_name} SET synced = 1 WHERE {id_col} IN ({placeholders})",
                    ids,
                )
            local_conn.commit()


def transfer_and_delete_data(local_conn_params=None, cloud_conn_params_arg=None, local_table_arg=None, cloud_table_arg=None):
    """
    Transfer pending (synced=0) records from local SQLite DB to Cloud MySQL DB in batches,
    and mark them synced=1 ONLY AFTER the cloud confirms the commit.
    Respects DB_RETRY_INTERVAL_SEC (120s) cooldown on connection failure.
    In USE_DUMMY_DATA mode, simulates sync confirmation locally unless CENTAURUS_DUMMY_SYNC_CLOUD=true.
    """
    target_cloud_params = cloud_conn_params_arg or dict(gvl.cloud_db_config or cloud_conn_params)
    target_local_table = local_table_arg or local_table
    tables_cfg = getattr(gvl, "cloud_db_tables", {})
    target_cloud_table = cloud_table_arg or tables_cfg.get("pumps", cloud_table)
    target_fuel_table = tables_cfg.get("fuel", "centaurusDieselpumpFuel")
    target_alerts_table = tables_cfg.get("alerts", "centaurus_alerts")
    target_path = (local_conn_params or {}).get("db_path") if (local_conn_params and not getattr(gvl, "USE_DUMMY_DATA", False)) else _get_active_sqlite_path()

    init_local_db(target_path)

    is_dummy = getattr(gvl, "USE_DUMMY_DATA", False)
    dummy_sync_cloud = os.environ.get("CENTAURUS_DUMMY_SYNC_CLOUD", "false").strip().lower() in ("1", "true", "yes")
    use_real_cloud = (not is_dummy) or dummy_sync_cloud

    if is_dummy and use_real_cloud:
        allowed, reason = validate_dummy_target_table(target_cloud_table, target_alerts_table)
        if not allowed:
            logger.error(reason)
            return False

    if use_real_cloud and not _can_attempt_cloud_db():
        logger.debug("Cloud DB in retry cooldown (%ds); skipping sync attempt", _get_retry_interval())
        return False

    cloud_conn = None
    cloud_cursor = None
    synced_pumps_total = 0
    synced_fuel_total = 0
    synced_alerts_total = 0
    db_name = target_cloud_params.get("database", "")
    pre_stats = get_local_db_stats()
    pending_before = pre_stats["pumps_pending"] + pre_stats["fuel_pending"] + pre_stats["alerts_pending"]
    if pending_before > 0:
        logger.info(
            "Cloud sync started: %d pending rows (pumps=%d, fuel=%d, alerts=%d) -> %s.%s",
            pending_before,
            pre_stats["pumps_pending"],
            pre_stats["fuel_pending"],
            pre_stats["alerts_pending"],
            db_name,
            target_cloud_table,
        )

    try:
        # Snapshot current max IDs so continuous status-change inserts don't keep the loop open indefinitely
        with _local_db_lock:
            with _open_local_conn(target_path) as local_conn:
                with contextlib.closing(local_conn.cursor()) as local_cursor:
                    local_cursor.execute(f"SELECT COALESCE(MAX(id), 0) FROM {target_local_table} WHERE synced = 0")
                    max_pump_id = local_cursor.fetchone()[0] or 0
                    local_cursor.execute("SELECT COALESCE(MAX(local_id), 0) FROM local_centaurus_diesel_fuel WHERE synced = 0")
                    max_fuel_id = local_cursor.fetchone()[0] or 0
                    local_cursor.execute("SELECT COALESCE(MAX(id), 0) FROM local_centaurus_alerts WHERE synced = 0")
                    max_alert_id = local_cursor.fetchone()[0] or 0

        while True:
            with _local_db_lock:
                with _open_local_conn(target_path) as local_conn:
                    with contextlib.closing(local_conn.cursor()) as local_cursor:
                        local_cursor.execute(
                            f"SELECT id, pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto, controller_net_id "
                            f"FROM {target_local_table} WHERE synced = 0 AND id <= ? ORDER BY id ASC LIMIT ?",
                            (max_pump_id, SYNC_BATCH_SIZE),
                        )
                        pump_rows = local_cursor.fetchall()

                        local_cursor.execute(
                            "SELECT local_id, fuelLevel, dt, tm, dttm FROM local_centaurus_diesel_fuel "
                            "WHERE synced = 0 AND local_id <= ? ORDER BY local_id ASC LIMIT ?",
                            (max_fuel_id, SYNC_BATCH_SIZE),
                        )
                        fuel_rows = local_cursor.fetchall()

                        local_cursor.execute(
                            "SELECT id, dt, type, message, ack FROM local_centaurus_alerts "
                            "WHERE synced = 0 AND id <= ? ORDER BY id ASC LIMIT ?",
                            (max_alert_id, SYNC_BATCH_SIZE),
                        )
                        alert_rows = local_cursor.fetchall()

            if not pump_rows and not fuel_rows and not alert_rows:
                break

            if use_real_cloud and cloud_conn is None:
                if not target_cloud_params.get("host"):
                    logger.warning("Cloud DB host is not configured; skipping cloud sync (records remain buffered locally).")
                    return False
                params = dict(target_cloud_params)
                params.setdefault("connection_timeout", 15)
                params.setdefault("charset", "utf8mb4")
                cloud_conn = mysql.connector.connect(**params)
                logger.info(
                    "Cloud MySQL: connected (%s:%s/%s -> %s)",
                    _mask_host(params.get("host")),
                    params.get("port", 3306),
                    params.get("database", ""),
                    target_cloud_table,
                )
                ensure_cloud_tables(cloud_conn, target_cloud_table, target_fuel_table, target_alerts_table)
                cloud_cursor = cloud_conn.cursor()

            # 1. Sync water pump records
            if pump_rows:
                pump_ids = [row[0] for row in pump_rows]
                pump_payload = [(*row[1:9], row[9] or None) for row in pump_rows]
                if use_real_cloud:
                    sql_pump = (
                        f"INSERT INTO `{target_cloud_table}` "
                        "(pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto, controller_net_id) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)"
                    )
                    cloud_cursor.executemany(sql_pump, pump_payload)
                    cloud_conn.commit()
                _mark_local_synced(target_path, target_local_table, "id", pump_ids)
                if use_real_cloud:
                    _record_cloud_success()
                synced_pumps_total += len(pump_rows)
                logger.info(
                    "%s %d pump rows to `%s` (marked synced=1)",
                    "Synced" if use_real_cloud else "[DUMMY SYNC] Marked",
                    len(pump_rows),
                    target_cloud_table,
                )

            # 2. Sync diesel fuel records (centaurusDieselpumpFuel has auto-increment id)
            if fuel_rows:
                fuel_ids = [row[0] for row in fuel_rows]
                fuel_payload = [row[1:] for row in fuel_rows]
                if use_real_cloud:
                    sql_fuel = (
                        f"INSERT INTO `{target_fuel_table}` (fuelLevel, dt, tm, dttm) "
                        "VALUES (%s, %s, %s, %s)"
                    )
                    cloud_cursor.executemany(sql_fuel, fuel_payload)
                    cloud_conn.commit()
                _mark_local_synced(target_path, "local_centaurus_diesel_fuel", "local_id", fuel_ids)
                if use_real_cloud:
                    _record_cloud_success()
                synced_fuel_total += len(fuel_rows)
                logger.info(
                    "%s %d diesel fuel rows to `%s` (marked synced=1)",
                    "Synced" if use_real_cloud else "[DUMMY SYNC] Marked",
                    len(fuel_rows),
                    target_fuel_table,
                )

            # 3. Sync buffered alert records
            if alert_rows:
                alert_ids = [row[0] for row in alert_rows]
                alert_payload = [(r[1], int(r[2]) if str(r[2]).isdigit() else 1, str(r[3] or "")[:300], r[4]) for r in alert_rows]
                if use_real_cloud:
                    sql_alert = f"INSERT INTO `{target_alerts_table}` (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
                    cloud_cursor.executemany(sql_alert, alert_payload)
                    cloud_conn.commit()
                _mark_local_synced(target_path, "local_centaurus_alerts", "id", alert_ids)
                if use_real_cloud:
                    _record_cloud_success()
                synced_alerts_total += len(alert_rows)
                logger.info(
                    "%s %d alert rows to `%s` (marked synced=1)",
                    "Synced" if use_real_cloud else "[DUMMY SYNC] Marked",
                    len(alert_rows),
                    target_alerts_table,
                )

        total_pushed = synced_pumps_total + synced_fuel_total + synced_alerts_total
        if total_pushed > 0:
            if use_real_cloud:
                _record_cloud_success()
            stats = get_local_db_stats()
            pending_after = stats["pumps_pending"] + stats["fuel_pending"] + stats["alerts_pending"]
            db_name = target_cloud_params.get("database", "")
            logger.info(
                "Cloud sync: pushed %d rows to %s.%s, %d pending (pumps=%d, fuel=%d, alerts=%d)",
                total_pushed,
                db_name,
                target_cloud_table,
                pending_after,
                stats["pumps_pending"],
                stats["fuel_pending"],
                stats["alerts_pending"],
                extra={"status_color": "green"},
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
        logger.error("Cloud sync unexpected error: %s", error, exc_info=True)
        _record_cloud_failure(str(error))
        if cloud_conn is not None:
            try:
                cloud_conn.rollback()
            except Exception:
                pass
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
    """Background thread: runs first real sync soon after startup, then pushes pending SQLite rows every sync_interval."""
    sync_interval = int(gvl.SYNC_INTERVAL_SECONDS)
    logger.info(
        "Cloud sync background worker started (sync_interval=%ds, retry_interval=%ds)",
        sync_interval,
        _get_retry_interval(),
    )
    _warned_unconfigured = False
    first_wait = min(10, sync_interval)
    _sync_stop_event.wait(timeout=first_wait)

    while not _sync_stop_event.is_set():
        try:
            is_dummy = getattr(gvl, "USE_DUMMY_DATA", False)
            dummy_sync_cloud = os.environ.get("CENTAURUS_DUMMY_SYNC_CLOUD", "false").strip().lower() in ("1", "true", "yes")
            if not is_dummy and not is_cloud_db_configured():
                if not _warned_unconfigured:
                    logger.warning("Cloud DB host is not configured; cloud sync paused (records buffered locally in SQLite).")
                    _warned_unconfigured = True
            else:
                _warned_unconfigured = False
                stats = get_local_db_stats()
                has_pending = (stats["pumps_pending"] + stats["fuel_pending"] + stats["alerts_pending"]) > 0
                if has_pending and (_can_attempt_cloud_db() or (is_dummy and not dummy_sync_cloud)):
                    transfer_and_delete_data()
        except Exception as e:
            logger.error("Unexpected error in cloud sync worker: %s", e, exc_info=True)

        # Before first real sync succeeds, wake promptly on trigger or after 5s; afterwards wait sync_interval.
        with _retry_state_lock:
            has_synced_once = _last_sync_success_monotonic is not None
        if not has_synced_once:
            _sync_trigger_event.wait(timeout=min(5, sync_interval))
            _sync_trigger_event.clear()
        else:
            if _sync_stop_event.wait(timeout=sync_interval):
                break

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
    """Signal the background cloud sync worker to stop, wait briefly, and flush pending rows if possible."""
    _sync_stop_event.set()
    _sync_trigger_event.set()
    if _sync_thread is not None and _sync_thread.is_alive():
        _sync_thread.join(timeout=timeout)
    try:
        stats = get_local_db_stats()
        pending = stats["pumps_pending"] + stats["fuel_pending"] + stats["alerts_pending"]
        if pending > 0 and (is_cloud_db_configured() or getattr(gvl, "USE_DUMMY_DATA", False)):
            if getattr(gvl, "USE_DUMMY_DATA", False) or _can_attempt_cloud_db():
                logger.info("Flushing %d pending local rows before shutdown...", pending)
                transfer_and_delete_data()
    except Exception as e:
        logger.warning("Final shutdown flush skipped/failed: %s", e)


def is_cloud_sync_worker_alive():
    """Return True if the background cloud sync worker thread is running."""
    return _sync_thread is not None and _sync_thread.is_alive()


def insert_record(data, controller_name=None):
    """Single record insert (local-first then background cloud sync)."""
    logger.debug("insert_record called for %s", data.get("id", data.get("item_id", "unknown")))
    return insert_pump_records_batch([data], controller_name=controller_name)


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
    global _last_saved_to_sqlite_dt, _last_saved_to_sqlite_monotonic
    target_path = _get_active_sqlite_path()
    init_local_db(target_path)
    try:
        level_int = int(level)
    except (TypeError, ValueError):
        level_int = 1 if str(level).lower() in ("error", "warning", "warn", "critical") else 3
    msg_str = str(msg or "")[:300]
    with _local_db_lock:
        try:
            with _open_local_conn(target_path) as conn:
                with contextlib.closing(conn.cursor()) as cursor:
                    cursor.execute(
                        "INSERT INTO local_centaurus_alerts (dt, type, message, ack, synced) VALUES (?, ?, ?, ?, 0)",
                        (timestamp, level_int, msg_str, 0),
                    )
                    alert_id = cursor.lastrowid
                conn.commit()
            with _retry_state_lock:
                _last_saved_to_sqlite_dt = _now_tz()
                _last_saved_to_sqlite_monotonic = time.monotonic()
            logger.info("SQLite: saved 1 rows (pumps=0, fuel=0, alerts=1) for alerts (id=%s): %s", alert_id, msg_str)
            _sync_trigger_event.set()
            return alert_id
        except Exception as e:
            logger.error("Failed to save alert in local SQLite; buffering in memory: %s", e, exc_info=True)
            with _memory_buffer_lock:
                _memory_buffer.append(("alert", (timestamp, level_int, msg_str)))
            return None


def insert_pump_trip_alert(msg, level):
    """Save pump alert locally first (non-blocking), then let background worker sync to cloud."""
    timestamp = _format_dt()
    return _insert_alert_to_local(timestamp, level, msg)
