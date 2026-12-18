import time
from datetime import datetime, timedelta
import mysql.connector
import gvl
import database_mongo as mongo_db
from app_logger import get_logger

logger = get_logger(__name__)

_last_sync_failure_monotonic = None


def sync_records():
    """Sync pending MongoDB records to AWS MySQL, respecting DB_RETRY_INTERVAL_SEC and USE_DUMMY_DATA."""
    global _last_sync_failure_monotonic

    if getattr(gvl, "USE_DUMMY_DATA", False):
        logger.info("Dummy mode active: skipping AWS sync in local_to_aws_data_sync")
        return False

    retry_interval = max(1, int(getattr(gvl, "DB_RETRY_INTERVAL_SEC", 120)))
    if _last_sync_failure_monotonic is not None:
        elapsed = time.monotonic() - _last_sync_failure_monotonic
        if elapsed < retry_interval:
            logger.debug("AWS sync in %ds cooldown (%.1fs remaining)", retry_interval, retry_interval - elapsed)
            return False

    db_cfg = dict(getattr(gvl, "cloud_db_config", {}))
    if not db_cfg.get("host"):
        _last_sync_failure_monotonic = time.monotonic()
        next_retry = datetime.now().astimezone() + timedelta(seconds=retry_interval)
        logger.error(
            "AWS DB host not configured in gvl/env. Next retry at %s (in %ds).",
            next_retry.strftime("%Y-%m-%d %H:%M:%S %Z"),
            retry_interval,
        )
        return False

    aws_db = None
    mycursor = None
    try:
        db_cfg.setdefault("connection_timeout", 15)
        aws_db = mysql.connector.connect(**db_cfg)
        mycursor = aws_db.cursor()

        if _last_sync_failure_monotonic is not None:
            logger.info("AWS DB connection restored in local_to_aws_data_sync.")
        _last_sync_failure_monotonic = None

        records = mongo_db.get_all_records()
        logger.info("Syncing %d local MongoDB records with AWS server", len(records))

        for x in records:
            try:
                record_id = x["_id"]
                device_id = x["device_id"]
                device_name = x["device_name"]
                param_id = x["param_id"]
                param_name = x["param_name"]
                value = x["value"]
                dt = x["dt"]
                setpoint_low = x["setpoint_low"]
                setpoint_high = x["setpoint_high"]
                isAlarm = x["isAlarm"]

                sql = (
                    "INSERT INTO server_monitoring "
                    "(client_id,zone_id,device_id,device_name,param_id,param_name,value,dt,setpoint_low,setpoint_high,isAlarm) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
                )
                val = (
                    gvl.client_id,
                    gvl.zone_id,
                    device_id,
                    device_name,
                    param_id,
                    param_name,
                    value,
                    dt,
                    setpoint_low,
                    setpoint_high,
                    isAlarm,
                )
                mycursor.execute(sql, val)
                aws_db.commit()
                logger.info("%s record inserted into AWS server_monitoring.", mycursor.rowcount)

                mongo_db.delete_record_by_id(record_id)
            except Exception as row_err:
                logger.error("Error syncing individual record: %s", row_err, exc_info=True)
                try:
                    aws_db.rollback()
                except Exception:
                    pass
        return True

    except mysql.connector.Error as err:
        _last_sync_failure_monotonic = time.monotonic()
        next_retry = datetime.now().astimezone() + timedelta(seconds=retry_interval)
        logger.error(
            "Error connecting/inserting data into AWS database: %s. Next retry at %s (in %ds).",
            err,
            next_retry.strftime("%Y-%m-%d %H:%M:%S %Z"),
            retry_interval,
            exc_info=True,
        )
        return False
    except Exception as err:
        _last_sync_failure_monotonic = time.monotonic()
        logger.error("Unexpected error in sync_records: %s", err, exc_info=True)
        return False
    finally:
        if mycursor is not None:
            try:
                mycursor.close()
            except Exception:
                pass
        if aws_db is not None:
            try:
                if aws_db.is_connected():
                    aws_db.close()
            except Exception:
                pass
