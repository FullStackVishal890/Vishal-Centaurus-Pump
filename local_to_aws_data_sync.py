import mysql.connector
import gvl
import database as local_db
from app_logger import get_logger

logger = get_logger(__name__)


def sync_records():
    aws_db = None
    mycursor = None
    try:
        aws_db = mysql.connector.connect(
            host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
            user="claypot_db_user",
            password="Claypot#2202$",
            database="claypot_db",
            connection_timeout=15,
        )
        mycursor = aws_db.cursor()

        records = local_db.get_all_records()
        logger.info("Syncing local records with AWS server")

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

                local_db.delete_record_by_id(record_id)
            except Exception as row_err:
                logger.error("Error syncing individual record: %s", row_err, exc_info=True)
                try:
                    aws_db.rollback()
                except Exception:
                    pass

    except mysql.connector.Error as err:
        logger.error("Error connecting/inserting data into AWS database: %s", err, exc_info=True)
    except Exception as err:
        logger.error("Unexpected error in sync_records: %s", err, exc_info=True)
    finally:
        if mycursor is not None:
            try:
                mycursor.close()
            except Exception:
                pass
        if aws_db is not None and aws_db.is_connected():
            try:
                aws_db.close()
            except Exception:
                pass
