import datetime
import pymongo
from app_logger import get_logger

logger = get_logger(__name__)

MONGO_URI = "mongodb://localhost:27017/"
DB_NAME = "octopus"
COLLECTION_NAME = "octopus-server-room-monitoring-log"


def insert_param_record(device_id, device_name, param_id, param_name, value, setpoint_low, setpoint_high, isAlarm):
    logger.info("Inserting record to local MongoDB (device_id=%s, param_id=%s)", device_id, param_id)
    myclient = None
    try:
        myclient = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        mydb = myclient[DB_NAME]
        mycol = mydb[COLLECTION_NAME]

        dt = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        mydict = {
            "device_id": device_id,
            "device_name": device_name,
            "param_id": param_id,
            "param_name": param_name,
            "value": value,
            "dt": dt,
            "setpoint_low": setpoint_low,
            "setpoint_high": setpoint_high,
            "isAlarm": isAlarm,
        }
        x = mycol.insert_one(mydict)
        logger.info("MongoDB record inserted with _id=%s", x.inserted_id)
        return x.inserted_id
    except Exception as e:
        logger.error("Failed to insert record into MongoDB: %s", e, exc_info=True)
        return None
    finally:
        if myclient is not None:
            try:
                myclient.close()
            except Exception:
                pass


def get_all_records():
    myclient = None
    try:
        myclient = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        mydb = myclient[DB_NAME]
        mycol = mydb[COLLECTION_NAME]
        return list(mycol.find())
    except Exception as e:
        logger.error("Failed to fetch records from MongoDB: %s", e, exc_info=True)
        return []
    finally:
        if myclient is not None:
            try:
                myclient.close()
            except Exception:
                pass


def delete_record_by_id(record_id):
    myclient = None
    try:
        myclient = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        mydb = myclient[DB_NAME]
        mycol = mydb[COLLECTION_NAME]
        myquery = {"_id": record_id}
        mycol.delete_one(myquery)
        logger.info("Local MongoDB record deleted: _id=%s", record_id)
        return True
    except Exception as e:
        logger.error("Failed to delete MongoDB record _id=%s: %s", record_id, e, exc_info=True)
        return False
    finally:
        if myclient is not None:
            try:
                myclient.close()
            except Exception:
                pass
