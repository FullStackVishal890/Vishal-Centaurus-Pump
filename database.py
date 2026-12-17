import mysql.connector
from datetime import datetime
import gvl
import json
import os
from app_logger import get_logger

logger = get_logger(__name__)
logger.info("database module loaded")

# Get the directory where database.py is located
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Go one level up to the parent folder
PARENT_DIR = os.path.dirname(PROJECT_DIR)

# Path to external config.json
CONFIG_JSON_PATH = os.path.join(PARENT_DIR, "config.json")


# Load database configuration
try:
    with open(CONFIG_JSON_PATH, "r", encoding="utf-8") as file:
        db_config = json.load(file)
    cloud_conn_params = db_config["database"]
    logger.info("Database configuration loaded successfully from %s", CONFIG_JSON_PATH)
except Exception as e:
    logger.critical("Failed to load database configuration from %s: %s", CONFIG_JSON_PATH, e, exc_info=True)
    raise

# Connection management
_cloud_connection = None
_local_connection = None

def get_cloud_connection():
    """Get or create cloud database connection"""
    global _cloud_connection
    try:
        if _cloud_connection is None or not _cloud_connection.is_connected():
            _cloud_connection = mysql.connector.connect(**cloud_conn_params)
            logger.info("Created new cloud database connection")
        return _cloud_connection
    except Exception as e:
        logger.error("Failed to get cloud connection: %s", e, exc_info=True)
        _cloud_connection = None
        return None

def get_local_connection():
    """Get or create local database connection"""
    global _local_connection
    try:
        if _local_connection is None or not _local_connection.is_connected():
            _local_connection = mysql.connector.connect(
                host="localhost",
                user="root",
                password="root",
                database="local_centaurus_db",
                connection_timeout=10
            )
            logger.info("Created new local database connection")
        return _local_connection
    except Exception as e:
        logger.error("Failed to get local connection: %s", e, exc_info=True)
        _local_connection = None
        return None

def close_connections():
    """Close all database connections"""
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
        if _local_connection and _local_connection.is_connected():
            _local_connection.close()
            logger.info("Closed local database connection")
    except Exception as e:
        logger.warning("Error closing local connection: %s", e)
    finally:
        _local_connection = None

def insert_pump_records_batch(pump_list, diesel_pump_data=None):
    """Insert multiple pump records using single connection"""
    logger.info("Inserting %d pump records to database", len(pump_list))
    
    # Try cloud first
    cloud_success = insert_pump_batch_to_cloud(pump_list, diesel_pump_data)
    
    if not cloud_success:
        logger.warning("Cloud insert failed, inserting to local database")
        insert_pump_batch_to_local(pump_list, diesel_pump_data)

# def insert_pump_batch_to_cloud(pump_list, diesel_pump_data=None):
#     """Insert batch of pump records to cloud database"""
#     connection = None
#     cursor = None
    
#     try:
#         connection = get_cloud_connection()
#         if not connection:
#             logger.error("Failed to connect to cloud database")
#             return False
        
#         cursor = connection.cursor()
#         timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
#         # Insert water pump records
#         sql_pump = """
#             INSERT INTO centaurus_water_pumps 
#             (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto)
#             VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
#         """
        
#         pump_values = []
#         for pump in pump_list:
#             if "DP_status" in pump:
#                 if 'run_status' in pump:
#                     val = (
#                         pump['id'],
#                         pump['name'],
#                         pump['run_status'],
#                         pump['trip_status'],
#                         timestamp,
#                         pump['DP_status'],
#                         pump['actual_status'],
#                         pump['auto']
#                     )
#                 else:
#                     val = (
#                         pump['item_id'],
#                         pump['item_name'],
#                         pump['parameters']['RunStatus'],
#                         pump['parameters']['TripStatus'],
#                         timestamp,
#                         pump['parameters']['DPStatus'],
#                         pump['parameters']['ActualStatus'],
#                         pump['parameters']['AutoManualStatus']
#                     )
#             else:
#                 if 'run_status' in pump:
#                     val = (
#                         pump['id'],
#                         pump['name'],
#                         pump['run_status'],
#                         pump['trip_status'],
#                         timestamp,
#                         False,
#                         pump['actual_status'],
#                         pump['auto']
#                     )
#                 else:
#                     if "FilterFeedPump" in pump["item_id"]:
#                         val = (
#                             pump['item_id'],
#                             pump['item_name'],
#                             pump['parameters']['RunStatus'],
#                             False,
#                             timestamp,
#                             False,
#                             False,
#                             False
#                         )
#                     else:     
#                         val = (
#                             pump['item_id'],
#                             pump['item_name'],
#                             pump['parameters']['RunStatus'],
#                             pump['parameters']['TripStatus'],
#                             timestamp,
#                             False,
#                             pump['parameters']['ActualStatus'],
#                             pump['parameters']['AutoManualStatus']
#                         )
#             pump_values.append(val)
#             print(f"Prepared values for pump: {pump.get('item_id', pump.get('id', 'unknown'))}")
        
#         # Execute batch insert for water pumps
#         if pump_values:
#             cursor.executemany(sql_pump, pump_values)
#             print(f"✅ Inserted {len(pump_values)} water pump records to cloud")
        
#         # Insert diesel pump fuel record if present
#         if diesel_pump_data:
#             fuel_level_rounded = round(diesel_pump_data["parameters"]["diesellevel"], 2)
#             sql_fuel = """
#                 INSERT INTO centaurusDieselpumpFuel (id, fuelLevel, dt, tm, dttm)
#                 VALUES (%s, %s, %s, %s, %s)
#             """
#             dt, tm = timestamp.split(" ")
#             val_fuel = (
#                 diesel_pump_data["item_id"],
#                 fuel_level_rounded,
#                 dt,
#                 tm,
#                 timestamp
#             )
#             cursor.execute(sql_fuel, val_fuel)
#             print(f"✅ Inserted diesel pump fuel record: {fuel_level_rounded}")
        
#         connection.commit()
#         print("✅ All records committed to cloud database")
#         return True
        
#     except Exception as e:
#         print(f"❌ Error in cloud batch insert: {e}")
#         if connection:
#             connection.rollback()
#         return False
#     finally:
#         if cursor:
#             cursor.close()
#         # Note: We don't close connection here to reuse it

def insert_pump_batch_to_cloud(pump_list, diesel_pump_data=None):
    """Insert batch of pump records to cloud database"""
    connection = None
    cursor = None
    
    try:
        connection = get_cloud_connection()
        if not connection:
            logger.error("Failed to connect to cloud database")
            return False
        
        cursor = connection.cursor()
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        # Insert water pump records
        sql_pump = """
            INSERT INTO centaurus_water_pumps 
            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        pump_values = []
        failed_pumps = []
        
        for pump in pump_list:
            try:
                # Try to prepare values with proper error handling
                if "DP_status" in pump:
                    if 'run_status' in pump:
                        val = (
                            pump['id'],
                            pump['name'],
                            pump['run_status'],
                            pump['trip_status'],
                            timestamp,
                            pump['DP_status'],
                            pump['actual_status'],
                            pump['auto']
                        )
                    else:
                        # Check for required keys before accessing
                        params = pump.get('parameters', {})
                        val = (
                            pump.get('item_id'),
                            pump.get('item_name'),
                            params.get('RunStatus', False),
                            params.get('TripStatus', False),
                            timestamp,
                            params.get('DPStatus', False),
                            params.get('ActualStatus', False),
                            params.get('AutoManualStatus', False)  # Default value if missing
                        )
                else:
                    if 'run_status' in pump:
                        val = (
                            pump['id'],
                            pump['name'],
                            pump['run_status'],
                            pump['trip_status'],
                            timestamp,
                            False,
                            pump['actual_status'],
                            pump['auto']
                        )
                    else:
                        if "FilterFeedPump" in pump.get("item_id", ""):
                            params = pump.get('parameters', {})
                            val = (
                                pump.get('item_id'),
                                pump.get('item_name'),
                                params.get('RunStatus', False),
                                False,
                                timestamp,
                                False,
                                False,
                                False
                            )
                        else:
                            params = pump.get('parameters', {})
                            # Check if all required fields exist
                            run_status = params.get('RunStatus', False)
                            trip_status = params.get('TripStatus', False)
                            actual_status = params.get('ActualStatus', False)
                            auto_status = params.get('AutoManualStatus', False)
                            
                            val = (
                                pump.get('item_id'),
                                pump.get('item_name'),
                                run_status,
                                trip_status,
                                timestamp,
                                False,
                                actual_status,
                                auto_status
                            )
                
                pump_values.append(val)
                logger.debug("Prepared values for pump: %s", pump.get('item_id', pump.get('id', 'unknown')))
                
            except Exception as e:
                pump_id = pump.get('item_id', pump.get('id', 'unknown'))
                logger.warning("Failed to prepare pump %s: %s", pump_id, e)
                failed_pumps.append(pump_id)
                continue
        
        # Execute batch insert for successfully prepared water pumps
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
                
                # Try inserting records one by one to identify problematic records
                logger.warning("Attempting individual inserts to identify problematic records...")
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
        else:
            logger.warning("No valid pump records to insert")
            return False
        
        # Insert diesel pump fuel record if present
        if diesel_pump_data:
            try:
                # Check if diesel pump data has required fields
                if "parameters" in diesel_pump_data and "diesellevel" in diesel_pump_data["parameters"]:
                    fuel_level_rounded = round(diesel_pump_data["parameters"]["diesellevel"], 2)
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
                        timestamp
                    )
                    cursor.execute(sql_fuel, val_fuel)
                    connection.commit()
                    logger.info("Inserted diesel pump fuel record: %s", fuel_level_rounded)
                else:
                    logger.warning("Diesel pump data missing 'diesellevel' field: %s", diesel_pump_data)
            except Exception as e:
                logger.error("Error inserting diesel pump record: %s", e, exc_info=True)
                # Don't rollback water pump inserts, just log the error
        
        logger.info("All valid records committed to cloud database")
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
        if cursor:
            try:
                cursor.close()
            except Exception:
                pass
        # Note: We don't close connection here to reuse it

def insert_pump_batch_to_local(pump_list, diesel_pump_data=None):
    """Insert batch of pump records to local database"""
    connection = None
    cursor = None
    
    try:
        connection = get_local_connection()
        if not connection:
            logger.error("Failed to connect to local database")
            return False
        
        cursor = connection.cursor()
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        # Insert water pump records
        sql_pump = """
            INSERT INTO local_centaurus_water_pumps 
            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        pump_values = []
        for pump in pump_list:
            if 'run_status' in pump:
                val = (
                    pump.get('id'),
                    pump.get('name'),
                    pump.get('run_status', False),
                    pump.get('trip_status', False),
                    timestamp,
                    pump.get('DP_status', False),
                    pump.get('actual_status', False),
                    pump.get('auto', False)
                )
            else:
                # Handle if needed for local database
                continue
            pump_values.append(val)
        
        # Execute batch insert for water pumps
        if pump_values:
            cursor.executemany(sql_pump, pump_values)
            logger.info("Inserted %d water pump records to local", len(pump_values))
        
        # Insert diesel pump fuel record if present
        if diesel_pump_data:
            fuel_level_rounded = round(diesel_pump_data["parameters"]["diesellevel"], 2)
            sql_fuel = """
                INSERT INTO centaurusDieselpumpFuel (id, fuelLevel, dt, tm, dttm)
                VALUES (%s, %s, %s, %s, %s)
            """
            dt, tm = timestamp.split(" ")
            val_fuel = (
                diesel_pump_data["item_id"],
                fuel_level_rounded,
                dt,
                tm,
                timestamp
            )
            cursor.execute(sql_fuel, val_fuel)
            logger.info("Inserted diesel pump fuel record locally")
        
        connection.commit()
        logger.info("All records committed to local database")
        return True
        
    except Exception as e:
        logger.error("Error in local batch insert: %s", e, exc_info=True)
        if connection:
            try:
                connection.rollback()
            except Exception:
                pass
        return False
    finally:
        if cursor:
            try:
                cursor.close()
            except Exception:
                pass

# Keep original functions for backward compatibility
def insert_record(data):
    """Single record insert (backward compatibility)"""
    print("data=-=-=-==-=", data)
    insert_pump_records_batch([data])

def insert_dieselpump_fuel_record(data):
    """Single diesel pump record (backward compatibility)"""
    print("data back up fuel==>", data)
    insert_pump_records_batch([], data)

# Original functions (unchanged)
def insert_blu_ticket_record(alert_id, blu_ticket_id):
    mydb = None
    mycursor = None
    try:
        mydb = mysql.connector.connect(**cloud_conn_params)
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
        mydb = mysql.connector.connect(**cloud_conn_params)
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

local_conn_params = {
    'host': 'localhost',
    'user': 'root',
    'password': 'root',
    'database': 'local_centaurus_db'
}

# cloud_conn_params = {
#     'host': 'claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com',
#     'user': 'claypot_db_user',
#     'password': 'Claypot#2202$',
#     'database': 'centaurus_db'
# }
cloud_conn_params = db_config["database"]

local_table = 'local_centaurus_water_pumps'
cloud_table = 'centaurus_water_pumps'

def transfer_and_delete_data(local_conn_params, cloud_conn_params, local_table, cloud_table):
    logger.info("Transferring data from local to cloud database...")
    
    # First, close any existing connections to avoid conflicts
    close_connections()
    
    local_conn = None
    local_cursor = None
    cloud_conn = None
    cloud_cursor = None
    try:
        # Connect to the local database
        local_conn = mysql.connector.connect(**local_conn_params)
        local_cursor = local_conn.cursor()

        # Check if data exists in the local table
        local_cursor.execute(f"SELECT COUNT(*) FROM {local_table}")
        record_count = local_cursor.fetchone()[0]
        logger.info("Found %d records in local database", record_count)

        if record_count == 0:
            logger.info("No data to transfer.")
            return

        # Retrieve data from the local table
        local_cursor.execute(f"SELECT * FROM {local_table}")
        rows = local_cursor.fetchall()

        # Connect to the cloud database
        cloud_conn = mysql.connector.connect(**cloud_conn_params)
        cloud_cursor = cloud_conn.cursor()

        # Get the column names from the local table
        column_names = [i[0] for i in local_cursor.description if i[0] != 'id']
        columns = ', '.join(column_names)
        placeholders = ', '.join(['%s'] * len(column_names))

        # Insert data into the cloud table
        sql_insert_query = f"INSERT INTO {cloud_table} ({columns}) VALUES ({placeholders})"
        filtered_rows = [tuple(row[i] for i in range(len(row)) if local_cursor.description[i][0] != 'id') for row in rows]
        
        cloud_cursor.executemany(sql_insert_query, filtered_rows)
        cloud_conn.commit()
        logger.info("%s records transferred to cloud database.", cloud_cursor.rowcount)

        # Delete data from the local table
        local_cursor.execute(f"DELETE FROM {local_table}")
        local_conn.commit()
        logger.info("All records deleted from local table '%s'.", local_table)

    except mysql.connector.Error as error:
        logger.error("MySQL error during data transfer: %s", error, exc_info=True)
    except Exception as error:
        logger.error("Unexpected error during data transfer: %s", error, exc_info=True)
    finally:
        if local_cursor is not None:
            try:
                local_cursor.close()
            except Exception:
                pass
        if local_conn is not None and local_conn.is_connected():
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

def insert_pump_trip_alert(msg, level):
    mydb = None
    mycursor = None
    try:
        mydb = mysql.connector.connect(**cloud_conn_params)
        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        sql = "INSERT INTO centaurus_alerts (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
        val = (timestamp, level, msg, 0)
        mycursor.execute(sql, val)
        mydb.commit()

        alert_id = mycursor.lastrowid
        logger.info("%s alert record inserted with ID %s.", mycursor.rowcount, alert_id)
        return alert_id

    except Exception as e:
        logger.error("Error while inserting data to the alert table: %s", e, exc_info=True)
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






# import mysql.connector
# from datetime import datetime
# import gvl


# print ("database connected")

# def insert_record(data):
#     print("data=-=-=-==-=", data)

#     mydb = None
#     mycursor = None

#     try:
#         mydb = mysql.connector.connect(
#             host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
#             user="claypot_db_user",
#             password="Claypot#2202$",
#             database="centaurus_db"
#         )

#         mycursor = mydb.cursor()

#         timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
#         sql = """
#             INSERT INTO centaurus_water_pumps 
#             (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status, auto)
#             VALUES (%s, %s, %s, %s, %s, %s, %s,%s)
#         """
        
#         if "DP_status" in data:

#             if 'run_status' in data:
#                 val = (
#                     data['id'],
#                     data['name'],
#                     data['run_status'],
#                     data['trip_status'],
#                     timestamp,
#                     data['DP_status'],
#                     data['actual_status'],
#                     data['auto']
#                 )
#             else:
#                 val = (
#                     data['item_id'],
#                     data['item_name'],
#                     data['parameters']['RunStatus'],
#                     data['parameters']['TripStatus'],
#                     timestamp,
#                     data['parameters']['DPStatus'],
#                     data['parameters']['ActualStatus'],
#                     data['parameters']['AutoManualStatus']
#                 )
#         else:
#             if 'run_status' in data:
#                 val = (
#                     data['id'],
#                     data['name'],
#                     data['run_status'],
#                     data['trip_status'],
#                     timestamp,
#                     False,#data['DP_status'],
#                     data['actual_status'],
#                     data['auto']
#                 )
#             else:
#                 if "FilterFeedPump" in data["item_id"]:
#                     print("filterfeed pump in data =-=-=-==-=", "FilterFeedPump" in data["item_id"])
#                     val = (
#                         data['item_id'],
#                         data['item_name'],
#                         data['parameters']['RunStatus'],
#                         False,
#                         timestamp,
#                         False,
#                         False,
#                         False
#                      )
#                 else:     
#                     val = (
#                         data['item_id'],
#                         data['item_name'],
#                         data['parameters']['RunStatus'],
#                         data['parameters']['TripStatus'],
#                         timestamp,
#                         False,# data['parameters']['DPStatus'],
#                         data['parameters']['ActualStatus'],
#                         data['parameters']['AutoManualStatus']
#                     )

#         print("valuessss==>", val)
#         mycursor.execute(sql, val)
#         mydb.commit()
#         print("✅ Record inserted successfully")

#     except Exception as e:
#         # Print the actual message so you can see what's going wrong
#         print("❌ Error while inserting data to the cloud database:", e)
#         try:
#             local_insert_record(data)
#         except Exception as inner_e:
#             print("⚠️ Also failed local insert:", inner_e)

#     finally:
#         if mycursor:
#             mycursor.close()
#         if mydb and mydb.is_connected():
#             mydb.close()


# def insert_blu_ticket_record(alert_id, blu_ticket_id):
#     try:
#         mydb = mysql.connector.connect(
#             host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
#             user="claypot_db_user",
#             password="Claypot#2202$",
#             database="centaurus_db"
#         )

#         mycursor = mydb.cursor()

#         sql = "INSERT INTO centaurus_blu_app_ticket_record (alert_id, blu_id, resolved) VALUES (%s, %s, %s)"
#         val = (alert_id, blu_ticket_id, 0)

#         mycursor.execute(sql, val)
#         mydb.commit()
#         print(f"{mycursor.rowcount} Blu ticket record inserted. Alert ID = {alert_id}, Blu ID = {blu_ticket_id}")

#         mycursor.close()
#         mydb = None
#         return True

#     except Exception as e:
#         print("Error inserting into blu_app_ticket_record:", e)
#         return False
#     finally:
#     # Close cursor
#       if mycursor is not None:
#           mycursor.close()
#       # Close connection
#       if mydb is not None and mydb.is_connected():
#           mydb.close()



# def local_insert_record(data):
#     print("data inserting in local db=-=-=-==-=")
#     try:
#       mydb = mysql.connector.connect(
#         host="localhost",
#         user="root",
#         password="root",
#         database="local_centaurus_db"
#       )

#       mycursor = mydb.cursor()

#       timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
#       sql = "INSERT INTO local_centaurus_water_pumps (pump_id,pump_name,run_status,trip_status,dt,DP_status,actual_status,auto)"
#       sql = sql +" VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
#       # print("(())==>",data)
      
#       # if 'meter_id' not in data or 'meter_name' not in data:
#       #       print("Error: 'meter_id' or 'meter_name' is missing from the data.")
#       #       return
#       if 'run_status' in data:
#           val = (
#               data['id'],
#               data['name'],
#               data['run_status'],
#               data['trip_status'],
#               timestamp,
#               data['DP_status'],
#               data['actual_status'],
#               data['auto']
#           )
#       # else:
#       #     val = (
#       #         data['item_id'],
#       #         data['item_name'],
#       #         data['parameters']['RunStatus'],
#       #         data['parameters']['TripStatus'],
#       #         timestamp,
#       #         data['parameters']['DPStatus'],
#       #         data['parameters']['ActualStatus']
#       #     )
#       # print("valuessss==>",val)
#       # val = (data["meter_id"],data["meter_name"],data["total_watts"],data["power_factor"],data["VLL_average"],data["VLN_average"],data["avg_ampere"],data["kwh"],timestamp)
#       mycursor.execute(sql, val)
#       mydb.commit()
#       print(mycursor.rowcount, "record inserted locally.")
#       mycursor.close()
#       mydb = None
#     except:
#       print("Error while inserting data to the database")      
#     finally:
#     # Close cursor
#       if mycursor is not None:
#           mycursor.close()
#       # Close connection
#       if mydb is not None and mydb.is_connected():
#           mydb.close()


# def insert_dieselpump_fuel_record(data):
#     print("data back up fuel==>",data)
#     print("Inside insert_backup_dg_record ")
#     mydb = None
#     mycursor = None

#     try:
#         mydb = mysql.connector.connect(
#             host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
#             user="claypot_db_user",
#             password="Claypot#2202$",
#             database="centaurus_db"
#         )

#         mycursor = mydb.cursor()

#         fuel_level_rounded = round(data["parameters"]["diesellevel"], 2)
#         timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
#         dt, tm = timestamp.split(" ")

#         sql = """
#             INSERT INTO centaurusDieselpumpFuel (id, fuelLevel, dt, tm, dttm)
#             VALUES (%s, %s, %s, %s, %s)
#         """
#         val = (data["item_id"], fuel_level_rounded, dt, tm, timestamp)

#         mycursor.execute(sql, val)
#         mydb.commit()
#         print(mycursor.rowcount, "backup record inserted.")
#         return True

#     except Exception as e:
#         print("Error while inserting backup data:", e)
#         try:
#             local_insert_backup_dg_record(data)
#         except Exception as local_e:
#             print("Local backup insert also failed:", local_e)
#         return False

#     finally:
#         # Safe cleanup: close only if they were successfully created
#         if mycursor is not None:
#             try:
#                 mycursor.close()
#             except Exception:
#                 pass
#         if mydb is not None:
#             try:
#                 mydb.close()
#             except Exception:
#                 pass




# local_conn_params = {
#     'host': 'localhost',
#     'user': 'root',
#     'password': 'root',
#     'database': 'local_centaurus_db'
# }

# # Cloud database connection parameters
# cloud_conn_params = {
#     'host': 'claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com',
#     'user': 'claypot_db_user',
#     'password': 'Claypot#2202$',
#     'database': 'centaurus_db'
# }

# # Table names
# local_table = 'local_centaurus_water_pumps'
# cloud_table = 'centaurus_water_pumps'

# def transfer_and_delete_data(local_conn_params, cloud_conn_params, local_table, cloud_table):
#     local_conn = None
#     cloud_conn = None
#     try:
#         print("inside the transfer(((())))")
#         # Connect to the local database
#         local_conn = mysql.connector.connect(**local_conn_params)
#         local_cursor = local_conn.cursor()

#         # Check if data exists in the local table
#         local_cursor.execute(f"SELECT COUNT(*) FROM {local_table}")
#         record_count = local_cursor.fetchone()[0]
#         print("record,===>",record_count)

#         if record_count == 0:
#             print("No data to transfer=====.")
#             return

#         # Retrieve data from the local table
#         local_cursor.execute(f"SELECT * FROM {local_table}")
#         rows = local_cursor.fetchall()



#         # Connect to the cloud database
#         cloud_conn = mysql.connector.connect(**cloud_conn_params)
#         print("cloud_conn",cloud_conn)
#         cloud_cursor = cloud_conn.cursor()

#         # Get the column names from the local table
#         column_names = [i[0] for i in local_cursor.description if i[0] != 'id']
#         columns = ', '.join(column_names)
#         placeholders = ', '.join(['%s'] * len(column_names))

#         # Insert data into the cloud table
#         sql_insert_query = f"INSERT INTO {cloud_table} ({columns}) VALUES ({placeholders})"
#         filtered_rows = [tuple(row[i] for i in range(len(row)) if local_cursor.description[i][0] != 'id')for row in rows]
#         # print("filtered_row==00==>",filtered_rows)
#         cloud_cursor.executemany(sql_insert_query, filtered_rows)
#         cloud_conn.commit()
#         print(f"{cloud_cursor.rowcount} records inserted into cloud database.")

#         # # Delete data from the local table
#         local_cursor.execute(f"DELETE FROM {local_table}")
#         local_conn.commit()
#         print(f"All records deleted from local table '{local_table}'.")

#     except mysql.connector.Error as error:
#         print("Error:", error)
#     finally:
#         if local_conn and local_conn.is_connected():
#             local_cursor.close()
#             local_conn.close()
#         if cloud_conn and cloud_conn.is_connected():
#             cloud_cursor.close()
#             cloud_conn.close()


# def insert_pump_trip_alert(msg, level):
#     mydb = None
#     mycursor = None

#     try:
#         mydb = mysql.connector.connect(
#             host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
#             user="claypot_db_user",
#             password="Claypot#2202$",
#             database="centaurus_db"
#         )

#         mycursor = mydb.cursor()
#         timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

#         sql = "INSERT INTO centaurus_alerts (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
#         val = (timestamp, level, msg, 0)
#         mycursor.execute(sql, val)
#         mydb.commit()

#         alert_id = mycursor.lastrowid
#         print(f"{mycursor.rowcount} alert record inserted with ID {alert_id}.")
#         return alert_id

#     except Exception as e:
#         print("❌ Error while inserting data to the alert table:", e)
#         return None

#     finally:
#         if mycursor is not None:
#             try:
#                 mycursor.close()
#             except Exception:
#                 pass
#         if mydb is not None and mydb.is_connected():
#             try:
#                 mydb.close()
#             except Exception:
#                 pass