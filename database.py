import mysql.connector
from mysql.connector import Error
from datetime import datetime
import time
import gvl

import json
import os



# Get the directory where database.py is located
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Go one level up to the parent folder
PARENT_DIR = os.path.dirname(PROJECT_DIR)

# Path to external config.json
CONFIG_JSON_PATH = os.path.join(PARENT_DIR, "config.json")


# Load database configuration
with open(CONFIG_JSON_PATH, "r") as file:
    db_config = json.load(file)

# Cloud database connection parameters
cloud_conn_params = db_config["database"]

print("✅ Database configuration loaded successfully")




# ─────────────────────────────────────────────
# 🌐 Safe MySQL connection creator with retry
# ─────────────────────────────────────────────
def connect_with_retry(max_retries=3, wait_time=5, **kwargs):
    """
    Attempt to connect to MySQL with retries. Handles error 1040 (too many connections)
    and waits before retrying.
    """
    for attempt in range(max_retries):
        try:
            conn = mysql.connector.connect(**kwargs)
            return conn
        except Error as err:
            if err.errno == 1040:
                print(f"⚠️ Too many connections (1040). Waiting {wait_time}s before retrying...")
                time.sleep(wait_time)
                wait_time *= 2  # exponential backoff
            else:
                print(f"⚠️ Connection attempt {attempt+1} failed: {err}")
                time.sleep(wait_time)
                wait_time *= 2
        except Exception as e:
            print(f"❌ Unexpected connection error: {e}")
            time.sleep(wait_time)
            wait_time *= 2
    raise Exception("❌ Could not establish database connection after retries.")

# ─────────────────────────────────────────────
# 🔼 Insert main record
# ─────────────────────────────────────────────
def insert_record(data):
    print("data=-=-=-==-=", data)
    mydb, mycursor = None, None
    try:
        try:
            mydb = connect_with_retry(
                host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
                user="claypot_db_user",
                password="Claypot#2202$",
                database="bellona_db"
            )
            print("Inside connection....")
        except Exception as conn_err:
            print(f"❌ Cloud DB connection failed even after retries: {conn_err}")
            print("⚠️ Switching to local database insert.")
            local_insert_record(data)
            return  # Stop trying cloud insert after local fallback

        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        sql = """
            INSERT INTO bellona_water_pumps 
            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """

        print("sqlllll",sql)

        if 'run_status' in data:
            print("Inside runnnn")
            val = (
                data['id'], data['name'], data['run_status'], data['trip_status'],
                timestamp, data['DP_status'], data['actual_status']
            )

        else:
            val = (
                data['item_id'], data['item_name'],
                data['parameters']['RunStatus'],
                data['parameters']['TripStatus'],
                timestamp,
                data['parameters']['DPStatus'],
                data['parameters']['ActualStatus'],
            )
            print("Inside else====")
        print("Before record insertion----")
        mycursor.execute(sql, val)
        mydb.commit()
        print("✅ Record inserted successfully!")

    except Error as e:
        print(f"❌ Error while inserting data to cloud DB: {e}")
        print("⚠️ Attempting local insert as fallback.")
        try:
            local_insert_record(data)
        except Exception as local_e:
            print(f"❌ Local insert failed too: {local_e}")
    except Exception as e:
        print(f"❌ Unexpected error in insert_record: {e}")
        try:
            local_insert_record(data)
        except Exception as local_e:
            print(f"❌ Local insert failed too: {local_e}")
    finally:
        if mycursor:
            try: mycursor.close()
            except: pass
        if mydb and mydb.is_connected():
            mydb.close()

# ─────────────────────────────────────────────
def insert_blu_ticket_record(alert_id, blu_ticket_id):
    mydb, mycursor = None, None
    try:
        mydb = connect_with_retry(
            host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
            user="claypot_db_user",
            password="Claypot#2202$",
            database="bellona_db"
        )
        mycursor = mydb.cursor()
        sql = """
            INSERT INTO bellona_blu_app_ticket_record (alert_id, blu_id, resolved)
            VALUES (%s, %s, %s)
        """
        val = (alert_id, blu_ticket_id, 0)
        mycursor.execute(sql, val)
        mydb.commit()
        print(f"✅ {mycursor.rowcount} Blu ticket record inserted. "
              f"Alert ID = {alert_id}, Blu ID = {blu_ticket_id}")
        return True
    except Error as e:
        print(f"❌ Error inserting Blu ticket record: {e}")
        if e.errno == 1040:
            print("⚠️ Too many connections, skipping temporarily.")
        return False
    finally:
        if mycursor:
            try: mycursor.close()
            except: pass
        if mydb and mydb.is_connected():
            mydb.close()

# ─────────────────────────────────────────────
def local_insert_record(data):
    print("data inserting in local db=-=-=-==-=")
    mydb, mycursor = None, None
    try:
        mydb = mysql.connector.connect(
            host="localhost", user="root", password="root", database="local_bellona_db"
        )
        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        sql = """
            INSERT INTO local_bellona_water_pumps 
            (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """
        if 'run_status' in data:
            val = (
                data['id'],
                data['name'],
                data['run_status'],
                data['trip_status'],
                timestamp,
                data['DP_status'],
                data['actual_status'],
            )
        else:
            val = (
                data['item_id'],
                data['item_name'],
                data['parameters']['RunStatus'],
                data['parameters']['TripStatus'],
                timestamp,
                data['parameters']['DPStatus'],
                data['parameters']['ActualStatus']
            )
        mycursor.execute(sql, val)
        mydb.commit()
        print(f"✅ {mycursor.rowcount} record inserted locally.")
    except Exception as e:
        print(f"❌ Error inserting data to local DB: {e}")
    finally:
        if mycursor:
            try: mycursor.close()
            except: pass
        if mydb and mydb.is_connected():
            mydb.close()

# ─────────────────────────────────────────────
def get_previous_em_records():
  mydb, mycursor = None, None
  try:
      mydb = connect_with_retry(
          host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
          user="claypot_db_user",
          password="Claypot#2202$",
          database="bellona_db"
      )
      mycursor = mydb.cursor()

      readings = []
      for meter in ["em5", "em6", "em8"]:
          sql = f"SELECT kwh FROM quantum_electric_meters WHERE meter_id='{meter}' and kwh>0 ORDER BY id DESC LIMIT 1"
          mycursor.execute(sql)
          x = mycursor.fetchall()
          readings.append(x[0][0] if x else 0)
      return readings
  except Error as e:
      print(f"Error retrieving EM records: {e}")
      return [0,0,0]
  finally:
      if mycursor:
          try: mycursor.close()
          except: pass
      if mydb and mydb.is_connected():
          mydb.close()

# ─────────────────────────────────────────────
# ─────────────────────────────────────────────
local_conn_params = {
    'host': 'localhost', 'user': 'root', 'password': 'root', 'database': 'local_bellona_db'
}

local_table = 'local_bellona_water_pumps'
cloud_table = 'bellona_water_pumps'

# ─────────────────────────────────────────────
def transfer_and_delete_data(local_conn_params, cloud_conn_params, local_table, cloud_table):
    local_conn, cloud_conn = None, None
    try:
        print("Inside data transfer process...")
        local_conn = mysql.connector.connect(**local_conn_params)
        local_cursor = local_conn.cursor()
        local_cursor.execute(f"SELECT COUNT(*) FROM {local_table}")
        record_count = local_cursor.fetchone()[0]
        if record_count == 0:
            print("No data to transfer.")
            return
        local_cursor.execute(f"SELECT * FROM {local_table}")
        rows = local_cursor.fetchall()

        cloud_conn = connect_with_retry(**cloud_conn_params)
        cloud_cursor = cloud_conn.cursor()

        column_names = [i[0] for i in local_cursor.description if i[0] != 'id']
        columns = ', '.join(column_names)
        placeholders = ', '.join(['%s'] * len(column_names))
        filtered_rows = [
            tuple(row[i] for i in range(len(row)) if local_cursor.description[i][0] != 'id')
            for row in rows
        ]

        sql_insert_query = f"INSERT INTO {cloud_table} ({columns}) VALUES ({placeholders})"
        cloud_cursor.executemany(sql_insert_query, filtered_rows)
        cloud_conn.commit()
        print(f"{cloud_cursor.rowcount} records inserted to cloud.")
        local_cursor.execute(f"DELETE FROM {local_table}")
        local_conn.commit()
        print(f"All records deleted from local table '{local_table}'.")
    except Error as e:
        print(f"❌ Error during transfer: {e}")
    finally:
        try:
            if local_conn and local_conn.is_connected():
                local_cursor.close()
                local_conn.close()
            if cloud_conn and cloud_conn.is_connected():
                cloud_cursor.close()
                cloud_conn.close()
        except Exception:
            pass

# ─────────────────────────────────────────────
def insert_pump_trip_alert(msg, level):
    mydb, mycursor = None, None
    try:
        mydb = connect_with_retry(
            host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
            user="claypot_db_user",
            password="Claypot#2202$",
            database="bellona_db"
        )
        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        sql = "INSERT INTO bellona_alerts (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
        val = (timestamp, level, msg, 0)
        mycursor.execute(sql, val)
        mydb.commit()
        alert_id = mycursor.lastrowid
        print(f"✅ Alert record inserted (ID={alert_id})")
        return alert_id
    except Error as e:
        print(f"❌ Error inserting pump trip alert: {e}")
        return None
    finally:
        if mycursor:
            try: mycursor.close()
            except: pass
        if mydb and mydb.is_connected():
            mydb.close()

def insert_diesel_fuel_level(fuel_level):
    """
    Insert diesel pump fuel level into dedicated table
    """
    mydb, mycursor = None, None
    try:
        mydb = connect_with_retry(
            host="claypot-db-instance.ci3ywfy1btrn.ap-south-1.rds.amazonaws.com",
            user="claypot_db_user",
            password="Claypot#2202$",
            database="bellona_db"
        )
        mycursor = mydb.cursor()
        
        current_time = datetime.now()
        sql = """
            INSERT INTO bellona_DieselPump_storage 
            (fuelLevel, dt, tm, dttm)
            VALUES (%s, %s, %s, %s)
        """
        val = (
            fuel_level,
            current_time.strftime('%Y-%m-%d'),
            current_time.strftime('%H:%M:%S'),
            current_time.strftime('%Y-%m-%d %H:%M:%S')
        )
        mycursor.execute(sql, val)
        mydb.commit()
        print(f"✅ Diesel fuel level {fuel_level}% inserted at {current_time}")
        
    except Error as e:
        print(f"❌ Error inserting diesel fuel level: {e}")
        # Store locally if cloud fails
        local_insert_diesel_fuel_level(fuel_level)
    finally:
        if mycursor:
            try: mycursor.close()
            except: pass
        if mydb and mydb.is_connected():
            mydb.close()

def local_insert_diesel_fuel_level(fuel_level):
    """
    Store diesel fuel level locally when cloud DB is unavailable
    """
    mydb, mycursor = None, None
    try:
        mydb = mysql.connector.connect(
            host="localhost", 
            user="root", 
            password="root", 
            database="local_bellona_db"
        )
        mycursor = mydb.cursor()
        
        current_time = datetime.now()
        sql = """
            INSERT INTO local_bellona_DieselPump_storage 
            (fuelLevel, dt, tm, dttm)
            VALUES (%s, %s, %s, %s)
        """
        val = (
            fuel_level,
            current_time.strftime('%Y-%m-%d'),
            current_time.strftime('%H:%M:%S'),
            current_time.strftime('%Y-%m-%d %H:%M:%S')
        )
        mycursor.execute(sql, val)
        mydb.commit()
        print(f"✅ Diesel fuel level {fuel_level}% inserted locally")
        
    except Exception as e:
        print(f"❌ Error inserting diesel fuel level locally: {e}")
    finally:
        if mycursor:
            try: mycursor.close()
            except: pass
        if mydb and mydb.is_connected():
            mydb.close()

# Update transfer function to include diesel table
def transfer_diesel_data():
    """
    Transfer diesel fuel data from local to cloud
    """
    local_conn, cloud_conn = None, None
    try:
        local_conn = mysql.connector.connect(**local_conn_params)
        local_cursor = local_conn.cursor()
        
        # Check if local diesel table exists
        local_cursor.execute("SHOW TABLES LIKE 'local_bellona_DieselPump_storage'")
        if not local_cursor.fetchone():
            print("ℹ️ Local diesel table doesn't exist yet")
            return
            
        local_cursor.execute("SELECT COUNT(*) FROM local_bellona_DieselPump_storage")
        record_count = local_cursor.fetchone()[0]
        if record_count == 0:
            return
            
        local_cursor.execute("SELECT fuelLevel, dt, tm, dttm FROM local_bellona_DieselPump_storage")
        rows = local_cursor.fetchall()
        
        cloud_conn = connect_with_retry(**cloud_conn_params)
        cloud_cursor = cloud_conn.cursor()
        
        sql_insert = """
            INSERT INTO bellona_DieselPump_storage (fuelLevel, dt, tm, dttm)
            VALUES (%s, %s, %s, %s)
        """
        cloud_cursor.executemany(sql_insert, rows)
        cloud_conn.commit()
        print(f"✅ {cloud_cursor.rowcount} diesel fuel records transferred to cloud")
        
        local_cursor.execute("DELETE FROM local_bellona_DieselPump_storage")
        local_conn.commit()
        
    except Error as e:
        print(f"❌ Error transferring diesel data: {e}")
    finally:
        if local_conn and local_conn.is_connected():
            local_cursor.close()
            local_conn.close()
        if cloud_conn and cloud_conn.is_connected():
            cloud_cursor.close()
            cloud_conn.close()