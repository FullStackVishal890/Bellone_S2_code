import json
import pyads
import os
client_id = 15
location_id=7
zone_id=11
zone_name=''

#controller_net_id="5.103.235.210.1.1"
controller_port = 851 # use 801 for tc2, use 851 for tc3
plc_val_prefix = '.' # use . for tc2, use .GVL for tc3

# mqtt_broker_details = {
#     'server_url' : 'mqtt://fortuitous-optician.cloudmqtt.com',
#     'user' : 'geopcxoy',
#     'pass' : 'osn07Rx4Eu-C',
#     'port' : 1883,
#     'ssl_port' : 8883,
#     'websockets_port' : 443
# }

# Current project directory
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Parent directory where config.json is located
PARENT_DIR = os.path.dirname(PROJECT_DIR)

# External config.json path
CONFIG_JSON_PATH = os.path.join(PARENT_DIR, "config.json")


# Load configuration
with open(CONFIG_JSON_PATH, "r") as file:
    config = json.load(file)


# ============================================================
# MQTT CONFIGURATION
# ============================================================

mqtt_broker_details = config["mqtt"]

print("✅ MQTT configuration loaded successfully")

email_details = {
    'url' : 'https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/device_update_status',
    'username' : 'quantum_email_alerts_username',
    'password' : 'pwd_email_alerts_user'
}
sendMqttData = True

parameter_list = [
    {
        "device_type" : "pumps",
        "mqtt_topic" : "bellonapumps",
        "table" : "bellona_water_pumps",
        "frequency" : 3600,
        "counter" : 0,
        "controllers" : [
            {
                "controller_name": "LIFT-AND-OVERHEAD-TANK-CX",
                "controller_net_id": '5.103.234.244.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                    {
                        "id" : "overheadDomestic",
                        "name" : "Overhead Domestic Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overheadDomesticTankLevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overheadDomesticTankLevelTotalCapacity",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "overheadDomesticTankLevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overheadDomesticTankLevelPercentage",
                                "columnName" : "tank_level_percentage",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "overheadDomesticTankLiters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overheadDomesticTankLiters",
                                "columnName" : "tank_level_litres",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "overheadDomesticTankTrend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overheadDomesticTankTrend",
                                "dbWrite":True,
                                
                            }
                        ]
                    },
                    {
                        "id" : "overheadFlushTank",
                        "name" : "Overhead Flush Water Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overheadFlushTankLevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overheadFlushTankLevelTotalCapacity",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "overheadFlushTankLevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overheadFlushTankLevelPercentage",
                                "columnName" : "tank_level_percentage",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "overheadFlushTankLiters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overheadFlushTankLiters",
                                "columnName" : "tank_level_litres",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "overheadFlushTankTrend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overheadFlushTankTrend",
                                "dbWrite":True,
                                
                            },
                        ]
                    },
                    ]
                    },
            {
                "controller_name": "FIRE-FIGHTING-PUMPS-SYSTEM-CX",
                "controller_net_id": '5.132.94.203.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                    
                    {
                        "id" : "underGroundFlushTank",
                        "name" : "Underground Flush Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "underGroundFlushTankLevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundFlushTankLevelTotalCapacity",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "underGroundFlushTankLevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundFlushTankLevelPercentage",
                                "columnName" : "tank_level_percentage",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "underGroundFlushTankLiters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundFlushTankLiters",
                                "columnName" : "tank_level_litres",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "underGroundFlushTankTrend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundFlushTankTrend",
                                "dbWrite":True,
                                
                            }

                        ]
                    },
                 

                    {
                        "id" : "underGroundDomestic",
                        "name" : "Underground Domestic Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "underGroundDomesticTankLevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundDomesticTankLevelTotalCapacity",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "underGroundDomesticTankLevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundDomesticTankLevelPercentage",
                                "columnName" : "tank_level_percentage",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "underGroundDomesticTankLiters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundDomesticTankLiters",
                                "columnName" : "tank_level_litres",
                                "dbWrite":True,
                            },
                            {
                                "PLCVariableName" : "underGroundDomesticTankTrend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundDomesticTankTrend",
                                "dbWrite":True,
                              
                            }
                        ]
                    },
                    ]},
            {
                "controller_name": "WATER-TANK-LEVEL-AND-PUMPS-SYSTEM-CX",
                "controller_net_id": '5.140.131.40.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    
                    {
                        "id" : "domesticPump1",
                        "name" : "Domestic Pump 1",
                        "parameters" : [
                            {
                                "PLCVariableName" : "domesticPump1RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "domesticPump1TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "domesticPump1DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "domesticPump1ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                           
                            {
                                "PLCVariableName" : "overheadDomesticTankDataError",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "data_error",
                                "columnName" : "data_error",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            
                            {
                                "PLCVariableName" : "overheadDomesticTankCommunicationError",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "communication_error",
                                "columnName" : "communication_error",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "domesticPump2",
                        "name" : "Domestic Pump 2",
                        "parameters" : [
                            {
                                "PLCVariableName" : "domesticPump2RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "domesticPump2TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "domesticPump2DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "domesticPump2ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                              {
                                "PLCVariableName" : "underGroundDomesticTankDataError",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "data_error",
                                "columnName" : "data_error",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            
                            {
                                "PLCVariableName" : "underGroundDomesticTankCommunicationError",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "communication_error",
                                "columnName" : "communication_error",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "flushingPump1",
                        "name" : "Flushing Pump 1",
                        "parameters" : [
                            {
                                "PLCVariableName" : "flushingPump1RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "flushingPump1TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "flushingPump1DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "flushingPump1ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        
                                 {
                                "PLCVariableName" : "underGroundFlushTankDataError",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "data_error",
                                "columnName" : "data_error",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            
                            {
                                "PLCVariableName" : "underGroundFlushTankCommunicationError",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "communication_error",
                                "columnName" : "communication_error",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "flushingPump2",
                        "name" : "Flushing Pump 2",
                        "parameters" : [
                            {
                                "PLCVariableName" : "flushingPump2RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "flushingPump2TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "flushingPump2DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "flushingPump2ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                                  {
                                "PLCVariableName" : "overheadFlushTankDataError",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "data_error",
                                "columnName" : "data_error",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            
                            {
                                "PLCVariableName" : "overheadFlushTankCommunicationError",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "communication_error",
                                "columnName" : "communication_error",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },

                        ]
   
                    },
                    {
                        "id" : "DcbPump",
                        "name" : "Dcb Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "DcbPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "DcbPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "DcbPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "DcbPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },                            
                        ]
   
                    },
                   
                ]
            },#end 1st controller
            {
                "controller_name": "FIRE-FIGHTING-PUMPSSYSTEM-CX",
                "controller_net_id": '5.132.94.203.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    {
                        "id" : "sprinklerJockeyPump",
                        "name" : "Sprinkler Jockey Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "sprinklerJockeyPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "sprinklerJockeyPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "sprinklerJockeyPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "sprinklerJockeyPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "sprinklerMainPump",
                        "name" : "Sprinkler Main Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "sprinklerMainPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "sprinklerMainPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "sprinklerMainPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "sprinklerMainPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "boosterPump1",
                        "name" : "Booster Pump 1",
                        "parameters" : [
                            {
                                "PLCVariableName" : "boosterPump1RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "boosterPump1TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "boosterPump1DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "boosterPump1ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "boosterPump2",
                        "name" : "Booster Pump 2",
                        "parameters" : [
                            {
                                "PLCVariableName" : "boosterPump2RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "boosterPump2TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "boosterPump2DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "boosterPump2ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
                        
   
                    },
                    {
                        "id" : "hydrantJockeyPump",
                        "name" : "Hydrant Jockey Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "hydrantJockeyPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "hydrantJockeyPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "hydrantJockeyPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "hydrantJockeyPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "hydrantMainPump",
                        "name" : "Hydrant Main Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "hydrantMainPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "hydrantMainPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "hydrantMainPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "hydrantMainPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },  
                    {
                        "id" : "dieselPump",
                        "name" : "Diesel Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "dieselPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "dieselPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "dieselPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "dieselPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },                                     
                ]
            },
            {
                "controller_name": "DIESEL-PUMP-FUEL-LEVEL-CX",
                "controller_net_id": '5.103.234.128.1.1',
                "dbWrite": True,
                "controllerObj": None,
                "items": [
                    {
                        "id": "dieselPumpFuel",
                        "name": "Diesel Pump Fuel Level",
                        "parameters": [
                            {
                                "PLCVariableName": "fuelLevel",
                                "PLCVariableDataType": pyads.PLCTYPE_REAL,
                                "MQTTVariableName": "fuelLevel",
                                "columnName": "fuelLevel",
                                "lastValue": None,
                                "dbWrite": True,
                            }
                        ]
                    }
                ]
            }
                    # Controller 2 
           
        ]
    }
        ]



pyads_datatype_map = {
    'REAL' : pyads.PLCTYPE_REAL,
    'BOOL' : pyads.PLCTYPE_BOOL
}

previous_temperature_reading = 0
temperature_difference_trigger = 0.005
fan_trigger_temperature = 30
fan_mode = 0 #0- auto,1-manual
fan_status=0