from xmlrpc.client import TRANSPORT_ERROR
import pyads
import threading
# import local_db as db
# import web_service as ws
import mqtt_service as mqtt
import json
import gvl
import plc
import random
import web_service as ws
import requests
import database as db
from datetime import datetime
import time
# import local_to_aws_data_sync as syncer

import sys, os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'telegram'))
# print(sys.path)
try:
    print("will try to import telegram")
    import telegram_send_message
    print("telegram imported and connected")
except Exception as e:
    print("Telegram Exception:")
    print(e)
    print("telegram exception ended")



web_send_counter=300
web_send_threshold = 300
dbWritten = False

# dbAQILastWriteYear = None
# dbAQILastWriteMonth = None
# dbAQILastWriteDay = None
# dbAQILastWriteHour = None
# dbAQILastWriteMinute = None
check_plc_connection = None
connection_lost_mailsend = False
previous_tripstatus = None
def data_retrieval_repeater():
    global dbWritten
    global web_send_counter
    global web_send_threshold
    global check_plc_connection
    global connection_lost_mailsend
 

    while True:
        dt = datetime.now()
        current_time = datetime.now()
        formatted_time = current_time.strftime("%a, %d %B %Y")
        formatted_hr_min = current_time.strftime("%I:%M %p")
        # print(web_send_counter)
        
        complete_database_set = []
        field_list = []
        value_list = []

        mqtt_obj = {"device_type" : gvl.parameter_list[0]["device_type"],"items" : []}

        for device_type in gvl.parameter_list:
            data_sendable = {
                "device_type" : device_type["device_type"],
                "data" : {}
                }


            complete_database_data = []
            # aqi_complete_database_data = []
            try:

                plc_connection_tank_level_overhead = pyads.Connection('5.140.131.40.1.1', gvl.controller_port)
                plc_connection_tank_level_overhead.open()
                plc_connection_tank_level_underground = pyads.Connection('5.132.94.203.1.1', gvl.controller_port)
                plc_connection_tank_level_underground.open()
                check_plc_connection = True
                connection_lost_mailsend = False
            except:
                print("error in tank plc connection ----")
                check_plc_connection = False

            if  check_plc_connection == False and connection_lost_mailsend == False:
                subject = "Pump plc connection lost"
                email_message = f"<html><body>"
                # email_message += f"<h2 style='color:darkgreen'>Bellona Pump</h2>"
                email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
                email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
                email_message += f"<th colspan='3'>Pump communication status</th>"
                email_message += f"</tr>"
                email_message += f"<tr><td style='background-color:orange;color:#fff'><b>Octopus pump automation system has encountered a PLC error."
                email_message += f"<br> please contact claypot personnel to investigate the issue.</b></td></tr>"
                email_message += f"</table>"
                email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
                email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
                email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
                email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
                email_message += f"</body></html>"

                # subject = "Bellona pump trip alert"
                email_body = email_message
                recipients = "gautam@claypot.in"
                
                ws.sendMail(subject, email_body, recipients)
                # telegram_message = f"{dynamic_content}"
                telegram_message = f"Octopus pump automation system has encountered a sensor error in {tank}."
                telegram_message += f"\n\nPlease operate the domestic and flushing water pump in manual mode."
                telegram_message += f"Also, please contact claypot personnel to investigate the issue."
                telegramImg = 'pump.jpg'
                telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")
                connection_lost_mailsend = True

            for controller in gvl.parameter_list[0]["controllers"]:
            

                    # print("==========>",controller['controller_net_id'])
                    # print("Port ======",gvl.controller_port)
                    plcObj = pyads.Connection(controller["controller_net_id"], gvl.controller_port)
                    plcObj.open()
                    

                
                    for item in controller['items']:
                        item_table_data = {"pump_id" : item["id"],"pump_name" : item["name"]}
                        hasPumpTripStatusChanged = False
                        hasPumpRunStatusChanged = False
       ##################   
                        mqtt_item_data = {"item_id" : item["id"], "item_name" : item["name"], "parameters" : {}}
                        item_table_data = {"id" : item["id"],"name" : item["name"]}
                        field_list = []
                        value_list = []

                        for param in item['parameters']:
                            try:
                                # x = param["default_value"]
                                x = plcObj.read_by_name("GVL."+param["PLCVariableName"], param["PLCVariableDataType"])
                                # print("x:==>", x) 
                                parameter_data = {param["MQTTVariableName"]: x}
                                # print("1st x ---->",x)
                                
                                mqtt_item_data['parameters'][param["MQTTVariableName"]] = x 

                                # print("2nd x -->",param["columnName"])
                                if("columnName" in param and param["columnName"] == "data_error"):
                                    if(x != param['lastValue'] and param['lastValue'] != None):
                                        gvl.sendMqttData = True
                                        print("inside lastvalue if")
                                        rStatus = ''
                                        rStatusbody= ""
                                        subject = "Pump Automation System Error(Sensor)"
                                        if param["PLCVariableName"] == "underGroundDomesticTankDataError":
                                            tank = "Underground Domestic Tank"
                                        elif  param["PLCVariableName"] == "overheadDomesticTankDataError":
                                            tank = "Over Head Domestic Tank"
                                        elif  param["PLCVariableName"] == "underGroundFlushTankDataError":
                                            tank = "Underground Flush Tank"
                                        elif  param["PLCVariableName"] == "overheadFlushTankDataError":
                                            tank = "Overhead Flush Tank"
                                        if(x == True):
                                            # subject = "Pump Automation System Error(Sensor)"
                                            rStatus = 'lost communication'
                                            rStatusbody += f" lost communication @ {formatted_hr_min}"
                                            print("rStatsus--",rStatus )
                                            db.insert_pump_trip_alert(f"{item['name']} communication lost", 1)
                                            mqtt.publish("bellona_alerts", "new-alert-notification")  
                                            email_message = f"<html><body>"
                                            # email_message += f"<h2 style='color:darkgreen'>Bellona Pump</h2>"
                                            email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
                                            email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
                                            email_message += f"<th colspan='3'>Pump communication status</th>"
                                            email_message += f"</tr>"
                                            email_message += f"<tr><td style='background-color:orange;color:#fff'><b>Octopus pump automation system has encountered a sensor error with {tank}"
                                            email_message += f"<br> Please operate the domestic and flushing water pump in manual mode."
                                            email_message += f"<br> Also, please contact claypot personnel to investigate the issue.</b></td></tr>"
                                            email_message += f"</table>"
                                            email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
                                            email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
                                            email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
                                            email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
                                            email_message += f"</body></html>"

                                            # subject = "Bellona pump trip alert"
                                            email_body = email_message
                                            recipients = "gautam@claypot.in"
                                            
                                            ws.sendMail(subject, email_body, recipients)
                                            # telegram_message = f"{dynamic_content}"
                                            telegram_message = f"Octopus pump automation system has encountered a sensor error in {tank}."
                                            telegram_message += f"\n\nPlease operate the domestic and flushing water pump in manual mode."
                                            telegram_message += f"Also, please contact claypot personnel to investigate the issue."
                                            telegramImg = 'pump.jpg'
                                            telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")
                                    param['lastValue'] = x
                                #################################################################################
                                if("columnName" in param and param["columnName"] == "communication_error"):
                                    
                                    
                                    if(x != param['lastValue'] and param['lastValue'] != None):
                                        gvl.sendMqttData = True
                                        if param["PLCVariableName"] == "underGroundDomesticTankCommunicationError" and param["columnName"] == "communication_error":
                                            tank ="Underground Domestic Tank"
                                        elif  param["PLCVariableName"] == "overheadDomesticTankCommunicationError" and param["columnName"] == "communication_error":
                                            tank = "Over Head Domestic Tank"
                                        elif  param["PLCVariableName"] == "underGroundFlushTankCommunicationError" and param["columnName"] == "communication_error":
                                            tank = "Underground Flush Tank"
                                        elif  param["PLCVariableName"] == "overheadFlushTankCommunicationError" and param["columnName"] == "communication_error":
                                            tank = "Overhead Flush Tank"
                                        print("inside lastvalue if")
                                        rStatus = ''
                                        rStatusbody= ""
                                     
                                        subject ="Pump Automation System Error(Communication)"
                                        if(x == True):
                                            # subject = "Pump Automation System Error(Communication)"
                                            rStatus = 'lost communication'
                                            rStatusbody += f" lost communication @ {formatted_hr_min}"
                                            print("rStatsus--",rStatus )
                                            db.insert_pump_trip_alert(f"{item['name']} communication lost", 1)
                                        # else:  
                                        #     subject = "Bellona pump communication established"
                                        #     rStatus = 'Trip status reverted.'
                                        #     rStatusbody += f" communication has been established and working to normal status @ {formatted_hr_min} "
                                        #     db.insert_pump_trip_alert(f"{item['name']} trip status has been reset", 3)
                                                   
                                            dynamic_content = f"{item['name']} {rStatusbody} on {formatted_time}"
                                            print("dynamic-=->",dynamic_content)
                                            mqtt.publish("bellona_alerts", "new-alert-notification")  
                                            email_message = f"<html><body>"
                                            # email_message += f"<h2 style='color:darkgreen'>Bellona Pump</h2>"
                                            email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
                                            email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
                                            email_message += f"<th colspan='3'>Pump communication status</th>"
                                            email_message += f"</tr>"
                                            email_message += f"<tr><td style='background-color:orange;color:#fff'><b>Octopus pump automation system has encountered a communication error with {tank}."
                                            email_message += f"<br> Please operate the domestic and flushing water pump in manual mode."
                                            email_message += f"<br> Also, please contact claypot personnel to investigate the issue.</b></td></tr>"
                                            email_message += f"</table>"
                                            email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
                                            email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
                                            email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
                                            email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
                                            email_message += f"</body></html>"

                                            # subject = "Bellona pump trip alert"
                                            email_body = email_message
                                            recipients = "gautam@claypot.in"
                                            
                                            ws.sendMail(subject, email_body, recipients)
                                            telegram_message = f"Octopus pump automation system has encountered a communication error with {tank}."
                                            telegram_message += f"\n\nPlease operate the domestic and flushing water pump in manual mode."
                                            telegram_message += f"Also, please contact claypot personnel to investigate the issue"

                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'
                                            telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")
                                    param['lastValue'] = x
                                #########################################################################
                                if("columnName" in param and param["columnName"] == "trip_status"):
                                    # print("inside column if")
                                    # print("--",param['lastValue'])
                                    # print("x==>",x,"--->",param['lastValue'])
                                    
                                    if(x != param['lastValue'] and param['lastValue'] != None):
                                        gvl.sendMqttData = True
                                        print("inside lastvalue if")
                                        rStatus = ''
                                        rStatusbody= ""
                                        
                                        if(x == True):

                                            subject = "Bellona pump trip alert"
                                            rStatus = 'has tripped'
                                            # 
                                            # rStatusbody += f" has tripped @ {formatted_hr_min}"
                                            print("rStatsus--",rStatus )
                                            try:
                                                print("in blue app try")    
                                                description = f"{item['name']} has tripped"
                                                print("itemname--",{item['name']})
                                                if "Domestic" in item['name']:
                                                    print("desc==",description)
                                                    bluAppResponse = ws.sendBluAlertforDomestic(description)
                                                if "flush" in item['name']:
                                                    
                                                    print(">>>>>>>==>,in flushing") 
                                                    bluAppResponse = ws.sendBluAlertforFlushing(description)   
                                                print("Blu App response:", bluAppResponse)
                                                ticket_id = bluAppResponse.get("data", {}).get("id", "N/A") if bluAppResponse else "N/A"
                                                print("ticket_id====>",ticket_id)
                                            except Exception as e:
                                                print("Error calling Blu App (Filter Error):", e)
                                                bluAppResponse = None
                                                ticket_id = "N/A"
                                            alert_id = db.insert_pump_trip_alert(f"{item['name']} has tripped. Blu App ticket raised. Ticket ID: {ticket_id}", 1)
                                            rStatusbody += f" has tripped @ {formatted_hr_min} with Ticket ID: {ticket_id}"
                                            print("alert_id==>,",alert_id) 
                                            # if alert_id:
                                                
                                            #     db.insert_blu_ticket_record(alert_id, ticket_id)
                                            
                                            
                                        else:  
                                            subject = "Bellona pump trip reverted"
                                            rStatus = 'Trip status reverted.'
                                            rStatusbody += f" which had tripped before has been reverted to normal status @ {formatted_hr_min} "
                                            db.insert_pump_trip_alert(f"{item['name']} trip status has been reset", 3)
                                        
                                        mqtt.publish("bellona_alerts", "new-alert-notification")    
                                        print("rStatsus",rStatus )
                                        # ws.sendMail()
                                        dynamic_content = f"{item['name']} {rStatusbody} on {formatted_time}"
                                        print("dynamic-=->",dynamic_content)
                                        email_message = f"<html><body>"
                                        # email_message += f"<h2 style='color:darkgreen'>Bellona Pump</h2>"
                                        email_message += f"<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
                                        email_message += f"<tr style='background-color:black;color:#fff' class='tableheader'>"
                                        email_message += f"<th colspan='3'>Pump  trip alert</th>"
                                        email_message += f"</tr>"
                                        email_message += f"<tr><td style='background-color:orange;color:#fff'><b>{dynamic_content}</b></td></tr>"
                                        email_message += f"</table>"
                                        email_message += f"<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
                                        email_message += f"&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
                                        email_message += f"<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
                                        email_message += f"<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
                                        email_message += f"</body></html>"

                                        # subject = "Bellona pump trip alert"
                                        email_body = email_message
                                        recipients = "pratikyadav6895@gmail.com,gautam@claypot.in, chauhan@claypot.in, nambiar.abhilash@proton.me,tech-assist@claypot.in, sujata@claypot.in, yogesh@claypot.in, assurance@claypot.in, nilesh@claypot.in, vishal@claypot.in"
                                        
                                        ws.sendMail(subject, email_body, recipients)
                                        # mailContent = "<html><body>"
                                        # mailContent += "<br/><br/>"
                                        # mailContent += f"<p>{dynamic_content}</p>"
                                        # mailContent += "<br/><br/>"
                                        # mailContent += '<img id="kidsImg" style="width:300px;height:auto;align:center;" src="https://www.octopus-automation.com/apps/eqi/images/kids.png"/>'
                                        # mailContent += "&nbsp; &nbsp;"
                                        # mailContent += '<img id="logoImg" src="https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png" style="width:150px;height:auto;align:center;"/>'
                                        # mailContent += '<h5>"CLEANER ENVIRONMENT FOR FUTURE GENERATIONS"</h5>'
                                        # mailContent += '<span class="smallText lighText" style="font-size:.9em;color:grey;">This is an automated email from the Octopus system. Please do not reply to this email</span>'
                                        # mailContent += "</body></html>"
                                        # ws.sendMail("Bellona: " + item["name"] + " " + rStatus, dynamic_content, "pratikyadav6895@gmail.com,ruturajraut2000@gmail.com")
                                        print("sending mail")
                                        # telegramMessage = dynamic_content
                                        # telegramMessage += '\n\n<i>* This is an automated AI message by Octopus @ '
                                        # telegramMessage += f"{current_time.strftime('%a, %d %B %Y %H:%M:%S')}"
                                        # telegramMessage += ' *</i>'
                                        # telegram_send_message.send_to_telegram( telegramMessage,"pump.jpg","-1002206617641")
                                        telegram_message = f"{dynamic_content}"
                                        telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                        telegramImg = 'pump.jpg'
                                        telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")
                                        
                                        hasPumpTripStatusChanged = True
                                        

                                    param['lastValue'] = x


                                elif ("columnName" in param and param["columnName"] == "actual_status" 
                                        ):
                                    # print("inside  run column if")
                                    if(x != param['lastValue'] and param['lastValue'] != None):
                                        gvl.sendMqttData = True
                                        print("inside lastvalue if")
                                        rStatus = ''
                                        
                                        if(x == True and  "domesticPump" not in param["PLCVariableName"]
                                        and "flushingPump" not in param["PLCVariableName"]):
                                            rStatus += " switched ON"

                                            # db.insert_pump_trip_alert(f"{item["name"]} has started", 3)
                                        elif(x == False and  "domesticPump" not in param["PLCVariableName"]
                                        and "flushingPump" not in param["PLCVariableName"]):
                                            rStatus += " switched OFF"

                                        if(x == True and "domesticPump" in param["PLCVariableName"]):
                                            rStatus += " switched ON"
                                            overhead_domestic_tank_level = plc_connection_tank_level_overhead.read_by_name("GVL."+"overheadDomesticTankLevelPercentage", pyads.PLCTYPE_INT)
                                            print("overhead_domestic_tank_level==>",overhead_domestic_tank_level)
                                            underground_domestic_tank_level = plc_connection_tank_level_underground.read_by_name("GVL."+"underGroundDomesticTankLevelPercentage", pyads.PLCTYPE_INT)
                                            print("underground_domestic_tank_level==>",underground_domestic_tank_level)
                                            telegram_message = f"{item['name']} {rStatus}"
                                            telegram_message += f"\n\nOverhead domestic tank water level:- {overhead_domestic_tank_level}%"
                                            telegram_message += f"\nUnderground domestic tank water level:- {underground_domestic_tank_level}%"
                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'
                                            telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")

                                        elif(x == False and "domesticPump" in param["PLCVariableName"]):
                                            rStatus += " switched OFF"
                                            overhead_domestic_tank_level = plc_connection_tank_level_overhead.read_by_name("GVL."+"overheadDomesticTankLevelPercentage", pyads.PLCTYPE_INT)
                                            print("overhead_domestic_tank_level==>",overhead_domestic_tank_level)
                                            underground_domestic_tank_level = plc_connection_tank_level_underground.read_by_name("GVL."+"underGroundDomesticTankLevelPercentage", pyads.PLCTYPE_INT)
                                            print("underground_domestic_tank_level==>",underground_domestic_tank_level)
                                            telegram_message = f"{item['name']} {rStatus}"
                                            telegram_message += f"\n\nOverhead domestic tank water level:- {overhead_domestic_tank_level}%"
                                            telegram_message += f"\nUnderground domestic tank water level:- {underground_domestic_tank_level}%"
                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'
                                            telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")

                                        if(x == True and "flushingPump" in param["PLCVariableName"]):
                                            rStatus += " switched ON"
                                            overhead_domestic_tank_level = plc_connection_tank_level_overhead.read_by_name("GVL."+"overheadDomesticTankLevelPercentage", pyads.PLCTYPE_INT)
                                            print("overhead_domestic_tank_level==>",overhead_domestic_tank_level)
                                            underground_domestic_tank_level = plc_connection_tank_level_underground.read_by_name("GVL."+"underGroundDomesticTankLevelPercentage", pyads.PLCTYPE_INT)
                                            print("underground_domestic_tank_level==>",underground_domestic_tank_level)
                                            telegram_message = f"{item['name']} {rStatus}"
                                            telegram_message += f"\n\nOverhead domestic tank water level:- {overhead_domestic_tank_level}%"
                                            telegram_message += f"\nUnderground domestic tank water level:- {underground_domestic_tank_level}%"
                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'
                                            telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")

                                        elif(x == False and "flushingPump" in param["PLCVariableName"]):
                                            rStatus += " switched OFF"
                                            overhead_flushing_tank_level = plc_connection_tank_level_overhead.read_by_name("GVL."+"overheadFlushTankLevelPercentage", pyads.PLCTYPE_INT)
                                            print("overhead_flushing_tank_level==>",overhead_flushing_tank_level)
                                            underground_flushing_tank_level = plc_connection_tank_level_underground.read_by_name("GVL."+"underGroundFlushTankLevelPercentage", pyads.PLCTYPE_INT)
                                            print("underground_flushing_tank_level==>",underground_flushing_tank_level)
                                            telegram_message = f"{item['name']} {rStatus}"
                                            telegram_message += f"\n\nOverhead domestic tank water level:- {overhead_flushing_tank_level}%"
                                            telegram_message += f"\nUnderground domestic tank water level:- {underground_flushing_tank_level}%"
                                            telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                            telegramImg = 'pump.jpg'

                                            telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")




                                            # db.insert_pump_trip_alert(f"{item['name']} switched OFF", 3)
                                        telegram_message = f"{item['name']} {rStatus}"
                                        telegram_message += f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
                                        telegramImg = 'pump.jpg'
                                        if(x == True and  "domesticPump" not in param["PLCVariableName"]
                                        and "flushingPump" not in param["PLCVariableName"]):
                                            telegram_send_message.send_to_telegram(telegram_message, telegramImg, "-1002206617641")
                                        # print("item ==>,",item,item["id"])
                                        print("item id==>,",item["id"])
                                        print("paramet==>",)

                                        hasPumpRunStatusChanged = True
                                       

                                    param['lastValue'] = x
                                    if("columnName" in param):
                                        item_table_data[param["columnName"]] = x
                                    # print("item_id===>",item_table_data)  
                                    # print("item_actual===>",item_table_data["actual_status"])   
                                
                                if param["dbWrite"] and "columnName" in param:
                                    item_table_data[param["columnName"]] = x
                                    field_list.append(param["columnName"])
                                    value_list.append(x)
                            except Exception as e:
                                 print(f"Error reading {param['PLCVariableName']}: {e}")

                        # print("=+=+=>",mqtt_item_data)

       #########################              
                        # if "Pump" in param["PLCVariableName"] or "domesticPump" in param["PLCVariableName"] or "flushingPump" in param["PLCVariableName"]:
                        if "Pump" in item["name"]:
                            mqtt_obj["items"].append(mqtt_item_data)
                            # print("***--->",mqtt_item_data)

                        if item.get("dbWrite") :
                            complete_database_set.append(item_table_data)
                        # print("mqtttobject==>",mqtt_obj)  
                        data_sendable["data"] = mqtt_obj  
                        # hasPumpTripStatusChanged = True
                        if (hasPumpTripStatusChanged == True ):
                            db.insert_record(item_table_data)
                            print("trip status changed ==>",item_table_data)
                            hasPumpTripStatusChanged = False


                        if (hasPumpRunStatusChanged == True ):
                                print("Inside hasPumpRunStatusChanged ")
                                db.insert_record(item_table_data)
                                # print("run status changed==> data inserted in cloud")
                                actualstatus = (item_table_data['actual_status'])
                                if actualstatus:
                                    print("itemdata====>",item_table_data)
                                    pump_name = item_table_data['name']
                                    if pump_name in ["Hydrant Main Pump", "Sprinkler Main Pump", "Booster Pump 1","Booster Pump 2","Diesel Pump"]:
                                        db.insert_pump_trip_alert(f"{pump_name} has started", 1)
                                    else:
                                        db.insert_pump_trip_alert(f"{pump_name} has started", 3)
                                    # db.insert_pump_trip_alert(f"{item_table_data['name']} has started", 3)
                                    # print("insert actual status == true in alert table")
                                    # ws.sendMail("Bellona pump status - " + item["name"] , item["name"]  + " has tripped" + " at " +  time.ctime(),"pratikyadav6895@gmail.com,ruturajraut2000@gmail.com")
                                    mqtt.publish("bellona_alerts", "new-alert-notification")
                                else:
                                    #  print("itemdata====>",item_table_data)
                                     
                                     db.insert_pump_trip_alert(f"{item_table_data['name']} switched OFF", 3)
                                     print("insert actual status == False in alert table")
                                    #  ws.sendMail("Bellona pump status - " + item["name"] , item["name"]  + " has been reset" + " at " +  time.ctime(),"pratikyadav6895@gmail.com,ruturajraut2000@gmail.com")
                                     mqtt.publish("bellona_alerts", "new-alert-notification") 
                                hasPumpRunStatusChanged = False
                        complete_database_data.append(item_table_data)
                        # print("Cooomplete=-=-=-=>",item_table_data)
            # check_interne7_and_insert(data)  
            # if(dt.minute==20):
            #     if(dbWritten==False):
            #         db.transfer_and_delete_data(db.local_conn_params, db.cloud_conn_params, db.local_table, db.cloud_table)
            #         for pumps in mqtt_obj['items']: 
                            
            #             print("$$$$$====>",pumps)
            #             db.insert_record(pumps)
            #             dbWritten = True
            # else:
            #     dbWritten = False
            if(dt.minute==30):
                if(dbWritten==False):
                    db.transfer_and_delete_data(db.local_conn_params, db.cloud_conn_params, db.local_table, db.cloud_table)
                    
                    # Also transfer diesel data
                    db.transfer_diesel_data()
                    
                    for pumps in mqtt_obj['items']: 
                        print("$$$$$====>",pumps)
                        
                        # Check if this is a diesel pump fuel level record
                        if pumps.get('item_id') == 'dieselPumpFuel':
                            # Extract fuel level from parameters
                            fuel_level = pumps.get('parameters', {}).get('fuelLevel')
                            if fuel_level is not None:
                                # Store in diesel fuel table
                                db.insert_diesel_fuel_level(round(fuel_level, 2))
                        else:
                            # Regular pump record - store in main table
                            db.insert_record(pumps)
                            
                    dbWritten = True
            else:
                dbWritten = False
            # print("mqtt topic==",device_type['mqtt_topic'])
            if gvl.sendMqttData == True:
                print("sending one mqtt data")
                mqtt.publish(device_type['mqtt_topic'],json.dumps(data_sendable))
                print("mqtt==",data_sendable)
                gvl.sendMqttData = False
            # mqtt.publish(device_type['mqtt_topic'],json.dumps(data_sendable))

            
        time.sleep(1)

# if ws.get_zone_data():
plc.check_controller_availability()
mqtt.connect()
data_retrieval_repeater()
input("")

