import requests
import time
import gvl
import json

TEMPERATURE_RECIEPT_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/receive-temperature-data"
ZONE_DATA_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-zone-data"
PARAM_DATA_SEND_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-param-data"




def get_zone_data():
    print(f'client ID :  {gvl.client_id}')
    print(f'Location ID :  {gvl.location_id}')
    print(f'Zone ID : {gvl.zone_id}')
    print('')
    print("Connecting to AWS for zone data...")
    print('')
    data_json = {"client_id" : gvl.client_id,"location_id" : gvl.location_id,"zone_id" : gvl.zone_id}
    # sending post request 
    r = requests.post(url = ZONE_DATA_URL, json = data_json,verify=False)
    data = r.json()

    print("...reply recieved from AWS server")
    print('')
    if(not 'dataAvailable' in data or not data['dataAvailable']):
        print('No data is available from the AWS server')
        return False

    #setting zone name and controller details
    gvl.zone_name = data['data']['zone_name']
    gvl.controller_net_id = data['data']['controller_address']
    # gvl.controller_net_id = '5.103.234.86.1.1'
    gvl.controller_port = data['data']['controller_port']
    print('')
    print(f'Zone Name : {gvl.zone_name}')
    print(f'Controller AMS NET ID : {gvl.controller_net_id}')
    print(f'Controller Port : {gvl.controller_port}')
    print('')

    if(not 'mqttData' in data['data']):
        print('MQTT Data not available from AWS. Cannot continue without MQTT')
        return False
    else:
        print('Setting MQTT Data...')
        gvl.mqtt_broker_details = data['data']['mqttData']

    
    if(not 'parameter_list' in data['data']):
        print('Devices and Parameters data (parameter_map) is not available from AWS. Cannot continue without device data')
        return False
    else:
        print('Setting Device and Parameter data...')
        gvl.parameter_list = data['data']['parameter_list']

        # print(gvl.parameter_list)
    
    return True

    # print(data)
def sendBluAlertforDomestic(description):
    print("Sending alert to Blu App...")
    print("descccc==",description)
    sendData = {
        "owntype": "O",
        "building": "Centaurus",
        "wing": "",
        "unitno": "000",
        "name": "Octopus",
        "mobile": "0000000000",
        "email": "octopus-alerts@octopusio.io",
        "category_id": 291,
        "description": description,
        "authkey": "038692fa-25dd-11ee-be56-0242ac120002"
    }

    try:
        response = requests.post(
            "https://pay.bluapps.in/api/addnewsr.php",
            headers={"Content-Type": "application/json"},
            data=json.dumps(sendData),
            timeout=10
        )
        print("Raw Blu App response:", response.text)

        return response.json()  # parse and return JSON

    except requests.RequestException as err:
        print("Error sending alert to Blu App:", err)
        return None

    except json.JSONDecodeError:
        print("Invalid JSON received from Blu App.")
        return None

def sendBluAlertforFlushing(description):
    print("Sending alert to Blu App...")

    sendData = {
        "owntype": "O",
        "building": "Centaurus",
        "wing": "",
        "unitno": "000",
        "name": "Octopus",
        "mobile": "0000000000",
        "email": "octopus-alerts@octopusio.io",
        "category_id": 292,
        "description": description,
        "authkey": "038692fa-25dd-11ee-be56-0242ac120002"
    }

    try:
        response = requests.post(
            "https://pay.bluapps.in/api/addnewsr.php",
            headers={"Content-Type": "application/json"},
            data=json.dumps(sendData),
            timeout=10
        )
        print("Raw Blu App response:", response.text)

        return response.json()  # parse and return JSON

    except requests.RequestException as err:
        print("Error sending alert to Blu App:", err)
        return None

    except json.JSONDecodeError:
        print("Invalid JSON received from Blu App.")
        return None



def send_param_data(param_id,param_value):
    print(f'sending data to aws...({param_id},{param_value})')
    data_json = {"param_id" : param_id, "param_value" : param_value}
    r = requests.post(url = PARAM_DATA_SEND_URL, json = data_json,headers={'Connection':'close'})

def send_device_type_data(json):
    print(f'sending data for all devices of a paticular device type to aws...')
    print(json)

# def sendMail(subject,body,recipients):
#     data = '{"quantumEmailAlert" : true,"username":"' + gvl.email_details["username"] + '","password" : "' + gvl.email_details["password"] + '","emailSubject" : "' + subject + '","emailBody" : "' + body + '","recipients" : "' + recipients + '"}'
#     print("send mail called")
#     try:
#         # print( gvl.email_details["username"] )
#         # print(gvl.email_details["password"])
#         # print("body",body)
#         print("recipient",recipients)
#         x=requests.post(gvl.email_details["url"],data=data)

#     except:
#         print("Error while sending email")
#############################################################
def sendMail(subject, body, recipients):
    data = {
        "quantumEmailAlert": True,
        "username": gvl.email_details["username"],
        "password": gvl.email_details["password"],
        "emailSubject": subject,
        "emailBody": body,
        "recipients": recipients
    }
    try:
        response = requests.post(gvl.email_details["url"], json=data)
        response.raise_for_status()  # Raise an error for bad HTTP status
        print("Email sent successfully.")
    except requests.RequestException as e:
        print(f"Error while sending email: {e}")
##################################################
# def sendMail(subject, body, recipients):
#     data = {
#         "quantumEmailAlert": True,
#         "username": gvl.email_details["username"],
#         "password": gvl.email_details["password"],
#         "emailSubject": subject,
#         "emailBody": body,
#         "recipients": recipients
#     }
    
#     print("send mail called")
#     try:
#         # print(gvl.email_details["username"])
#         # print(gvl.email_details["password"])
#         # print("body", body)
#         print("recipient", recipients)
#         x = requests.post(gvl.email_details["url"], json=data, headers={'Content-Type': 'application/json'})
#         print("mail sent successfully!!")

#     except Exception as e:
#         print("Error while sending email:", e)
    