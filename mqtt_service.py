import paho.mqtt.client as mqtt
import os, urllib.parse as urlparse
import time
import json
import gvl
import plc
import ssl

def handle_message(topic,payload):
    if(topic == "centauruspumps-ask"):
        print("request for data from client....")
        print("payload==",payload)
        if(payload=='send-data'):
            print("Inside Payload")
            gvl.sendMqttData = True

# Define event callbacks
def on_connect(client, userdata, flags, rc):
    print("rc: " + str(rc))
    mqttc.subscribe("centauruspumps-ask",0)
    # mqttc.subscribe("octopus-fan-command", 0)
    
def on_disconnect(client, userdata, rc):
    print("disconnected...")
    connect()

def on_message(client, obj, msg):
    # print(msg.topic + " " + str(msg.qos) + " " + str(msg.payload))
    
    handle_message(msg.topic,msg.payload.decode('utf-8'))


def on_publish(client, obj, mid):
    # print("publish------mid: " + str(mid))
    pass
    

def on_subscribe(client, obj, mid, granted_qos):
    print("Subscribed: " + str(mid) + " " + str(granted_qos))
    print("subscribe")

def on_log(client, obj, level, string):
    print(string)



mqttc = mqtt.Client()
# Assign event callbacks
mqttc.on_message = on_message
mqttc.on_connect = on_connect
mqttc.on_publish = on_publish
mqttc.on_subscribe = on_subscribe
# Uncomment to enable debug messages
#mqttc.on_log = on_log

# print(mqttc.on_connect)



def connect():
    isMqttConnected = False
    while isMqttConnected == False:
        try:
            mqttc.connect(gvl.mqtt_broker_details["server_url"], gvl.mqtt_broker_details["port"])
            mqttc.username_pw_set(gvl.mqtt_broker_details["user"], gvl.mqtt_broker_details["pass"])
            mqttc.tls_set(tls_version=ssl.PROTOCOL_TLSv1_2) 

            mqttc.loop_start()
            isMqttConnected = True
        except:
            print("...unable to connect to MQTT")
            time.sleep(10)
            isMqttConnected = False  

# topic = url.path[1:] or 'octopus'


def subscribe(topic):
    # Start subscribe, with QoS level 0
    mqttc.subscribe(topic, 0)
    

def publish(topic,message):
    # Publish a message
    # print(message)
    
    mqttc.publish(topic, message)
    # print("mqtt published---",message)





# Continue the network loop, exit when an error occurs
# rc = 0
# while rc == 0:
#     rc = mqttc.loop()
# print("rc: " + str(rc))