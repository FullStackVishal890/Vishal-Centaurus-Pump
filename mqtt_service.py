import ssl
import time
import threading
import paho.mqtt.client as mqtt
import gvl
from app_logger import get_logger

logger = get_logger(__name__)

_tls_configured = False
_mqtt_retry_thread = None
_mqtt_connected = False


def handle_message(topic, payload):
    try:
        if topic == "centauruspumps-ask":
            logger.info("Request for data from client on topic '%s', payload='%s'", topic, payload)
            if payload == "send-data":
                logger.info("Triggering immediate MQTT data publish")
                gvl.sendMqttData = True
    except Exception as e:
        logger.error("Error handling MQTT message on topic '%s': %s", topic, e, exc_info=True)


def on_connect(client, userdata, flags, rc):
    global _mqtt_connected
    try:
        logger.info("MQTT connected with result code rc=%s", rc)
        if rc == 0:
            _mqtt_connected = True
            client.subscribe("centauruspumps-ask", 0)
        else:
            _mqtt_connected = False
            logger.warning("MQTT connection returned non-zero rc=%s", rc)
    except Exception as e:
        logger.error("Error in MQTT on_connect callback: %s", e, exc_info=True)


def on_disconnect(client, userdata, rc):
    global _mqtt_connected
    _mqtt_connected = False
    try:
        if rc != 0:
            logger.warning("Unexpected MQTT disconnection (rc=%s). paho loop will attempt reconnect.", rc)
        else:
            logger.info("MQTT disconnected cleanly (rc=0)")
    except Exception as e:
        logger.error("Error in MQTT on_disconnect callback: %s", e, exc_info=True)


def on_message(client, obj, msg):
    try:
        payload_str = msg.payload.decode("utf-8", errors="replace")
        handle_message(msg.topic, payload_str)
    except Exception as e:
        logger.error("Error in MQTT on_message callback: %s", e, exc_info=True)


def on_publish(client, obj, mid):
    pass


def on_subscribe(client, obj, mid, granted_qos):
    try:
        logger.info("MQTT subscribed: mid=%s, granted_qos=%s", mid, granted_qos)
    except Exception as e:
        logger.error("Error in MQTT on_subscribe callback: %s", e, exc_info=True)


def on_log(client, obj, level, string):
    logger.debug("MQTT log [%s]: %s", level, string)


mqttc = mqtt.Client()
mqttc.on_message = on_message
mqttc.on_connect = on_connect
mqttc.on_disconnect = on_disconnect
mqttc.on_publish = on_publish
mqttc.on_subscribe = on_subscribe
mqttc.reconnect_delay_set(min_delay=1, max_delay=30)


def is_configured():
    return bool(gvl.mqtt_broker_details and str(gvl.mqtt_broker_details.get("server_url", "")).strip())


def get_status():
    if not is_configured():
        return "unconfigured"
    return "connected" if _mqtt_connected else "disconnected"


def connect(max_attempts=None, retry_delay=10, stop_event=None, background=False):
    """Connect to the MQTT broker with retry and TLS/auth setup.

    When background=True, attempts an initial connection once and, if the
    broker is unreachable (e.g. no internet on site), continues retrying in
    a daemon thread so PLC polling and local SQLite buffering are never blocked.
    """
    global _tls_configured, _mqtt_retry_thread

    if not is_configured():
        logger.warning("MQTT broker details not configured; skipping MQTT connection.")
        return False

    def _try_connect_once():
        global _tls_configured
        host = str(gvl.mqtt_broker_details["server_url"]).replace("mqtt://", "").replace("mqtts://", "").strip("/")
        port = int(gvl.mqtt_broker_details.get("port") or 8883)
        if not _tls_configured:
            if gvl.mqtt_broker_details.get("user"):
                mqttc.username_pw_set(
                    gvl.mqtt_broker_details["user"],
                    gvl.mqtt_broker_details.get("pass", ""),
                )
            if port == 8883:
                mqttc.tls_set(tls_version=ssl.PROTOCOL_TLSv1_2)
            _tls_configured = True

        mqttc.connect(host, port, keepalive=60)
        mqttc.loop_start()
        logger.info("Connected to MQTT broker %s:%s", host, port)

    def _connect_loop(start_attempt=1):
        attempts = start_attempt - 1
        while True:
            if stop_event is not None and stop_event.is_set():
                return False
            attempts += 1
            try:
                _try_connect_once()
                return True
            except Exception as e:
                logger.warning("Unable to connect to MQTT (attempt %d): %s", attempts, e)
                if max_attempts is not None and attempts >= max_attempts:
                    raise RuntimeError(f"MQTT unavailable after {attempts} attempts") from e
                if stop_event is not None:
                    if stop_event.wait(retry_delay):
                        return False
                else:
                    time.sleep(retry_delay)

    if background:
        try:
            _try_connect_once()
            return True
        except Exception as e:
            logger.warning("MQTT broker unreachable at startup (%s); retrying in background so local monitoring continues.", e)
            if _mqtt_retry_thread is None or not _mqtt_retry_thread.is_alive():
                _mqtt_retry_thread = threading.Thread(
                    target=_connect_loop,
                    kwargs={"start_attempt": 2},
                    name="MQTTRetryThread",
                    daemon=True,
                )
                _mqtt_retry_thread.start()
            return False

    return _connect_loop(start_attempt=1)


def subscribe(topic):
    try:
        mqttc.subscribe(topic, 0)
        logger.info("Subscribed to MQTT topic: %s", topic)
    except Exception as e:
        logger.error("Failed to subscribe to MQTT topic '%s': %s", topic, e, exc_info=True)


def publish(topic, message):
    if not is_configured():
        logger.debug("MQTT broker not configured; skipping publish to '%s'", topic)
        return None
    try:
        info = mqttc.publish(topic, message)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.warning("MQTT publish to '%s' returned rc=%s", topic, info.rc)
        return info
    except Exception as e:
        logger.error("Failed to publish MQTT message to '%s': %s", topic, e, exc_info=True)
        return None


def disconnect():
    try:
        mqttc.loop_stop()
        mqttc.disconnect()
        logger.info("MQTT client disconnected")
    except Exception as e:
        logger.warning("Error disconnecting MQTT client: %s", e)
