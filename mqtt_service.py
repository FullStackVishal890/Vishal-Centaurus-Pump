import re
import ssl
import time
import threading
import paho.mqtt.client as mqtt
import gvl
from app_logger import get_logger

logger = get_logger(__name__)

_tls_configured = False
_loop_started = False
_mqtt_retry_thread = None
_mqtt_connected = False
_last_skip_warn_monotonic = 0.0
_SKIP_WARN_INTERVAL_SEC = 60.0
_BACKOFF_DELAYS_SEC = (5, 10, 30, 60)


def normalize_broker_endpoint(raw_url, default_port=8883):
    """Normalize mqtt.server_url by stripping scheme, spaces, slashes, and splitting embedded port."""
    cleaned = str(raw_url or "").strip()
    cleaned = re.sub(r"^(mqtts?|tcp|wss?)://", "", cleaned, flags=re.IGNORECASE)
    cleaned = cleaned.strip().strip("/")
    if "/" in cleaned:
        cleaned = cleaned.split("/", 1)[0]

    port = int(default_port or 8883)
    if ":" in cleaned and not cleaned.startswith("["):
        host_part, port_part = cleaned.rsplit(":", 1)
        if port_part.isdigit():
            port = int(port_part)
            cleaned = host_part.strip()
    return cleaned, port


def validate_mqtt_config():
    """Validate mqtt.server_url and port at startup; return (is_valid, host, port)."""
    details = getattr(gvl, "mqtt_broker_details", {}) or {}
    raw_url = details.get("server_url", "")
    raw_port = details.get("port", 8883)
    try:
        port_val = int(raw_port or 8883)
    except (TypeError, ValueError):
        logger.error("Invalid configuration key 'mqtt.port': must be an integer (got %r)", raw_port)
        return False, "", 8883

    host, resolved_port = normalize_broker_endpoint(raw_url, port_val)
    if not host or any(ch.isspace() for ch in host) or not (1 <= resolved_port <= 65535):
        logger.error(
            "Invalid or missing configuration key 'mqtt.server_url': %r (port=%s). Check config.json.",
            raw_url,
            resolved_port,
        )
        return False, "", resolved_port
    return True, host, resolved_port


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
    """Handle MQTT broker connection and restore topic subscriptions."""
    global _mqtt_connected
    try:
        if rc == 0:
            _mqtt_connected = True
            client.subscribe("centauruspumps-ask", 0)
            logger.info("MQTT connected (rc=0) and subscribed to 'centauruspumps-ask'", extra={"status_color": "green"})
        else:
            _mqtt_connected = False
            logger.warning("MQTT connection returned non-zero rc=%s", rc)
    except Exception as e:
        logger.error("Error in MQTT on_connect callback: %s", e, exc_info=True)


def on_disconnect(client, userdata, rc):
    """Handle MQTT disconnection and mark client disconnected."""
    global _mqtt_connected
    _mqtt_connected = False
    try:
        if rc != 0:
            logger.warning("Unexpected MQTT disconnection (rc=%s). Reconnecting in background.", rc)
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


# Use paho-mqtt v1 callback signature explicitly for paho-mqtt 2.x compatibility
if hasattr(mqtt, "CallbackAPIVersion"):
    mqttc = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
else:
    mqttc = mqtt.Client()
mqttc.on_message = on_message
mqttc.on_connect = on_connect
mqttc.on_disconnect = on_disconnect
mqttc.on_publish = on_publish
mqttc.on_subscribe = on_subscribe
mqttc.reconnect_delay_set(min_delay=5, max_delay=60)


def is_configured():
    valid, _, _ = validate_mqtt_config() if _mqtt_connected else _quick_is_configured()
    return valid


def _quick_is_configured():
    details = getattr(gvl, "mqtt_broker_details", {}) or {}
    host, port = normalize_broker_endpoint(details.get("server_url", ""), details.get("port", 8883))
    return bool(host and not any(ch.isspace() for ch in host) and 1 <= port <= 65535), host, port


def is_connected():
    """Return True only when MQTT client is actively connected to broker."""
    return bool(_mqtt_connected)


def get_status():
    configured, _, _ = _quick_is_configured()
    if not configured:
        return "unconfigured"
    return "connected" if _mqtt_connected else "disconnected"


def connect(max_attempts=None, retry_delay=None, stop_event=None, background=False):
    """Connect to the MQTT broker with URL normalization, TLS/auth setup, and exponential backoff.

    When background=True, attempts an initial connection once and, if the
    broker is unreachable (e.g. DNS failure or no internet), continues retrying
    in a daemon thread (5s -> 10s -> 30s -> 60s max) without blocking PLC/SQLite.
    """
    global _tls_configured, _loop_started, _mqtt_retry_thread

    valid, host, port = validate_mqtt_config()
    if not valid:
        logger.warning("MQTT broker config invalid or missing; skipping MQTT connection (local monitoring continues).")
        return False

    def _try_connect_once():
        global _tls_configured, _loop_started
        valid_now, host_now, port_now = validate_mqtt_config()
        if not valid_now:
            raise ValueError("Invalid mqtt.server_url configuration")
        if not _tls_configured:
            if gvl.mqtt_broker_details.get("user"):
                mqttc.username_pw_set(
                    gvl.mqtt_broker_details["user"],
                    gvl.mqtt_broker_details.get("pass", ""),
                )
            if port_now == 8883:
                mqttc.tls_set(tls_version=ssl.PROTOCOL_TLSv1_2)
            _tls_configured = True

        mqttc.connect(host_now, port_now, keepalive=60)
        if not _loop_started:
            mqttc.loop_start()
            _loop_started = True
        logger.info("Initiated connection to MQTT broker %s:%s", host_now, port_now)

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
                delay = retry_delay if retry_delay is not None else _BACKOFF_DELAYS_SEC[min(attempts - 1, len(_BACKOFF_DELAYS_SEC) - 1)]
                logger.warning("Unable to connect to MQTT (attempt %d, next retry in %ds): %s", attempts, delay, e)
                if max_attempts is not None and attempts >= max_attempts:
                    raise RuntimeError(f"MQTT unavailable after {attempts} attempts") from e
                if stop_event is not None:
                    if stop_event.wait(delay):
                        return False
                else:
                    time.sleep(delay)

    if background:
        try:
            _try_connect_once()
            return True
        except Exception as e:
            logger.warning("MQTT broker unreachable at startup (%s); retrying in background (5s->10s->30s->60s).", e)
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
    if not _mqtt_connected:
        logger.warning("MQTT disconnected; skipping subscribe to '%s'", topic)
        return
    try:
        mqttc.subscribe(topic, 0)
        logger.info("Subscribed to MQTT topic: %s", topic)
    except Exception as e:
        logger.error("Failed to subscribe to MQTT topic '%s': %s", topic, e, exc_info=True)


def publish(topic, message):
    """Publish a message only when connected; rate-limit skip warnings to once per minute."""
    global _last_skip_warn_monotonic
    configured, _, _ = _quick_is_configured()
    if not configured:
        logger.debug("MQTT broker not configured; skipping publish to '%s'", topic)
        return None
    if not _mqtt_connected:
        now_mono = time.monotonic()
        if (now_mono - _last_skip_warn_monotonic) >= _SKIP_WARN_INTERVAL_SEC:
            _last_skip_warn_monotonic = now_mono
            logger.warning("MQTT disconnected; skipping publish to '%s' (warning rate-limited to 1/min).", topic)
        return None
    try:
        info = mqttc.publish(topic, message)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.warning("MQTT publish to '%s' failed with rc=%s", topic, info.rc)
            return None
        return info
    except Exception as e:
        logger.error("Failed to publish MQTT message to '%s': %s", topic, e, exc_info=True)
        return None


def disconnect():
    global _mqtt_connected, _loop_started
    _mqtt_connected = False
    try:
        if _loop_started:
            mqttc.loop_stop()
            _loop_started = False
        mqttc.disconnect()
        logger.info("MQTT client disconnected")
    except Exception as e:
        logger.warning("Error disconnecting MQTT client: %s", e)
