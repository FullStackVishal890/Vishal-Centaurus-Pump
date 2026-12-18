import re
import socket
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

_mqtt_down_since_monotonic = None
_last_mqtt_reason = ""
_mqtt_down_alert_sent = False
_recovery_callback = None


def set_recovery_callback(cb):
    """Register a callback(down_seconds, host, port) invoked when MQTT recovers after an outage."""
    global _recovery_callback
    _recovery_callback = cb


def validate_mqtt_config(log_errors=True):
    """Strictly validate mqtt.server_url and mqtt.port.

    Rejects schemes (mqtt://, tcp://, etc.), spaces, embedded ports, and trailing/embedded slashes.
    Returns (is_valid, host, port, reason_or_none).
    """
    global _last_mqtt_reason
    details = getattr(gvl, "mqtt_broker_details", {}) or {}
    raw_url = details.get("server_url", "")
    raw_port = details.get("port", 8883)

    try:
        port_val = int(8883 if raw_port in (None, "") else raw_port)
    except (TypeError, ValueError):
        reason = f"invalid mqtt.port {raw_port!r} (must be an integer 1..65535)"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, "", 8883, reason

    if not (1 <= port_val <= 65535):
        reason = f"invalid mqtt.port {port_val} (must be 1..65535)"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, "", port_val, reason

    url_str = str(raw_url or "")
    if not url_str.strip():
        reason = "mqtt.server_url is missing or empty"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, "", port_val, reason

    if any(ch.isspace() for ch in url_str):
        reason = f"mqtt.server_url {url_str!r} contains spaces (remove leading/trailing/internal whitespace)"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, url_str.strip(), port_val, reason

    if re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", url_str) or "://" in url_str:
        reason = f"mqtt.server_url {url_str!r} must not include a scheme (e.g. mqtt://, tcp://); use a bare hostname"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, url_str, port_val, reason

    if "/" in url_str:
        reason = f"mqtt.server_url {url_str!r} must not contain slashes ('/')"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, url_str, port_val, reason

    if ":" in url_str and not (url_str.startswith("[") and url_str.endswith("]")):
        reason = f"mqtt.server_url {url_str!r} must not contain an embedded port (':port'); set mqtt.port instead"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, url_str, port_val, reason

    return True, url_str, port_val, None


def preflight_check(timeout=5.0):
    """Run startup MQTT preflight: validate config, resolve DNS via socket.getaddrinfo, and probe TCP port."""
    global _last_mqtt_reason
    valid, host, port, cfg_err = validate_mqtt_config(log_errors=True)
    if not valid:
        logger.error(
            "MQTT preflight FAILED | host=%r | port=%s | cause=bad config value (%s)",
            host,
            port,
            cfg_err,
        )
        return {
            "ok": False,
            "cause": "bad_config",
            "reason": cfg_err,
            "host": host,
            "port": port,
            "resolved_ips": [],
            "port_reachable": False,
        }

    try:
        addr_info = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        resolved_ips = sorted({res[4][0] for res in addr_info if res[4]})
    except socket.gaierror as e:
        reason = f"DNS getaddrinfo failed: {e}"
        _last_mqtt_reason = reason
        logger.warning(
            "MQTT preflight FAILED | host=%s | port=%s | getaddrinfo=FAILED (%s) | tcp_reachable=False | cause=DNS (hostname cannot be resolved; check mqtt.server_url or DNS/internet)",
            host,
            port,
            e,
        )
        return {
            "ok": False,
            "cause": "dns",
            "reason": reason,
            "host": host,
            "port": port,
            "resolved_ips": [],
            "port_reachable": False,
        }
    except Exception as e:
        reason = f"DNS lookup error: {e}"
        _last_mqtt_reason = reason
        logger.warning(
            "MQTT preflight FAILED | host=%s | port=%s | getaddrinfo=FAILED (%s) | tcp_reachable=False | cause=DNS",
            host,
            port,
            e,
        )
        return {
            "ok": False,
            "cause": "dns",
            "reason": reason,
            "host": host,
            "port": port,
            "resolved_ips": [],
            "port_reachable": False,
        }

    try:
        sock = socket.create_connection((host, port), timeout=timeout)
        sock.close()
        _last_mqtt_reason = ""
        logger.info(
            "MQTT preflight OK | host=%s | port=%s | resolved_ips=%s | tcp_reachable=True",
            host,
            port,
            resolved_ips,
        )
        return {
            "ok": True,
            "cause": None,
            "reason": "ok",
            "host": host,
            "port": port,
            "resolved_ips": resolved_ips,
            "port_reachable": True,
        }
    except OSError as e:
        reason = f"firewall/TCP port {port} unreachable: {e}"
        _last_mqtt_reason = reason
        logger.warning(
            "MQTT preflight FAILED | host=%s | port=%s | resolved_ips=%s | getaddrinfo=OK | tcp_reachable=False (%s) | cause=firewall or broker port unreachable",
            host,
            port,
            resolved_ips,
            e,
        )
        return {
            "ok": False,
            "cause": "firewall",
            "reason": reason,
            "host": host,
            "port": port,
            "resolved_ips": resolved_ips,
            "port_reachable": False,
        }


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
    global _mqtt_connected, _mqtt_down_since_monotonic, _last_mqtt_reason, _mqtt_down_alert_sent
    try:
        if rc == 0:
            down_secs = 0.0
            if _mqtt_down_since_monotonic is not None:
                down_secs = max(0.0, time.monotonic() - _mqtt_down_since_monotonic)
            was_alerted = _mqtt_down_alert_sent
            _mqtt_connected = True
            _mqtt_down_since_monotonic = None
            _last_mqtt_reason = ""
            _mqtt_down_alert_sent = False
            client.subscribe("centauruspumps-ask", 0)
            logger.info("MQTT connected (rc=0) and subscribed to 'centauruspumps-ask'", extra={"status_color": "green"})
            if was_alerted and _recovery_callback is not None:
                _, host, port, _ = validate_mqtt_config(log_errors=False)
                threading.Thread(
                    target=_recovery_callback,
                    args=(down_secs, host, port),
                    name="MQTTRecoveryNotify",
                    daemon=True,
                ).start()
        else:
            _mqtt_connected = False
            if _mqtt_down_since_monotonic is None:
                _mqtt_down_since_monotonic = time.monotonic()
            _last_mqtt_reason = f"broker returned rc={rc}"
            logger.warning("MQTT connection returned non-zero rc=%s", rc)
    except Exception as e:
        logger.error("Error in MQTT on_connect callback: %s", e, exc_info=True)


def on_disconnect(client, userdata, rc):
    """Handle MQTT disconnection and mark client disconnected."""
    global _mqtt_connected, _mqtt_down_since_monotonic, _last_mqtt_reason
    _mqtt_connected = False
    if _mqtt_down_since_monotonic is None:
        _mqtt_down_since_monotonic = time.monotonic()
    try:
        if rc != 0:
            _last_mqtt_reason = f"unexpected disconnect (rc={rc})"
            logger.warning("Unexpected MQTT disconnection (rc=%s). Reconnecting in background.", rc)
        else:
            _last_mqtt_reason = "disconnected cleanly"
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
    valid, _, _, _ = validate_mqtt_config(log_errors=False)
    return valid


def is_connected():
    """Return True only when MQTT client is actively connected to broker."""
    return bool(_mqtt_connected)


def get_status():
    if not is_configured():
        return "unconfigured"
    return "connected" if _mqtt_connected else "disconnected"


def get_status_with_reason():
    """Return MQTT state string including failure reason when disconnected/unconfigured."""
    if _mqtt_connected:
        return "connected"
    if not is_configured():
        return f"unconfigured ({_last_mqtt_reason})" if _last_mqtt_reason else "unconfigured"
    return f"disconnected ({_last_mqtt_reason})" if _last_mqtt_reason else "disconnected"


def get_down_seconds():
    """Return seconds MQTT has been down, or 0.0 if connected."""
    if _mqtt_connected or _mqtt_down_since_monotonic is None:
        return 0.0
    return max(0.0, time.monotonic() - _mqtt_down_since_monotonic)


def mark_down_alert_sent():
    """Record that a down alert was sent so recovery can emit a matching recovery alert."""
    global _mqtt_down_alert_sent
    _mqtt_down_alert_sent = True


def _classify_connect_error(err):
    if isinstance(err, socket.gaierror) or "getaddrinfo" in str(err).lower():
        return f"DNS: {err}"
    if isinstance(err, (TimeoutError, socket.timeout, ConnectionRefusedError, OSError)):
        return f"firewall/TCP: {err}"
    return str(err)


def connect(max_attempts=None, retry_delay=None, stop_event=None, background=False):
    """Connect to the MQTT broker with strict config validation, preflight check, TLS/auth, and backoff.

    When background=True, runs preflight and attempts an initial connection once; if the
    broker is unreachable (e.g. DNS failure or firewall), continues retrying in a daemon
    thread (5s -> 10s -> 30s -> 60s forever) without blocking PLC/SQLite.
    """
    global _tls_configured, _loop_started, _mqtt_retry_thread, _mqtt_down_since_monotonic, _last_mqtt_reason

    preflight = preflight_check()
    valid, host, port, _ = validate_mqtt_config(log_errors=False)
    if not valid:
        logger.warning("MQTT broker config invalid or missing; skipping MQTT connection (local monitoring continues).")
        return False

    if not preflight["ok"]:
        if _mqtt_down_since_monotonic is None:
            _mqtt_down_since_monotonic = time.monotonic()

    def _try_connect_once():
        global _tls_configured, _loop_started
        valid_now, host_now, port_now, _ = validate_mqtt_config(log_errors=False)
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
        global _last_mqtt_reason, _mqtt_down_since_monotonic
        attempts = start_attempt - 1
        while True:
            if stop_event is not None and stop_event.is_set():
                return False
            attempts += 1
            try:
                _try_connect_once()
                return True
            except Exception as e:
                _last_mqtt_reason = _classify_connect_error(e)
                if _mqtt_down_since_monotonic is None:
                    _mqtt_down_since_monotonic = time.monotonic()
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
            _last_mqtt_reason = _classify_connect_error(e)
            if _mqtt_down_since_monotonic is None:
                _mqtt_down_since_monotonic = time.monotonic()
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
    if not is_configured():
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
