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
_connected_event = threading.Event()
_last_skip_warn_monotonic = 0.0
_SKIP_WARN_INTERVAL_SEC = 60.0
_BACKOFF_DELAYS_SEC = (5, 10, 30, 60)

_mqtt_down_since_monotonic = None
_last_mqtt_reason = ""
_mqtt_down_alert_sent = False
_recovery_callback = None

_HIDDEN_CHARS_RE = re.compile(r"[\x00-\x1f\x7f\u200b-\u200d\ufeff]")
_SCHEME_RE = re.compile(r"^([a-zA-Z][a-zA-Z0-9+.-]*)://(.*)$")


def set_recovery_callback(cb):
    """Register a callback(down_seconds, host, port) invoked when MQTT recovers after an outage."""
    global _recovery_callback
    _recovery_callback = cb


def validate_mqtt_config(log_errors=True):
    """Normalise and validate mqtt.server_url and mqtt.port.

    Normalises schemes (mqtt://, tcp://, mqtts://, etc.), leading/trailing spaces,
    hidden/control characters, trailing slashes/paths, embedded :port, and uppercase typos.
    Returns (is_valid, host, port, reason_or_none).
    """
    global _last_mqtt_reason
    details = getattr(gvl, "mqtt_broker_details", {}) or {}
    raw_url = details.get("server_url", "")
    raw_port = details.get("port", None)

    # Clean up host URL: remove spaces, hidden characters, mqtt:// prefix, slashes, and uppercase typos
    url_str = _HIDDEN_CHARS_RE.sub("", str(raw_url or "")).strip()
    scheme = ""
    scheme_match = _SCHEME_RE.match(url_str)
    if scheme_match:
        scheme = scheme_match.group(1).lower()
        url_str = scheme_match.group(2).strip()

    # Strip any path / trailing slashes
    if "/" in url_str:
        url_str = url_str.split("/", 1)[0].strip()

    # Extract embedded :port if present (unless IPv6 bracketed literal)
    embedded_port = None
    if ":" in url_str and not (url_str.startswith("[") and url_str.endswith("]")):
        host_part, port_part = url_str.rsplit(":", 1)
        if port_part.isdigit():
            embedded_port = int(port_part)
            url_str = host_part.strip()
        elif not port_part:
            url_str = host_part.strip()

    # Lowercase hostname to fix uppercase typos
    host = url_str.lower()

    if raw_port not in (None, ""):
        port_candidate = raw_port
    elif embedded_port is not None:
        port_candidate = embedded_port
    elif scheme in ("mqtts", "ssl"):
        port_candidate = 8883
    elif scheme in ("mqtt", "tcp"):
        port_candidate = 1883
    else:
        port_candidate = 8883

    try:
        port_val = int(port_candidate)
    except (TypeError, ValueError):
        reason = f"invalid mqtt.port {port_candidate!r} (must be an integer 1..65535)"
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

    if not host:
        reason = "mqtt.server_url is missing or empty"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, "", port_val, reason

    if any(ch.isspace() for ch in host):
        reason = f"mqtt.server_url {raw_url!r} contains internal whitespace"
        if log_errors:
            logger.error("MQTT bad config value: %s", reason)
        _last_mqtt_reason = f"bad config: {reason}"
        return False, host, port_val, reason

    if log_errors and host != str(raw_url or ""):
        logger.info("Normalised mqtt.server_url %r -> %r (port=%s)", raw_url, host, port_val)

    return True, host, port_val, None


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
        logger.error(
            "MQTT host '%s' cannot be resolved from this machine; check config key mqtt.server_url, DNS or VPN",
            host,
        )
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


_USING_PAHO_V2 = hasattr(mqtt, "CallbackAPIVersion")


def _reason_to_rc(reason_code):
    """Convert a paho-mqtt v1 integer rc or v2 ReasonCode into an integer return code."""
    if isinstance(reason_code, int):
        return reason_code
    is_failure = getattr(reason_code, "is_failure", None)
    if is_failure is False:
        return 0
    val = getattr(reason_code, "value", None)
    return int(val) if isinstance(val, int) else 1


def on_connect(client, userdata, flags, reason_code, properties=None):
    """Handle MQTT broker connection and restore topic subscriptions."""
    global _mqtt_connected, _mqtt_down_since_monotonic, _last_mqtt_reason, _mqtt_down_alert_sent
    rc = _reason_to_rc(reason_code)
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
            _connected_event.set()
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
            _connected_event.clear()
            if _mqtt_down_since_monotonic is None:
                _mqtt_down_since_monotonic = time.monotonic()
            _last_mqtt_reason = f"broker returned rc={rc} ({reason_code})"
            logger.warning("MQTT connection returned non-zero rc=%s (%s)", rc, reason_code)
    except Exception as e:
        logger.error("Error in MQTT on_connect callback: %s", e, exc_info=True)


def on_disconnect(client, userdata, *args):
    """Handle MQTT disconnection and mark client disconnected (supports paho v1 and v2 signatures)."""
    global _mqtt_connected, _mqtt_down_since_monotonic, _last_mqtt_reason
    _mqtt_connected = False
    _connected_event.clear()
    if _mqtt_down_since_monotonic is None:
        _mqtt_down_since_monotonic = time.monotonic()
    # paho v1: (rc); paho v2: (disconnect_flags, reason_code, properties)
    reason_code = args[1] if len(args) >= 2 else (args[0] if args else 0)
    rc = _reason_to_rc(reason_code)
    try:
        if rc != 0:
            _last_mqtt_reason = f"unexpected disconnect (rc={rc})"
            logger.warning("Unexpected MQTT disconnection (rc=%s). Reconnecting in background.", rc, extra={"status_color": "yellow"})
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


def on_publish(client, obj, mid, reason_code=0, properties=None):
    rc = _reason_to_rc(reason_code)
    logger.info("MQTT on_publish confirmed (mid=%s, rc=%s)", mid, rc)


def on_subscribe(client, obj, mid, granted_qos, properties=None):
    try:
        logger.info("MQTT subscribed: mid=%s, granted_qos=%s", mid, granted_qos)
    except Exception as e:
        logger.error("Error in MQTT on_subscribe callback: %s", e, exc_info=True)


def on_log(client, obj, level, string):
    logger.debug("MQTT log [%s]: %s", level, string)


def _create_mqtt_client():
    client_id = str((getattr(gvl, "mqtt_broker_details", {}) or {}).get("client_id") or "").strip()
    if _USING_PAHO_V2:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    else:
        c = mqtt.Client(client_id=client_id)
    c.on_message = on_message
    c.on_connect = on_connect
    c.on_disconnect = on_disconnect
    c.on_publish = on_publish
    c.on_subscribe = on_subscribe
    c.reconnect_delay_set(min_delay=5, max_delay=60)
    return c


mqttc = _create_mqtt_client()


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
            # Use TLS encryption on port 8883; port 1883 stays plain TCP
            if port_now == 8883:
                mqttc.tls_set_context(ssl.create_default_context())
            _tls_configured = True

        _connected_event.clear()
        mqttc.connect(host_now, port_now, keepalive=60)
        if not _loop_started:
            mqttc.loop_start()
            _loop_started = True
        logger.info("Initiated connection to MQTT broker %s:%s", host_now, port_now)
        _connected_event.wait(timeout=3.0)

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
                logger.warning(
                    "Unable to connect to MQTT (attempt %d, retrying in %ds): %s",
                    attempts,
                    delay,
                    e,
                    extra={"status_color": "yellow"},
                )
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
            logger.warning(
                "MQTT broker unreachable at startup (%s); retrying in background (5s->10s->30s->60s).",
                e,
                extra={"status_color": "yellow"},
            )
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
