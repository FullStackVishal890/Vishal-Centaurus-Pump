import time
import pyads
import gvl
from app_logger import get_logger

logger = get_logger(__name__)

plc_in = None
plc_out = None

try:
    for allcontroller in gvl.parameter_list[0]["controllers"]:
        logger.info("Configured controller net_id: %s", allcontroller.get("controller_net_id"))
    logger.info(
        "Primary controller net_id: %s, port: %s",
        gvl.parameter_list[0]["controllers"][0]["controller_net_id"],
        gvl.controller_port,
    )
except Exception as e:
    logger.error("Error reading controller configuration from gvl: %s", e, exc_info=True)


def _safe_close(conn):
    """Safely close a pyads connection if open."""
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def check_controller_availability(max_attempts=None, retry_delay=10, stop_event=None):
    """Wait until PLC controllers are reachable and return True when available."""
    global plc_in
    global plc_out

    if getattr(gvl, "USE_DUMMY_DATA", False):
        logger.info("USE_DUMMY_DATA=True: skipping real PLC connection check.")
        return True

    is_controller_available = False
    attempts = 0

    while not is_controller_available:
        if stop_event is not None and stop_event.is_set():
            return False
        attempts += 1
        primary_net_id = "unknown"
        try:
            primary_net_id = gvl.parameter_list[0]["controllers"][0]["controller_net_id"]
        except Exception:
            pass

        logger.info(
            "Attempt %d: Trying to connect to Centaurus pump controller on %s, port: %s",
            attempts,
            primary_net_id,
            gvl.controller_port,
        )

        try:
            for allcontroller in gvl.parameter_list[0]["controllers"]:
                _safe_close(plc_in)
                _safe_close(plc_out)

                plc_in = pyads.Connection(allcontroller["controller_net_id"], gvl.controller_port)
                plc_out = pyads.Connection(allcontroller["controller_net_id"], gvl.controller_port)
                plc_in.open()
                plc_out.open()
                is_controller_available = plc_in.read_by_name("GVL.controller_available", pyads.PLCTYPE_BOOL)
                logger.info(
                    "Controller %s availability: %s",
                    allcontroller["controller_net_id"],
                    is_controller_available,
                )
        except Exception as e:
            logger.error("Unable to connect to controller (attempt %d): %s", attempts, e, exc_info=True)
            _safe_close(plc_in)
            _safe_close(plc_out)
            plc_in = None
            plc_out = None
            is_controller_available = False

            if max_attempts is not None and attempts >= max_attempts:
                raise RuntimeError(f"Controller unavailable after {attempts} attempts") from e
            if stop_event is not None:
                if stop_event.wait(retry_delay):
                    return False
            else:
                time.sleep(retry_delay)
            continue

        if not is_controller_available:
            if max_attempts is not None and attempts >= max_attempts:
                raise RuntimeError(f"Controller returned False after {attempts} attempts")
            if stop_event is not None:
                if stop_event.wait(retry_delay):
                    return False
            else:
                time.sleep(retry_delay)

    return True


def setLightingAuto(x):
    try:
        if plc_out is None:
            raise RuntimeError("plc_out is not connected")
        plc_out.write_by_name("GVL.lightingOctopusAuto", x, pyads.PLCTYPE_BOOL)
        logger.info("Set GVL.lightingOctopusAuto to %s", x)
    except Exception as e:
        logger.error("Failed to set lighting auto (%s): %s", x, e, exc_info=True)


def startLightGroup(num):
    try:
        if plc_out is None:
            raise RuntimeError("plc_out is not connected")
        plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", False, pyads.PLCTYPE_BOOL)
        logger.info("Starting Light group %s", num)
    except Exception as e:
        logger.error("Failed to start light group %s: %s", num, e, exc_info=True)


def stopLightGroup(num):
    try:
        if plc_out is None:
            raise RuntimeError("plc_out is not connected")
        plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", True, pyads.PLCTYPE_BOOL)
        logger.info("Stopping Light group %s", num)
    except Exception as e:
        logger.error("Failed to stop light group %s: %s", num, e, exc_info=True)
