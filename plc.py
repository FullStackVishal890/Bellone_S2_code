"""
Beckhoff TwinCAT ADS (pyads) PLC connection management for Bellone (Screen 3).

Fixes Screen 2 issues:
    - Removes connection handle leaks (reuses one connection per unique Net ID and closes on error/shutdown)
    - Replaces bare except blocks with specific pyads / OS error handling and logging to logs/plc.log
    - Preserves Bellone controller Net IDs, port 851, and GVL variable naming
"""

import threading
import time

import pyads

import gvl
from logger_config import get_logger

plc_log = get_logger("plc")

plc_in = ""
plc_out = ""


class PLCConnectionManager:
    """Manages persistent pyads.Connection instances keyed by AMS Net ID."""

    def __init__(self, port: int = gvl.controller_port):
        self.port = port
        self._connections: dict[str, pyads.Connection] = {}
        self._lock = threading.Lock()

    def get_connection(self, net_id: str) -> pyads.Connection:
        """Return an open pyads.Connection for net_id, opening if needed."""
        with self._lock:
            conn = self._connections.get(net_id)
            if conn is not None:
                return conn

            plc_log.info(f"Opening ADS connection to PLC {net_id}:{self.port}")
            conn = pyads.Connection(net_id, self.port)
            conn.open()
            self._connections[net_id] = conn
            plc_log.info(f"Connected to PLC {net_id}:{self.port}")
            return conn

    def invalidate_connection(self, net_id: str) -> None:
        """Close and remove a broken PLC connection so the next cycle reconnects cleanly."""
        with self._lock:
            conn = self._connections.pop(net_id, None)
            if conn is not None:
                try:
                    conn.close()
                except Exception as exc:
                    plc_log.debug(f"Error closing invalidated PLC connection {net_id}: {exc}")
                plc_log.warning(f"Invalidated PLC connection {net_id}:{self.port}")

    def read_by_name(self, net_id: str, symbol_name: str, plc_datatype):
        """
        Read a PLC variable safely. If the ADS connection fails, invalidate it
        so the next read attempt can reconnect cleanly.
        """
        conn = self.get_connection(net_id)
        try:
            return conn.read_by_name(symbol_name, plc_datatype)
        except Exception:
            self.invalidate_connection(net_id)
            raise

    def close_all(self) -> None:
        """Close all open PLC connections cleanly on shutdown."""
        with self._lock:
            for net_id, conn in list(self._connections.items()):
                try:
                    conn.close()
                    plc_log.info(f"Closed PLC connection {net_id}:{self.port}")
                except Exception as exc:
                    plc_log.warning(f"Error closing PLC connection {net_id}: {exc}")
            self._connections.clear()


def check_controller_availability(stop_event: threading.Event | None = None) -> bool:
    """
    Verify at startup that Bellone controllers are reachable and GVL.controller_available is True.
    Retries every 10 seconds until available or stop_event is set.
    """
    global plc_in, plc_out

    controllers = gvl.parameter_list[0]["controllers"]
    unique_net_ids = list(dict.fromkeys(c["controller_net_id"] for c in controllers))
    plc_log.info(
        f"Checking controller availability for Net IDs {unique_net_ids} on port {gvl.controller_port}."
    )

    while True:
        if stop_event and stop_event.is_set():
            plc_log.info("Controller availability check cancelled due to shutdown.")
            return False

        all_ok = True
        for net_id in unique_net_ids:
            test_conn = None
            try:
                plc_log.info(
                    f"Trying to connect to Bellone controller {net_id}, port:{gvl.controller_port}"
                )
                test_conn = pyads.Connection(net_id, gvl.controller_port)
                test_conn.open()
                available = test_conn.read_by_name("GVL.controller_available", pyads.PLCTYPE_BOOL)
                plc_log.info(f"Controller {net_id} GVL.controller_available = {available}")
                if not available:
                    all_ok = False
                    break
            except pyads.ADSError as exc:
                plc_log.error(f"ADS error connecting to controller {net_id}: {exc}")
                all_ok = False
                break
            except Exception as exc:
                plc_log.error(
                    f"Unable to connect to controller {net_id}: {exc}", exc_info=True
                )
                all_ok = False
                break
            finally:
                if test_conn is not None:
                    try:
                        test_conn.close()
                    except Exception:
                        pass

        if all_ok:
            plc_log.info("All Bellone PLC controllers are available.")
            return True

        if stop_event:
            if stop_event.wait(10):
                return False
        else:
            time.sleep(10)


def setLightingAuto(x):
    try:
        plc_out.write_by_name("GVL.lightingOctopusAuto", x, pyads.PLCTYPE_BOOL)
    except Exception as exc:
        plc_log.error(f"Error in setLightingAuto: {exc}", exc_info=True)


def startLightGroup(num):
    try:
        plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", False, pyads.PLCTYPE_BOOL)
        plc_log.info(f"Starting Light group {num}")
    except Exception as exc:
        plc_log.error(f"Error in startLightGroup({num}): {exc}", exc_info=True)


def stopLightGroup(num):
    try:
        plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", True, pyads.PLCTYPE_BOOL)
        plc_log.info(f"Stopping Light group {num}")
    except Exception as exc:
        plc_log.error(f"Error in stopLightGroup({num}): {exc}", exc_info=True)
