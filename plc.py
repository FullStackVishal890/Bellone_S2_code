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

DEFAULT_RECONNECT_MIN_DELAY = 5.0
DEFAULT_RECONNECT_MAX_DELAY = 60.0


class PLCReconnectBackoffError(ConnectionError):
    """Raised when a PLC is temporarily in reconnect cooldown after a failed open()."""


def configure_local_ams() -> None:
    """Optionally set local AMS Net ID (useful on Linux/cloud containers without TwinCAT)."""
    local_net_id = (getattr(gvl, "plc_settings", {}) or {}).get("local_ams_net_id", "")
    if not local_net_id:
        return
    try:
        pyads.open_port()
        pyads.set_local_address(local_net_id)
        plc_log.info(f"Configured local pyads AMS Net ID: {local_net_id}")
    except Exception as exc:
        plc_log.warning(f"Could not configure local AMS Net ID '{local_net_id}': {exc}")


class PLCConnectionManager:
    """Manages persistent pyads.Connection instances keyed by AMS Net ID."""

    def __init__(
        self,
        port: int = gvl.controller_port,
        ip_map: dict[str, str] | None = None,
        min_retry_delay: float = DEFAULT_RECONNECT_MIN_DELAY,
        max_retry_delay: float = DEFAULT_RECONNECT_MAX_DELAY,
    ):
        self.port = port
        if ip_map is None:
            ip_map = (getattr(gvl, "plc_settings", {}) or {}).get("controller_ips", {})
        self.ip_map: dict[str, str] = dict(ip_map or {})
        self.min_retry_delay = float(min_retry_delay)
        self.max_retry_delay = float(max_retry_delay)
        self._connections: dict[str, pyads.Connection] = {}
        self._failure_counts: dict[str, int] = {}
        self._next_retry_at: dict[str, float] = {}
        self._lock = threading.Lock()

    def _build_connection(self, net_id: str) -> pyads.Connection:
        ip_addr = self.ip_map.get(net_id)
        if ip_addr:
            return pyads.Connection(net_id, self.port, ip_address=ip_addr)
        return pyads.Connection(net_id, self.port)

    def get_connection(self, net_id: str) -> pyads.Connection:
        """Return an open pyads.Connection for net_id, opening with backoff if needed."""
        with self._lock:
            conn = self._connections.get(net_id)
            if conn is not None:
                return conn

            now = time.monotonic()
            next_allowed = self._next_retry_at.get(net_id, 0.0)
            if now < next_allowed:
                remaining = next_allowed - now
                raise PLCReconnectBackoffError(
                    f"PLC {net_id}:{self.port} in reconnect cooldown ({remaining:.1f}s remaining)."
                )

            plc_log.info(f"Opening ADS connection to PLC {net_id}:{self.port}")
            conn = self._build_connection(net_id)
            try:
                conn.open()
            except Exception as exc:
                failures = self._failure_counts.get(net_id, 0) + 1
                self._failure_counts[net_id] = failures
                delay = min(
                    self.max_retry_delay,
                    self.min_retry_delay * (2 ** (failures - 1)),
                )
                self._next_retry_at[net_id] = time.monotonic() + delay
                try:
                    conn.close()
                except Exception:
                    pass
                plc_log.error(
                    f"Failed opening ADS connection to PLC {net_id}:{self.port} "
                    f"(attempt #{failures}, next retry in {delay:.1f}s): {exc}",
                    exc_info=(failures == 1),
                )
                raise

            self._failure_counts.pop(net_id, None)
            self._next_retry_at.pop(net_id, None)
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
            self._failure_counts.clear()
            self._next_retry_at.clear()


def check_controller_availability(stop_event: threading.Event | None = None) -> bool:
    """
    Verify at startup that Bellone controllers are reachable and GVL.controller_available is True.
    Retries with capped backoff until available or stop_event is set.
    """
    global plc_in, plc_out

    plc_cfg = getattr(gvl, "plc_settings", {}) or {}
    if plc_cfg.get("skip_startup_check"):
        plc_log.warning(
            "Skipping startup PLC availability block (BELLONE_PLC_SKIP_STARTUP_CHECK=true); "
            "controllers will connect and retry asynchronously in the main loop."
        )
        return True

    ip_map = plc_cfg.get("controller_ips", {}) or {}
    controllers = gvl.parameter_list[0]["controllers"]
    unique_net_ids = list(dict.fromkeys(c["controller_net_id"] for c in controllers))
    plc_log.info(
        f"Checking controller availability for Net IDs {unique_net_ids} on port {gvl.controller_port}."
    )

    logged_trace_for: set[str] = set()
    retry_delay = 10.0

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
                ip_addr = ip_map.get(net_id)
                if ip_addr:
                    test_conn = pyads.Connection(net_id, gvl.controller_port, ip_address=ip_addr)
                else:
                    test_conn = pyads.Connection(net_id, gvl.controller_port)
                test_conn.open()
                available = test_conn.read_by_name("GVL.controller_available", pyads.PLCTYPE_BOOL)
                plc_log.info(f"Controller {net_id} GVL.controller_available = {available}")
                logged_trace_for.discard(net_id)
                if not available:
                    all_ok = False
                    break
            except pyads.ADSError as exc:
                plc_log.error(f"ADS error connecting to controller {net_id}: {exc}")
                all_ok = False
                break
            except Exception as exc:
                include_trace = net_id not in logged_trace_for
                logged_trace_for.add(net_id)
                plc_log.error(
                    f"Unable to connect to controller {net_id}: {exc}",
                    exc_info=include_trace,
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

        plc_log.info(f"Retrying PLC controller availability check in {retry_delay:.0f}s...")
        if stop_event:
            if stop_event.wait(retry_delay):
                return False
        else:
            time.sleep(retry_delay)
        retry_delay = min(retry_delay + 5.0, 30.0)


def setLightingAuto(x):
    if not plc_out:
        plc_log.warning("setLightingAuto called while plc_out is not initialized.")
        return
    try:
        plc_out.write_by_name("GVL.lightingOctopusAuto", x, pyads.PLCTYPE_BOOL)
    except Exception as exc:
        plc_log.error(f"Error in setLightingAuto: {exc}", exc_info=True)


def startLightGroup(num):
    if not plc_out:
        plc_log.warning(f"startLightGroup({num}) called while plc_out is not initialized.")
        return
    try:
        plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", False, pyads.PLCTYPE_BOOL)
        plc_log.info(f"Starting Light group {num}")
    except Exception as exc:
        plc_log.error(f"Error in startLightGroup({num}): {exc}", exc_info=True)


def stopLightGroup(num):
    if not plc_out:
        plc_log.warning(f"stopLightGroup({num}) called while plc_out is not initialized.")
        return
    try:
        plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", True, pyads.PLCTYPE_BOOL)
        plc_log.info(f"Stopping Light group {num}")
    except Exception as exc:
        plc_log.error(f"Error in stopLightGroup({num}): {exc}", exc_info=True)
