"""
Centralized multi-file logging configuration for Bellone (Screen 3).

Creates a dedicated `logs/` directory with rotating log files for each major
application component and dedicated error logs:
    - logs/application.log        : Startup, shutdown, general execution, worker status
    - logs/plc.log                : PLC connections, reads, errors, reconnections
    - logs/mqtt.log               : MQTT connections, pub/sub events, errors, reconnects
    - logs/sqlite.log             : Local SQLite inserts, locks, errors, maintenance
    - logs/cloud_sync.log         : 5-minute sync runs, cloud DB operations, retries
    - logs/error.log              : Combined ERROR/CRITICAL logs from all components
    - logs/application_errors.log : Application ERROR/CRITICAL logs
    - logs/database_errors.log    : SQLite & Cloud MySQL ERROR/CRITICAL logs
    - logs/mqtt_errors.log        : MQTT ERROR/CRITICAL logs
    - logs/plc_errors.log         : PLC ERROR/CRITICAL logs
    - logs/unexpected_errors.log  : Unhandled / unexpected exceptions across threads
"""

import logging
from logging.handlers import RotatingFileHandler
import os
import re
import sys
import threading

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
LOGS_DIR = os.path.join(PROJECT_DIR, "logs")

# 5 MB per file, keep 5 backup files (~30 MB max per log stream)
DEFAULT_MAX_BYTES = 5 * 1024 * 1024
DEFAULT_BACKUP_COUNT = 5

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(threadName)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
CONSOLE_DATE_FORMAT = "%H:%M:%S"

DEFAULT_DEDUP_SECONDS = float(os.environ.get("BELLONE_LOG_DEDUP_SECONDS", "60"))

_COMPONENT_LABELS = {
    "bellone.application": "APP   ",
    "bellone.plc": "PLC   ",
    "bellone.mqtt": "MQTT  ",
    "bellone.sqlite": "SQLITE",
    "bellone.cloud_sync": "SYNC  ",
    "bellone.database": "DB    ",
    "bellone.unexpected": "CRASH ",
}


def _supports_color(stream=None) -> bool:
    """Return True if the target stream is a TTY and ANSI colors are supported."""
    if os.environ.get("NO_COLOR"):
        return False
    target = stream or sys.stderr
    if not hasattr(target, "isatty") or not target.isatty():
        return False
    if os.name == "nt":
        try:
            import ctypes

            kernel32 = ctypes.windll.kernel32
            # STD_ERROR_HANDLE = -12, ENABLE_VIRTUAL_TERMINAL_PROCESSING = 0x0004
            handle = kernel32.GetStdHandle(-12)
            mode = ctypes.c_uint32()
            if kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
                kernel32.SetConsoleMode(handle, mode.value | 0x0004)
                return True
        except Exception:
            return bool(os.environ.get("WT_SESSION") or os.environ.get("TERM"))
    return True


class ConsoleFormatter(logging.Formatter):
    """Compact, color-coded terminal formatter (full tracebacks stay in logs/*.log)."""

    _RESET = "\033[0m"
    _DIM = "\033[2m"
    _CYAN = "\033[36m"
    _LEVEL_STYLES = {
        logging.DEBUG: ("\033[90m", "DBG "),
        logging.INFO: ("\033[32m", "INFO"),
        logging.WARNING: ("\033[33m", "WARN"),
        logging.ERROR: ("\033[31m", "ERR "),
        logging.CRITICAL: ("\033[1;31m", "CRIT"),
    }

    def __init__(self, use_color: bool = False):
        super().__init__(datefmt=CONSOLE_DATE_FORMAT)
        self.use_color = use_color

    def format(self, record: logging.LogRecord) -> str:
        ts = self.formatTime(record, self.datefmt)
        comp = _COMPONENT_LABELS.get(record.name, record.name.replace("bellone.", "")[:6].ljust(6))
        color, lvl = self._LEVEL_STYLES.get(record.levelno, ("", record.levelname[:4].ljust(4)))
        msg = record.getMessage()
        if record.exc_info:
            msg = f"{msg} (see logs/error.log)"

        if self.use_color:
            return (
                f"{self._DIM}{ts}{self._RESET} "
                f"{color}{lvl}{self._RESET} "
                f"{self._CYAN}[{comp}]{self._RESET} "
                f"{msg}"
            )
        return f"{ts} | {lvl} | [{comp}] | {msg}"

_INIT_LOCK = threading.Lock()
_INITIALIZED = False


class SensitiveDataFilter(logging.Filter):
    """Redact accidental passwords/secrets from log messages."""

    _PATTERN = re.compile(
        r"(?i)([\"']?(?:password|passwd|pwd|pass|authkey|token|secret)[\"']?\s*[:=]\s*)"
        r"([\"']?)([^\s,;'\"}]+)\2"
    )

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = str(record.getMessage())
            sanitized = self._PATTERN.sub(r"\1\2***REDACTED***\2", msg)
            if sanitized != msg:
                record.msg = sanitized
                record.args = ()
        except Exception:
            pass
        return True


class RepeatedErrorFilter(logging.Filter):
    """Suppress identical repeated WARNING/ERROR/CRITICAL logs within a cooldown window."""

    def __init__(self, cooldown_seconds: float = DEFAULT_DEDUP_SECONDS):
        super().__init__()
        self.cooldown_seconds = float(cooldown_seconds)
        self._lock = threading.Lock()
        self._seen: dict[tuple[str, int, str], tuple[float, int]] = {}

    def filter(self, record: logging.LogRecord) -> bool:
        if self.cooldown_seconds <= 0 or record.levelno < logging.WARNING:
            return True
        try:
            import time

            msg = str(record.getMessage())
            key = (record.name, record.levelno, msg)
            now = time.monotonic()
            with self._lock:
                entry = self._seen.get(key)
                if entry is None:
                    if len(self._seen) > 500:
                        self._seen.clear()
                    self._seen[key] = (now, 0)
                    return True

                last_logged, suppressed = entry
                if now - last_logged < self.cooldown_seconds:
                    self._seen[key] = (last_logged, suppressed + 1)
                    return False

                self._seen[key] = (now, 0)
                if suppressed > 0:
                    record.msg = f"{msg} (repeated {suppressed} more time(s) in last {int(self.cooldown_seconds)}s)"
                    record.args = ()
                return True
        except Exception:
            return True


def _safe_makedirs(path: str) -> bool:
    try:
        os.makedirs(path, exist_ok=True)
        return True
    except OSError:
        return False


def _create_rotating_handler(
    filename: str,
    level: int,
    formatter: logging.Formatter,
    max_bytes: int = DEFAULT_MAX_BYTES,
    backup_count: int = DEFAULT_BACKUP_COUNT,
) -> RotatingFileHandler | None:
    filepath = os.path.join(LOGS_DIR, filename)
    try:
        handler = RotatingFileHandler(
            filepath,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
            delay=True,
        )
        handler.setLevel(level)
        handler.setFormatter(formatter)
        handler.addFilter(SensitiveDataFilter())
        return handler
    except OSError as exc:
        print(f"[logger_config] Could not initialize log handler for {filepath}: {exc}", file=sys.stderr)
        return None


def setup_logging(
    logs_dir: str | None = None,
    console_level: int = logging.INFO,
    file_level: int = logging.DEBUG,
) -> None:
    """
    Configure all Bellone component loggers, combined error.log, and
    per-subsystem error log files. Safe to call multiple times.
    """
    global LOGS_DIR, _INITIALIZED

    with _INIT_LOCK:
        if logs_dir:
            LOGS_DIR = logs_dir
        elif _INITIALIZED:
            return

        if not _safe_makedirs(LOGS_DIR):
            print(f"[logger_config] Warning: could not create logs dir '{LOGS_DIR}'; continuing with console logging.", file=sys.stderr)
        formatter = logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT)

        # Shared error handler captures ERROR and CRITICAL from every bellone.* logger
        error_handler = _create_rotating_handler("error.log", logging.ERROR, formatter)

        # Shared dedicated error handlers per subsystem
        app_error_handler = _create_rotating_handler("application_errors.log", logging.ERROR, formatter)
        db_error_handler = _create_rotating_handler("database_errors.log", logging.ERROR, formatter)
        mqtt_error_handler = _create_rotating_handler("mqtt_errors.log", logging.ERROR, formatter)
        plc_error_handler = _create_rotating_handler("plc_errors.log", logging.ERROR, formatter)
        unexpected_error_handler = _create_rotating_handler(
            "unexpected_errors.log", logging.ERROR, formatter
        )

        # Console handler for operator visibility (compact + colorized when TTY)
        console_handler = logging.StreamHandler()
        console_handler.setLevel(console_level)
        console_handler.setFormatter(ConsoleFormatter(use_color=_supports_color(console_handler.stream)))
        console_handler.addFilter(SensitiveDataFilter())

        component_map = {
            "bellone.application": ("application.log", app_error_handler),
            "bellone.plc": ("plc.log", plc_error_handler),
            "bellone.mqtt": ("mqtt.log", mqtt_error_handler),
            "bellone.sqlite": ("sqlite.log", db_error_handler),
            "bellone.cloud_sync": ("cloud_sync.log", db_error_handler),
            "bellone.database": ("cloud_sync.log", db_error_handler),
            "bellone.unexpected": ("unexpected_errors.log", None),
        }

        component_handlers: dict[str, RotatingFileHandler | None] = {}

        for logger_name, (log_filename, subsystem_err_handler) in component_map.items():
            logger = logging.getLogger(logger_name)
            logger.setLevel(file_level)
            # Prevent duplicate propagation to root logger
            logger.propagate = False

            # Clear existing handlers and filters if re-initializing (e.g. in tests)
            for existing_filter in list(logger.filters):
                logger.removeFilter(existing_filter)
            logger.addFilter(RepeatedErrorFilter())
            for existing in list(logger.handlers):
                try:
                    if isinstance(existing, RotatingFileHandler):
                        existing.close()
                except Exception:
                    pass
                logger.removeHandler(existing)

            if logger_name == "bellone.unexpected":
                if unexpected_error_handler is not None:
                    logger.addHandler(unexpected_error_handler)
            else:
                if log_filename not in component_handlers:
                    component_handlers[log_filename] = _create_rotating_handler(
                        log_filename, file_level, formatter
                    )
                if component_handlers[log_filename] is not None:
                    logger.addHandler(component_handlers[log_filename])
                if subsystem_err_handler is not None:
                    logger.addHandler(subsystem_err_handler)

            if error_handler is not None:
                logger.addHandler(error_handler)
            logger.addHandler(console_handler)

        _INITIALIZED = True


def get_logger(component: str) -> logging.Logger:
    """
    Return the logger for a Bellone component:
    'application', 'plc', 'mqtt', 'sqlite', 'cloud_sync', 'database', or 'unexpected'.
    """
    if not _INITIALIZED:
        setup_logging()
    name = component if component.startswith("bellone.") else f"bellone.{component}"
    return logging.getLogger(name)


_HOOKS_INSTALLED = False


def install_global_exception_hooks() -> None:
    """
    Route uncaught main-thread and background-thread exceptions to
    logs/unexpected_errors.log and logs/error.log with full tracebacks.
    """
    global _HOOKS_INSTALLED
    if _HOOKS_INSTALLED:
        return

    unexpected_log = get_logger("unexpected")
    prev_sys_hook = sys.excepthook

    def _handle_sys_exception(exc_type, exc_value, exc_traceback):
        if issubclass(exc_type, KeyboardInterrupt):
            prev_sys_hook(exc_type, exc_value, exc_traceback)
            return
        unexpected_log.critical(
            f"Uncaught main-thread exception ({exc_type.__name__}): {exc_value}",
            exc_info=(exc_type, exc_value, exc_traceback),
        )
        prev_sys_hook(exc_type, exc_value, exc_traceback)

    sys.excepthook = _handle_sys_exception

    if hasattr(threading, "excepthook"):
        prev_thread_hook = threading.excepthook

        def _handle_thread_exception(args):
            if issubclass(args.exc_type, SystemExit):
                return
            thread_name = getattr(args.thread, "name", "UnknownThread")
            unexpected_log.critical(
                f"Uncaught exception in thread '{thread_name}' "
                f"({args.exc_type.__name__}): {args.exc_value}",
                exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
            )
            prev_thread_hook(args)

        threading.excepthook = _handle_thread_exception

    _HOOKS_INSTALLED = True
