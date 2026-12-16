"""
Centralized multi-file logging configuration for Bellone (Screen 3).

Creates a dedicated `logs/` directory with rotating log files for each major
application component:
    - logs/application.log : Startup, shutdown, general execution, worker status
    - logs/plc.log         : PLC connections, reads, errors, reconnections
    - logs/mqtt.log        : MQTT connections, pub/sub events, errors, reconnects
    - logs/sqlite.log      : Local SQLite inserts, locks, errors, maintenance
    - logs/cloud_sync.log  : 5-minute sync runs, uploads, retries, cloud errors
    - logs/error.log       : ERROR and CRITICAL logs (with tracebacks) from all components
"""

import logging
from logging.handlers import RotatingFileHandler
import os
import re
import threading

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
LOGS_DIR = os.path.join(PROJECT_DIR, "logs")

# 5 MB per file, keep 5 backup files (~30 MB max per log stream)
DEFAULT_MAX_BYTES = 5 * 1024 * 1024
DEFAULT_BACKUP_COUNT = 5

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(threadName)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

_INIT_LOCK = threading.Lock()
_INITIALIZED = False


class SensitiveDataFilter(logging.Filter):
    """Redact accidental passwords/secrets from log messages."""

    _PATTERN = re.compile(
        r"(?i)(password|passwd|pwd|authkey|token|secret)\s*([:=])\s*([^\s,;'\"]+)"
    )

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = str(record.getMessage())
            sanitized = self._PATTERN.sub(r"\1\2***REDACTED***", msg)
            if sanitized != msg:
                record.msg = sanitized
                record.args = ()
        except Exception:
            pass
        return True


def _safe_makedirs(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def _create_rotating_handler(
    filename: str,
    level: int,
    formatter: logging.Formatter,
    max_bytes: int = DEFAULT_MAX_BYTES,
    backup_count: int = DEFAULT_BACKUP_COUNT,
) -> RotatingFileHandler:
    filepath = os.path.join(LOGS_DIR, filename)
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


def setup_logging(
    logs_dir: str | None = None,
    console_level: int = logging.INFO,
    file_level: int = logging.DEBUG,
) -> None:
    """
    Configure all Bellone component loggers and shared error.log handler.
    Safe to call multiple times; idempotent unless logs_dir changes.
    """
    global LOGS_DIR, _INITIALIZED

    with _INIT_LOCK:
        if logs_dir:
            LOGS_DIR = logs_dir
        elif _INITIALIZED:
            return

        _safe_makedirs(LOGS_DIR)
        formatter = logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT)

        # Shared error handler captures ERROR and CRITICAL from every bellone.* logger
        error_handler = _create_rotating_handler("error.log", logging.ERROR, formatter)

        # Console handler for operator visibility
        console_handler = logging.StreamHandler()
        console_handler.setLevel(console_level)
        console_handler.setFormatter(formatter)
        console_handler.addFilter(SensitiveDataFilter())

        component_map = {
            "bellone.application": "application.log",
            "bellone.plc": "plc.log",
            "bellone.mqtt": "mqtt.log",
            "bellone.sqlite": "sqlite.log",
            "bellone.cloud_sync": "cloud_sync.log",
        }

        for logger_name, log_filename in component_map.items():
            logger = logging.getLogger(logger_name)
            logger.setLevel(file_level)
            # Prevent duplicate propagation to root logger
            logger.propagate = False

            # Clear existing handlers if re-initializing (e.g. in tests)
            for existing in list(logger.handlers):
                try:
                    existing.close()
                except Exception:
                    pass
                logger.removeHandler(existing)

            component_handler = _create_rotating_handler(
                log_filename, file_level, formatter
            )
            logger.addHandler(component_handler)
            logger.addHandler(error_handler)
            logger.addHandler(console_handler)

        _INITIALIZED = True


def get_logger(component: str) -> logging.Logger:
    """
    Return the logger for a Bellone component:
    'application', 'plc', 'mqtt', 'sqlite', or 'cloud_sync'.
    """
    if not _INITIALIZED:
        setup_logging()
    name = component if component.startswith("bellone.") else f"bellone.{component}"
    return logging.getLogger(name)
