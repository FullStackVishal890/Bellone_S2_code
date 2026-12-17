"""
Legacy sync entrypoint kept for compatibility.
Delegates to cloud_sync.CloudSyncService using Bellone SQLite -> AWS MySQL.
"""

import cloud_sync
from logger_config import get_logger

sync_log = get_logger("cloud_sync")


def sync_records() -> dict:
    """Run one local SQLite -> AWS MySQL sync cycle."""
    try:
        service = cloud_sync.CloudSyncService()
        return service.sync_once()
    except Exception as exc:
        sync_log.error(f"Error in sync_records: {exc}", exc_info=True)
        return {"uploaded": 0, "failed": 0, "cloud_healthy": False}
