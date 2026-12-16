"""
Independent background cloud synchronization worker for Bellone (Screen 3).

Runs on a 5-minute schedule in a separate daemon thread so cloud outages,
internet disconnects, or MySQL slowdowns NEVER block PLC data collection.

Workflow per cycle:
    1. Query pending counts from local SQLite (sync_status = 0)
    2. Read pending batches from pump_records, diesel_fuel_records, alert_records
    3. Upload idempotently to AWS RDS MySQL (per-row commit confirmation)
    4. Mark ONLY confirmed records as synced (sync_status = 1)
    5. Retain failed records for future retries with exponential backoff
    6. Periodically checkpoint SQLite WAL and prune old ALREADY-SYNCED rows
"""

import threading
import time

import database as cloud_db
from local_sqlite import LocalSQLiteStore, get_sqlite_store
from logger_config import get_logger

sync_log = get_logger("cloud_sync")

DEFAULT_SYNC_INTERVAL_SECONDS = 300  # 5 minutes
DEFAULT_BATCH_SIZE = 100
MAX_BATCHES_PER_CYCLE = 10
MIN_BACKOFF_SECONDS = 30
MAX_BACKOFF_SECONDS = 300
MAINTENANCE_EVERY_N_CYCLES = 12  # ~1 hour when running every 5 minutes


class CloudSyncService:
    """Background worker that synchronizes local SQLite data to AWS MySQL."""

    def __init__(
        self,
        sqlite_store: LocalSQLiteStore | None = None,
        sync_interval_seconds: int = DEFAULT_SYNC_INTERVAL_SECONDS,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ):
        self.store = sqlite_store or get_sqlite_store()
        self.sync_interval_seconds = int(sync_interval_seconds)
        self.batch_size = int(batch_size)
        self.stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._cycle_count = 0
        self._consecutive_failures = 0

    def start(self) -> None:
        """Start the background synchronization thread (idempotent)."""
        if self._thread and self._thread.is_alive():
            return
        self.stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="CloudSyncWorker",
            daemon=True,
        )
        self._thread.start()
        sync_log.info(
            f"CloudSyncWorker started (interval={self.sync_interval_seconds}s, "
            f"batch_size={self.batch_size})."
        )

    def stop(self, timeout: float = 10.0) -> None:
        """Signal the background worker to stop and wait cleanly."""
        sync_log.info("Stopping CloudSyncWorker...")
        self.stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        sync_log.info("CloudSyncWorker stopped.")

    def is_running(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def _sync_table(self, local_table: str, upload_fn) -> tuple[int, int, bool]:
        """
        Sync pending records from one SQLite table in bounded batches.
        Returns (uploaded_count, failed_count, cloud_healthy).
        """
        uploaded_total = 0
        failed_total = 0
        cloud_healthy = True

        for _ in range(MAX_BATCHES_PER_CYCLE):
            if self.stop_event.is_set():
                break

            pending_rows = self.store.get_pending_records(local_table, limit=self.batch_size)
            if not pending_rows:
                break

            succeeded_ids, failed_items, healthy = upload_fn(
                pending_rows, stop_event=self.stop_event
            )

            if succeeded_ids:
                if self.store.mark_records_synced(local_table, succeeded_ids):
                    uploaded_total += len(succeeded_ids)
                else:
                    sync_log.error(
                        f"Uploaded {len(succeeded_ids)} rows from {local_table} to cloud, "
                        "but failed to mark them synced in SQLite; will skip safely on next sync."
                    )

            for failed_id, err_msg in failed_items:
                self.store.record_sync_failure(local_table, failed_id, err_msg)
                failed_total += 1

            if not healthy:
                cloud_healthy = False
                break

            # Stop early if fewer than a full batch remained
            if len(pending_rows) < self.batch_size:
                break

        return uploaded_total, failed_total, cloud_healthy

    def sync_once(self) -> dict:
        """
        Execute one full synchronization cycle across all Bellone local tables.
        Returns summary metrics for logging and testing.
        """
        self._cycle_count += 1
        start_ts = time.monotonic()
        pending_before = self.store.get_pending_counts()
        total_pending_before = sum(pending_before.values())

        summary = {
            "cycle": self._cycle_count,
            "pending_before": total_pending_before,
            "uploaded": 0,
            "failed": 0,
            "cloud_healthy": True,
        }

        if total_pending_before == 0:
            sync_log.info(
                f"Sync cycle #{self._cycle_count}: 0 pending records; skipping cloud connection."
            )
            self._consecutive_failures = 0
            self._maybe_run_maintenance()
            return summary

        sync_log.info(
            f"Sync cycle #{self._cycle_count} started. Pending records: {pending_before}"
        )

        sync_targets = [
            ("pump_records", cloud_db.sync_pump_rows),
            ("diesel_fuel_records", cloud_db.sync_diesel_rows),
            ("alert_records", cloud_db.sync_alert_rows),
        ]

        for local_table, upload_fn in sync_targets:
            if self.stop_event.is_set():
                break
            uploaded, failed, healthy = self._sync_table(local_table, upload_fn)
            summary["uploaded"] += uploaded
            summary["failed"] += failed
            if not healthy:
                summary["cloud_healthy"] = False
                break

        elapsed = time.monotonic() - start_ts
        pending_after = self.store.get_pending_counts()
        summary["pending_after"] = sum(pending_after.values())

        if summary["cloud_healthy"] and summary["failed"] == 0:
            self._consecutive_failures = 0
            sync_log.info(
                f"Sync cycle #{self._cycle_count} completed in {elapsed:.2f}s: "
                f"uploaded={summary['uploaded']}, remaining_pending={summary['pending_after']}."
            )
        else:
            self._consecutive_failures += 1
            sync_log.warning(
                f"Sync cycle #{self._cycle_count} finished with issues in {elapsed:.2f}s: "
                f"uploaded={summary['uploaded']}, failed={summary['failed']}, "
                f"remaining_pending={summary['pending_after']}, "
                f"consecutive_failures={self._consecutive_failures}."
            )

        self._maybe_run_maintenance()
        return summary

    def _maybe_run_maintenance(self) -> None:
        if self._cycle_count % MAINTENANCE_EVERY_N_CYCLES == 0:
            self.store.cleanup_old_synced_records()
            self.store.run_wal_checkpoint()

    def _compute_next_wait(self, cycle_summary: dict) -> float:
        if cycle_summary.get("cloud_healthy", True):
            return float(self.sync_interval_seconds)

        # Capped exponential backoff on cloud/internet failures (30s -> 60s -> 120s -> 240s -> 300s)
        backoff = min(
            MAX_BACKOFF_SECONDS,
            MIN_BACKOFF_SECONDS * (2 ** max(0, self._consecutive_failures - 1)),
        )
        sync_log.info(
            f"Retrying cloud sync in {backoff}s (failure streak={self._consecutive_failures})."
        )
        return float(backoff)

    def _run_loop(self) -> None:
        # Brief initial delay so main PLC loop initializes smoothly first
        if self.stop_event.wait(5.0):
            return

        while not self.stop_event.is_set():
            wait_seconds = float(self.sync_interval_seconds)
            try:
                summary = self.sync_once()
                wait_seconds = self._compute_next_wait(summary)
            except Exception as exc:
                self._consecutive_failures += 1
                sync_log.error(
                    f"Unhandled exception in CloudSyncWorker cycle: {exc}",
                    exc_info=True,
                )
                wait_seconds = float(
                    min(
                        MAX_BACKOFF_SECONDS,
                        MIN_BACKOFF_SECONDS * (2 ** max(0, self._consecutive_failures - 1)),
                    )
                )

            if self.stop_event.wait(wait_seconds):
                break
