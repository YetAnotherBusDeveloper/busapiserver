"""Background dispatcher for arrival reminders, trip-request expiry and the
housekeeping of route shares and MCP confirmation records.

Started only where ``ClusterRuntime.is_app_data_authority`` is true (the
primary): it reads and writes app.db, and a second copy on a replica would
double-deliver. It reads realtime data through the same ``RealtimeService``
the API uses. Batch only due routes, reusing the cache and city refresh locks.
The display-only ``prefer_cached`` path can return a stale preview every tick
when the engine interval is longer than the cache TTL.
"""

from __future__ import annotations

import threading

from app.config import Settings
from app.db import get_connection
from app.logging_utils import get_logger

from .common import now_seconds
from .mcp_access import purge_stale_records
from .reminders import BatchSnapshotProvider, SnapshotProvider, evaluate_reminders
from .trips import expire_trip_requests

LOGGER = get_logger("integrations.engine")


class IntegrationEngine:
    def __init__(
        self,
        settings: Settings,
        snapshot_provider: SnapshotProvider | None = None,
        *,
        batch_snapshot_provider: BatchSnapshotProvider | None = None,
        interval_seconds: float | None = None,
    ) -> None:
        self.settings = settings
        self.snapshot_provider = snapshot_provider
        self.batch_snapshot_provider = batch_snapshot_provider
        self.interval_seconds = max(5.0, interval_seconds or settings.reminder_engine_interval_seconds)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def tick(self) -> None:
        try:
            result = evaluate_reminders(
                self.settings, self.snapshot_provider, batch_snapshot_provider=self.batch_snapshot_provider,
            )
            if result.fired or result.expired:
                LOGGER.info(
                    "reminders evaluated=%s fired=%s expired=%s",
                    result.evaluated,
                    result.fired,
                    result.expired,
                )
        except Exception:
            LOGGER.exception("reminder evaluation failed")
        try:
            expire_trip_requests(self.settings)
        except Exception:
            LOGGER.exception("trip request expiry failed")
        try:
            with get_connection(self.settings.app_db_path) as connection:
                purge_stale_records(connection, now=now_seconds())
                connection.commit()
        except Exception:
            LOGGER.exception("stale record purge failed")

    def _run(self) -> None:
        while not self._stop.wait(self.interval_seconds):
            self.tick()

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, daemon=True, name="integration-engine")
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
