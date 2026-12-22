"""``ClusterRuntime``: per-node glue for roles, workers, readiness and status."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from app.cluster.config import ClusterConfig
from app.cluster.snapshots import read_json, read_published_versions
from app.db import resolve_db_path
from app.logging_utils import get_logger

LOGGER = get_logger("cluster.runtime")

# A supervisor status file older than this is reported as "stale".
TUNNEL_STATUS_MAX_AGE = 30.0


class ClusterRuntime:
    def __init__(
        self,
        settings,
        config: ClusterConfig,
        *,
        async_transport=None,
        sync_transport=None,
        start_workers: bool = True,
    ) -> None:
        self.settings = settings
        self.config = config
        self.start_workers = start_workers
        self.started_at = time.time()
        self.lifespan_ready = False
        self.primary_client = None
        self.monitor = None
        self.introspector = None
        self.publisher = None
        self.store = None
        self.synchronizer = None
        self.shipper = None

        if config.is_replica:
            from app.cluster.analytics import AnalyticsShipper
            from app.cluster.primary import (
                PrimaryClient,
                PrimaryMonitor,
                TokenIntrospector,
            )
            from app.cluster.replica_sync import GenerationStore, ReplicaSynchronizer

            self.primary_client = PrimaryClient(
                config, async_transport=async_transport, sync_transport=sync_transport
            )
            self.monitor = PrimaryMonitor(config, self.primary_client)
            self.introspector = TokenIntrospector(config, self.primary_client, self.monitor)
            self.store = GenerationStore(settings, config.generations_dir)
            self.synchronizer = ReplicaSynchronizer(
                config, settings, self.primary_client, self.store
            )
            self.shipper = AnalyticsShipper(
                config, self.primary_client, config.analytics_spool_path, monitor=self.monitor
            )
            self.monitor.add_listener(self._on_primary_state_change)
        elif config.internal_api_enabled:
            from app.cluster.snapshots import SnapshotPublisher

            self.publisher = SnapshotPublisher(
                settings,
                config.snapshots_dir,
                node_id=config.node_id,
                exact_reconcile=self._exact_reconcile,
            )

    # -- role helpers ------------------------------------------------------------
    @property
    def is_app_data_authority(self) -> bool:
        """True where app.db may be read and written: the primary only."""
        return self.config.is_primary

    @property
    def analytics_db_path(self) -> Path:
        if self.config.is_replica:
            return self.config.analytics_spool_path
        return Path(self.settings.app_db_path)

    def auth_token_resolver(self, _settings, token: str):
        """Replacement for ``authenticate_token`` on replicas: cache only, never
        app.db, never blocking. The middleware fills the cache."""
        if self.introspector is None:
            return None
        _hit, principal = self.introspector.cached(token)
        return principal

    def _exact_reconcile(self) -> None:
        from app.main import _reconcile_database_versions

        _reconcile_database_versions(self.settings, exact=True)

    def _on_primary_state_change(self, old: str, new: str) -> None:
        if new == "available" and self.synchronizer is not None:
            self.synchronizer.wake()

    # -- lifecycle ---------------------------------------------------------------
    def startup(self) -> None:
        if self.config.is_replica:
            assert self.store is not None
            loaded = self.store.load()
            LOGGER.info(
                "replica starting node_id=%s active_generation=%s",
                self.config.node_id,
                loaded,
            )
            if self.start_workers:
                self.monitor.start()
                self.synchronizer.start()
                self.shipper.start()
        else:
            LOGGER.info(
                "primary starting node_id=%s internal_api=%s",
                self.config.node_id,
                self.config.internal_api_enabled,
            )

    def after_static_change(self) -> None:
        """Primary scheduler hook: publish a snapshot matching current versions."""
        if self.publisher is None:
            return
        try:
            self.publisher.ensure_current()
        except Exception as exc:
            LOGGER.exception("static snapshot publish failed: %s", exc)

    def shutdown(self) -> None:
        for worker in (self.shipper, self.synchronizer, self.monitor):
            if worker is not None:
                try:
                    worker.stop()
                except Exception:  # pragma: no cover - best effort
                    LOGGER.exception("cluster worker stop failed")
        if self.store is not None:
            self.store.clear_overrides()
        if self.primary_client is not None:
            self.primary_client.close()

    async def ashutdown(self) -> None:
        if self.primary_client is not None:
            await self.primary_client.aclose()

    # -- health ------------------------------------------------------------------
    def readiness(self) -> tuple[bool, list[str]]:
        reasons: list[str] = []
        if not self.lifespan_ready:
            reasons.append("starting")
        if self.config.is_replica:
            if self.store is None or self.store.active is None:
                reasons.append("no_static_generation")
        if not resolve_db_path(self.settings.db_path).is_file():
            reasons.append("static_db_missing")
        return (not reasons, reasons)

    def mode(self) -> str:
        if self.config.is_primary:
            return "normal"
        return "normal" if self.monitor is not None and self.monitor.is_available() else "guest"

    def _static_status(self) -> dict[str, Any]:
        if self.config.is_replica:
            store = self.store
            manifest = store.manifest(store.active) if store and store.active else None
            sync = self.synchronizer.status() if self.synchronizer else {}
            return {
                "generation": store.active if store else None,
                "versions": {
                    item["name"]: item["version"] for item in (manifest or {}).get("files", [])
                },
                "activated_at": _int_or_none(store.activated_at if store else None),
                "last_sync_at": _int_or_none(sync.get("last_success_at")),
                "last_sync_attempt_at": _int_or_none(sync.get("last_attempt_at")),
                "last_error": sync.get("last_error"),
                "last_error_at": _int_or_none(sync.get("last_error_at")),
                "consecutive_failures": sync.get("consecutive_failures", 0),
            }
        versions: dict[str, int] = {}
        try:
            versions = {
                name: info["version"]
                for name, info in read_published_versions(Path(self.settings.db_path)).items()
            }
        except Exception:
            pass
        publisher = self.publisher
        return {
            "generation": publisher.current_generation if publisher else None,
            "versions": versions,
            "last_snapshot_at": _int_or_none(publisher.last_built_at if publisher else None),
            "last_error": publisher.last_error if publisher else None,
        }

    def tunnel_status(self) -> dict[str, Any]:
        path = self.config.supervisor_status_file
        if path is None:
            return {"supervised": False}
        payload = read_json(Path(path))
        if not payload:
            return {"supervised": True, "state": "unknown"}
        updated_at = payload.get("updated_at")
        stale = not isinstance(updated_at, (int, float)) or (time.time() - updated_at) > TUNNEL_STATUS_MAX_AGE
        connector = payload.get("connector") if isinstance(payload.get("connector"), dict) else {}
        return {
            "supervised": True,
            "state": "stale" if stale else payload.get("state", "unknown"),
            "connector_running": bool(connector.get("running")),
            "connector_restarts": connector.get("restarts"),
            "connector_start_error": connector.get("last_start_error"),
            "last_exit": connector.get("last_exit"),
            "updated_at": _int_or_none(updated_at),
        }

    def service_status(self) -> dict[str, Any]:
        ready, reasons = self.readiness()
        mode = self.mode()
        accounts_available = self.config.is_primary or mode == "normal"
        status: dict[str, Any] = {
            "role": self.config.role,
            "node_id": self.config.node_id,
            "mode": mode,
            "ready": ready,
            "not_ready_reasons": reasons,
            "uptime_seconds": int(time.time() - self.started_at),
            "capabilities": {
                "public_transit": True,
                "realtime": True,
                "static_downloads": "no_static_generation" not in reasons,
                "accounts": accounts_available,
                "cloud_sync": accounts_available,
                "announcements": accounts_available,
                "feedback": accounts_available,
                "push_registration": accounts_available,
                "personal_mcp": accounts_available,
            },
            "static": self._static_status(),
            "tunnel": self.tunnel_status(),
        }
        if self.monitor is not None:
            snapshot = self.monitor.snapshot()
            now = time.monotonic()
            status["primary"] = {
                "state": snapshot.state,
                "state_age_seconds": int(now - snapshot.since),
                "last_success_seconds_ago": (
                    int(now - snapshot.last_success_at) if snapshot.last_success_at else None
                ),
                "last_error": snapshot.last_error,
            }
        else:
            status["primary"] = {"state": "self"}
        if self.shipper is not None:
            shipper = self.shipper.status()
            status["analytics"] = {
                "pending_rows": shipper["pending_rows"],
                "dropped_rows": shipper["dropped_rows"],
                "last_error": shipper["last_error"],
            }
        return status

    def internal_status(self) -> dict[str, Any]:
        return {
            "role": self.config.role,
            "node_id": self.config.node_id,
            "static_generation": self.publisher.current_generation if self.publisher else None,
        }


def _int_or_none(value) -> int | None:
    return int(value) if isinstance(value, (int, float)) else None
