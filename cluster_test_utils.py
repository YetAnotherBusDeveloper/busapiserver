"""Shared fixtures for the multi-server (cluster) tests. Not a test module."""

from __future__ import annotations

from contextlib import closing

import dataclasses
import hashlib
from pathlib import Path
import sqlite3
import time

import httpx

from app.cluster.config import ClusterConfig
from app.cluster.snapshots import manifest_etag
from app.config import get_settings
from app.db import (
    get_connection,
    export_download_db,
    init_app_db,
    init_city_db,
    init_db,
    refresh_database_versions,
)

INTERNAL_TOKEN = "cluster-test-internal-token-0123456789abcdef"


def make_settings(root: Path, **overrides):
    root = Path(root)
    (root / "downloads").mkdir(parents=True, exist_ok=True)
    values = dict(
        project_dir=root,
        db_path=root / "bus.db",
        download_db_path=root / "downloads" / "bus.db",
        app_db_path=root / "app.db",
        eta_observations_db_path=root / "eta_observations.db",
        cors_origins=(),
        tdx_cities=("Taipei",),
        eta_observations_enabled=False,
    )
    values.update(overrides)
    return dataclasses.replace(get_settings(), **values)


def seed_static(settings, routes=(("TPE100", "Route 100"),), *, city_stops=1) -> None:
    """A tiny but complete static dataset with published versions."""
    init_db(settings.db_path)
    with get_connection(settings.db_path) as connection:
        for routeid, name in routes:
            connection.execute(
                "INSERT OR REPLACE INTO routes (routeid, name, name_en) VALUES (?, ?, ?)",
                (routeid, name, name),
            )
            connection.execute(
                "INSERT OR REPLACE INTO paths (routeid, pathid, name, name_en) VALUES (?, 0, ?, ?)",
                (routeid, f"{name} out", f"{name} out"),
            )
        connection.commit()
    export_download_db(settings.db_path, settings.download_db_path)
    city_path = settings.city_db_path("Taipei")
    init_city_db(city_path)
    with closing(sqlite3.connect(city_path)) as city:
        city.execute("DELETE FROM stops")
        for index in range(city_stops):
            city.execute(
                "INSERT INTO stops VALUES (?, 0, ?, ?, ?, ?, 25.0, 121.5)",
                (routes[0][0], index, f"S{index}", f"Stop {index}", f"Stop {index}"),
            )
        city.commit()
    refresh_database_versions(
        settings.db_path,
        download_db_path=settings.download_db_path,
        city_db_paths={"Taipei": city_path},
        app_db_path=settings.app_db_path if Path(settings.app_db_path).exists() else None,
    )


def seed_account(app_db_path, *, role: str = "user", token: str | None = None) -> str:
    init_app_db(app_db_path)
    token = token or f"user-token-{role}-{time.time_ns()}"
    now = int(time.time())
    with closing(sqlite3.connect(app_db_path)) as connection:
        account_id = connection.execute(
            "INSERT INTO accounts (role, created_at, updated_at) VALUES (?, ?, ?)",
            (role, now, now),
        ).lastrowid
        device_id = connection.execute(
            "INSERT INTO account_devices (account_id, device_key, device_name, created_at, last_seen_at) "
            "VALUES (?, ?, 'test', ?, ?)",
            (account_id, f"device-{account_id}-{time.time_ns()}", now, now),
        ).lastrowid
        connection.execute(
            "INSERT INTO account_device_tokens (account_id, device_id, token_hash, created_at, last_used_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (account_id, device_id, hashlib.sha256(token.encode()).hexdigest(), now, now),
        )
        connection.commit()
    return token


def primary_config(root: Path, **overrides) -> ClusterConfig:
    values = dict(
        role="primary",
        node_id="p1",
        internal_token=INTERNAL_TOKEN,
        data_dir=Path(root) / "cluster",
        snapshot_check_interval=1.0,
    )
    values.update(overrides)
    return ClusterConfig(**values)


def replica_config(root: Path, primary_url: str = "http://primary.internal", **overrides) -> ClusterConfig:
    values = dict(
        role="replica",
        node_id="r1",
        primary_url=primary_url,
        internal_token=INTERNAL_TOKEN,
        data_dir=Path(root) / "cluster",
        replica_sync_interval=30.0,
        replica_sync_retry_base=0.2,
        replica_sync_retry_max=1.0,
        replica_activation_grace=0.2,
        primary_health_interval=0.3,
        primary_failure_threshold=1,
        primary_recovery_threshold=1,
        primary_connect_timeout=1.0,
        primary_request_timeout=5.0,
        introspection_timeout=1.0,
        analytics_ship_interval=0.3,
    )
    values.update(overrides)
    return ClusterConfig(**values)


class FakePrimaryClient:
    """Sync-only stand-in for PrimaryClient backed by an httpx transport."""

    def __init__(self, transport: httpx.BaseTransport, token: str = INTERNAL_TOKEN) -> None:
        self._client = httpx.Client(transport=transport, base_url="http://primary.internal")
        self._token = token

    def internal_headers(self) -> dict[str, str]:
        return {"x-yabus-internal-token": self._token}

    def get_sync(self) -> httpx.Client:
        return self._client

    def sync_request(self, method, path, *, timeout=None, **kwargs):
        headers = dict(kwargs.pop("headers", None) or {})
        headers.update(self.internal_headers())
        return self._client.request(method, path, headers=headers, **kwargs)

    def close(self) -> None:
        self._client.close()


def publisher_transport(publisher, *, mutate=None) -> httpx.MockTransport:
    """Serve a SnapshotPublisher's manifest and files like the internal API."""

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/internal/v1/static/manifest":
            manifest = publisher.manifest
            if manifest is None:
                return httpx.Response(404)
            etag = manifest_etag(manifest)
            if request.headers.get("if-none-match") == etag:
                return httpx.Response(304, headers={"etag": etag})
            return httpx.Response(200, json=manifest, headers={"etag": etag})
        prefix = "/internal/v1/static/generations/"
        if path.startswith(prefix):
            generation, _, relative = path[len(prefix):].partition("/")
            file_path = publisher.generation_file(generation, relative)
            if file_path is None:
                return httpx.Response(404)
            body = file_path.read_bytes()
            if mutate is not None:
                body = mutate(relative, body)
            return httpx.Response(200, content=body)
        return httpx.Response(404)

    return httpx.MockTransport(handler)
