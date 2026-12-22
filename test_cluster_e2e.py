"""End to end: a primary and two replicas as real HTTP servers.

Covers version-consistent static replication, forwarding, OAuth across nodes,
analytics shipping, a primary outage (guest mode) and automatic recovery.
"""

from __future__ import annotations

import os
import secrets
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import httpx
import uvicorn

from app.auth_service import OAuthIdentity
from app.db import DOWNLOAD_VERSION_TABLES, hash_tables, set_db_path_overrides
from app.integrations.service_auth import hash_service_token
from app.main import create_app
from app.rate_limit import reset_rate_limit_state
from cluster_test_utils import (
    make_settings,
    primary_config,
    replica_config,
    seed_account,
    seed_static,
)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class ServerThread:
    def __init__(self, app, port: int) -> None:
        self.app = app
        self.port = port
        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", lifespan="on")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def start(self) -> "ServerThread":
        self.thread.start()
        deadline = time.monotonic() + 30
        while not self.server.started:
            if time.monotonic() > deadline or not self.thread.is_alive():
                raise RuntimeError("server did not start")
            time.sleep(0.05)
        return self

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=30)


def _wait(condition, timeout: float = 30.0, message: str = "condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = condition()
            if last:
                return last
        except httpx.HTTPError as exc:
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"timed out waiting for {message}; last={last!r}")


@unittest.skipIf(os.getenv("SKIP_CLUSTER_E2E"), "SKIP_CLUSTER_E2E set")
class ClusterEndToEndTests(unittest.TestCase):
    def setUp(self) -> None:
        reset_rate_limit_state()
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        root = Path(self._tmp.name)
        self.bot_token = secrets.token_urlsafe(24)
        self.primary_settings = make_settings(
            root / "primary",
            discord_oauth_client_id="client-id",
            discord_oauth_client_secret="client-secret",
            discord_bot_service_token_hashes=(hash_service_token(self.bot_token),),
        )
        seed_static(self.primary_settings)
        self.user_token = seed_account(self.primary_settings.app_db_path, role="user")
        self.admin_token = seed_account(self.primary_settings.app_db_path, role="admin")
        self.primary_port = _free_port()
        self.primary_cfg = primary_config(root / "primary")
        self.servers: list[ServerThread] = []
        self.primary = self._start_primary()

        primary_url = f"http://127.0.0.1:{self.primary_port}"
        self.replicas = []
        for node in ("r1", "r2"):
            settings = make_settings(root / node)
            config = replica_config(root / node, primary_url=primary_url, node_id=node)
            server = ServerThread(create_app(settings, cluster_config=config), _free_port()).start()
            self.servers.append(server)
            self.replicas.append((settings, server))
        self.r1 = httpx.Client(base_url=f"http://127.0.0.1:{self.replicas[0][1].port}", timeout=10)
        self.r2 = httpx.Client(base_url=f"http://127.0.0.1:{self.replicas[1][1].port}", timeout=10)
        self.p = httpx.Client(base_url=primary_url, timeout=10)
        for client in (self.r1, self.r2):
            _wait(lambda c=client: c.get("/health/ready").status_code == 200, 60, "replica ready")

    def tearDown(self) -> None:
        for client in (self.r1, self.r2, self.p):
            client.close()
        for server in reversed(self.servers):
            server.stop()
        set_db_path_overrides(None)
        reset_rate_limit_state()
        self._tmp.cleanup()

    def _start_primary(self) -> ServerThread:
        app = create_app(self.primary_settings, cluster_config=self.primary_cfg)
        server = ServerThread(app, self.primary_port).start()
        self.servers.append(server)
        _wait(lambda: app.state.cluster.publisher.current_generation, 60, "primary snapshot")
        return server

    def _primary_analytics_paths(self) -> list[str]:
        with closing(sqlite3.connect(self.primary_settings.app_db_path)) as connection:
            return [row[0] for row in connection.execute("SELECT path FROM request_analytics")]

    def test_cluster_lifecycle(self) -> None:
        auth = {"Authorization": f"Bearer {self.user_token}"}
        admin = {"Authorization": f"Bearer {self.admin_token}"}

        # -- static data: same versions everywhere, served by the replica -------
        primary_version = self.p.get("/api/v1/database/main/version").json()
        for client in (self.r1, self.r2):
            self.assertEqual(client.get("/api/v1/database/main/version").json(), primary_version)
        download = self.r1.get("/downloads/bus.db")
        self.assertEqual(download.status_code, 200)
        copy = Path(self._tmp.name) / "downloaded.db"
        copy.write_bytes(download.content)
        with closing(sqlite3.connect(self.primary_settings.db_path)) as connection:
            expected_hash = connection.execute(
                "SELECT content_hash FROM database_versions WHERE name = 'download'"
            ).fetchone()[0]
        self.assertEqual(hash_tables(copy, DOWNLOAD_VERSION_TABLES), expected_hash)
        self.assertEqual(self.r1.get("/downloads/Taipei.db").status_code, 200)

        # -- forwarding -------------------------------------------------------
        me_direct = self.p.get("/api/v1/auth/me", headers=auth)
        me_forwarded = self.r1.get("/api/v1/auth/me", headers=auth)
        self.assertEqual(me_forwarded.status_code, 200)
        # Every authenticated request bumps the device's last_seen_at (whole
        # seconds), so the two answers may straddle a second boundary.
        direct, forwarded = me_direct.json(), me_forwarded.json()
        direct_seen = direct["device"].pop("last_seen_at")
        forwarded_seen = forwarded["device"].pop("last_seen_at")
        self.assertEqual(forwarded, direct)
        self.assertGreaterEqual(forwarded_seen, direct_seen)
        self.assertEqual(self.r1.get("/api/v1/auth/me").status_code, 401)
        loop = self.r1.get("/api/v1/auth/me", headers={"x-yabus-forwarded-by": "r2"})
        self.assertEqual(loop.status_code, 508)
        node_admin = self.r1.get("/api/v1/admin/eta-observations", headers=admin)
        self.assertEqual(node_admin.status_code, 200)
        self.assertEqual(self.r1.get("/api/v1/admin/eta-observations", headers=auth).status_code, 403)

        # -- OAuth across nodes: start on r1, callback lands on r2 ---------------
        start = self.r1.get(
            "/api/v1/auth/discord-start",
            params={"platform": "web", "device_key": "3f1c1d9e-7d8a-4b9c-9f0e-2a6b5c4d3e21"},
        )
        self.assertIn(start.status_code, (302, 303, 307))
        state = httpx.URL(start.headers["location"]).params["state"]
        identity = OAuthIdentity(
            provider="discord", provider_user_id="42", email=None, display_name="E2E", avatar_url=None
        )
        with mock.patch("app.auth_service._exchange_discord_code", return_value=identity):
            callback = self.r2.get(
                "/api/v1/auth/discord-callback", params={"code": "c", "state": state}
            )
        self.assertIn(callback.status_code, (302, 303, 307))
        self.assertNotIn("error", callback.headers["location"])
        with closing(sqlite3.connect(self.primary_settings.app_db_path)) as connection:
            linked = connection.execute(
                "SELECT COUNT(*) FROM account_oauth_identities WHERE provider_user_id = '42'"
            ).fetchone()[0]
        self.assertEqual(linked, 1)

        # Bot credentials are public API headers, not cluster credentials.
        # Only the primary knows the service token digest.
        bot = {"X-YABus-Service-Token": self.bot_token}
        acting = {**bot, "X-YABus-Discord-User": identity.provider_user_id}
        link = self.r1.post(
            "/api/v1/integrations/discord/link-requests", headers=bot,
            json={"discord_user_id": identity.provider_user_id},
        )
        self.assertEqual(link.status_code, 200)
        session = parse_qs(urlsplit(callback.headers["location"]).fragment)["token"][0]
        approved = self.r2.post(
            "/api/v1/account/integrations/link-requests/approve",
            headers={"Authorization": f"Bearer {session}"}, json={"code": link.json()["code"]},
        )
        self.assertEqual(approved.status_code, 200)
        for client in (self.p, self.r1, self.r2):
            status = client.get("/api/v1/account/integrations/status", headers=acting)
            self.assertEqual(status.status_code, 200)
            self.assertEqual(status.json()["via"], "service")
            self.assertEqual(client.get("/internal/v1/status", headers=acting).status_code, 404)

        # -- analytics from a replica reach the primary -----------------------
        self.assertEqual(self.r1.get("/api/v1/database/download/version").status_code, 200)
        _wait(
            lambda: "/api/v1/database/download/version" in self._primary_analytics_paths(),
            20,
            "replica analytics shipped",
        )

        # -- primary outage: guest mode --------------------------------------
        self.primary.stop()
        _wait(lambda: self.r1.get("/api/v1/service-status").json()["mode"] == "guest", 20, "guest mode")

        started = time.monotonic()
        down = self.r1.get("/api/v1/auth/me", headers=auth)
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(down.status_code, 503)
        self.assertEqual(down.json()["code"], "primary_unavailable")
        self.assertIn("retry-after", down.headers)
        self.assertEqual(self.r1.get("/api/v1/integrations/discord/events", headers=bot).status_code, 503)

        started = time.monotonic()
        public = self.r1.get("/api/v1/database/main/version", headers=auth)
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(public.status_code, 200)
        self.assertEqual(public.json(), primary_version)
        self.assertEqual(self.r1.get("/api/v1/admin/eta-observations", headers=admin).status_code, 503)
        self.assertEqual(self.r1.get("/health/ready").status_code, 200)
        self.assertEqual(self.r1.get("/downloads/bus.db").status_code, 200)
        status = self.r1.get("/api/v1/service-status").json()
        self.assertFalse(status["capabilities"]["accounts"])
        self.assertEqual(status["static"]["versions"]["main"], primary_version["version"])
        self.assertEqual(self.r1.get("/api/v1/database/Taipei/version").status_code, 200)

        # -- recovery -----------------------------------------------------------
        self.primary = self._start_primary()
        _wait(lambda: self.r1.get("/api/v1/service-status").json()["mode"] == "normal", 30, "recovery")
        again = self.r1.get("/api/v1/auth/me", headers=auth)
        self.assertEqual(again.status_code, 200, "the token must survive the outage")
        _wait(
            lambda: "/api/v1/database/Taipei/version" in self._primary_analytics_paths(),
            20,
            "spooled analytics shipped after recovery",
        )


if __name__ == "__main__":
    unittest.main()
