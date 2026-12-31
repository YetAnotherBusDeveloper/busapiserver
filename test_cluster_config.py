"""Cluster configuration, the route registry, primary monitoring and role workers."""

from __future__ import annotations

import asyncio
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

import httpx
from fastapi.testclient import TestClient
from starlette.routing import Mount

from app.cluster import routing
from app.cluster.config import ClusterConfig, ClusterConfigError
from app.cluster.primary import PrimaryClient, PrimaryMonitor, TokenIntrospector
from app.cluster.runtime import ClusterRuntime
from app.db import set_db_path_overrides
from app.main import create_app
from cluster_test_utils import (
    INTERNAL_TOKEN,
    make_settings,
    primary_config,
    replica_config,
)


def _iter_paths(routes, prefix=""):
    for route in routes:
        original = getattr(route, "original_router", None)
        if original is not None:  # FastAPI >= 0.16x wraps included routers
            yield from _iter_paths(original.routes, prefix)
            continue
        if isinstance(route, Mount):
            app = route.app
            while not hasattr(app, "routes") and hasattr(app, "app"):
                app = app.app
            inner = getattr(app, "routes", None)
            if inner:
                yield from _iter_paths(inner, prefix + route.path)
            else:
                yield prefix + route.path + "/x", None
            continue
        path = getattr(route, "path", None)
        if path:
            yield prefix + path, getattr(route, "methods", None)


class RouteRegistryTests(unittest.TestCase):
    def test_every_registered_route_has_an_explicit_rule(self) -> None:
        app = create_app()
        unmatched = []
        for path, methods in _iter_paths(app.routes):
            concrete = path.replace("{rest:path}", "a/b").replace(":path}", "}")
            concrete = concrete.replace("{", "").replace("}", "")
            for method in sorted(methods or {"GET"}):
                if routing.match_rule(concrete, method) is None:
                    unmatched.append((method, path))
        self.assertEqual(unmatched, [], "add these to app/cluster/routing.ROUTE_RULES")

    def test_app_data_routes_are_primary(self) -> None:
        for path in (
            "/api/v1/auth/me", "/api/v1/auth/discord-callback", "/api/v1/auth/google-native",
            "/api/v1/account/sync", "/api/v1/account/sync/favorites", "/api/v1/account/reminders",
            "/api/v1/admin/users", "/api/v1/admin/static-sync", "/api/v1/announcements",
            "/api/v1/announcements/3/reactions/toggle", "/api/v1/feedback", "/api/v1/push/fcm-token",
            "/account", "/admin/user_manage", "/mcp", "/token", "/authorize", "/register", "/revoke",
            "/oauth/consent", "/oauth/login/discord", "/.well-known/oauth-authorization-server",
            "/.well-known/oauth-protected-resource/mcp",
            # Discord bot integration (service clients + per-account APIs)
            "/api/v1/integrations/discord/link-requests", "/api/v1/integrations/discord/events",
            "/api/v1/integrations/discord/events/ack", "/api/v1/account/integrations/links/3",
            "/api/v1/account/favorites", "/api/v1/account/devices/targets",
            "/api/v1/account/devices/current/push", "/api/v1/account/trip-requests/tr_x/status",
            "/api/v1/account/reminders/5",
        ):
            self.assertIs(routing.classify(path, "GET"), routing.Policy.PRIMARY, path)

    def test_public_and_node_routes_stay_local(self) -> None:
        for path in (
            "/api/v1/routes/TPE100/realtime", "/api/v1/batchroutes/TPE1,TPE2/realtime",
            "/downloads/bus.db", "/downloads/Taipei.db", "/api/v1/database/main/version",
            "/api/v1/push/public-config", "/mcp/public", "/auth", "/", "/info/docs",
            "/api/v1/metro/lines", "/unknown/path",
        ):
            self.assertIs(routing.classify(path), routing.Policy.PUBLIC, path)
        self.assertIs(routing.classify("/health/ready"), routing.Policy.NODE)
        self.assertIs(routing.classify("/internal/v1/status"), routing.Policy.NODE)
        self.assertIs(routing.classify("/api/v1/admin/eta-observations"), routing.Policy.NODE_ADMIN)


class ConfigTests(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = make_settings(Path(tempfile.mkdtemp()))

    def _from_env(self, **env):
        keys = (
            "SERVER_ROLE", "SERVER_NODE_ID", "PRIMARY_SERVER_URL", "PRIMARY_INTERNAL_TOKEN",
            "REPLICA_SYNC_INTERVAL", "CLUSTER_PUBLIC_HOSTNAMES", "PRIMARY_ALLOW_INSECURE_HTTP",
        )
        clean = {key: "" for key in keys}
        clean.update(env)
        with mock.patch.dict(os.environ, clean):
            return ClusterConfig.from_env(self.settings)

    def test_default_is_a_single_primary(self) -> None:
        config = self._from_env()
        self.assertTrue(config.is_primary)
        self.assertEqual(config.node_id, "1")
        self.assertFalse(config.internal_api_enabled)
        self.assertEqual(config.replica_sync_interval, 300.0)

    def test_valid_replica(self) -> None:
        config = self._from_env(
            SERVER_ROLE="replica", SERVER_NODE_ID="2", PRIMARY_SERVER_URL="https://primary.internal.example/",
            PRIMARY_INTERNAL_TOKEN=INTERNAL_TOKEN, REPLICA_SYNC_INTERVAL="120",
        )
        self.assertTrue(config.is_replica)
        self.assertEqual(config.primary_url, "https://primary.internal.example")
        self.assertNotIn(INTERNAL_TOKEN, repr(config))

    def test_invalid_replica_configurations_are_rejected(self) -> None:
        base = dict(SERVER_ROLE="replica", PRIMARY_INTERNAL_TOKEN=INTERNAL_TOKEN)
        public_host = self.settings.app_public_base_url
        cases = {
            "missing url": dict(base),
            "missing token": dict(SERVER_ROLE="replica", PRIMARY_SERVER_URL="https://p.internal"),
            "short token": dict(base, PRIMARY_SERVER_URL="https://p.internal", PRIMARY_INTERNAL_TOKEN="short"),
            "shared public hostname": dict(base, PRIMARY_SERVER_URL=public_host),
            "listed public hostname": dict(
                base, PRIMARY_SERVER_URL="https://bus.example.org", CLUSTER_PUBLIC_HOSTNAMES="bus.example.org"
            ),
            "credentials": dict(base, PRIMARY_SERVER_URL="https://u:p@p.internal"),
            "query": dict(base, PRIMARY_SERVER_URL="https://p.internal/?a=1"),
            "path": dict(base, PRIMARY_SERVER_URL="https://p.internal/api"),
            "plain http on public host": dict(base, PRIMARY_SERVER_URL="http://p.example.com"),
            "bad scheme": dict(base, PRIMARY_SERVER_URL="ftp://p.internal"),
            "bad role": dict(SERVER_ROLE="secondary"),
            "bad node id": dict(SERVER_NODE_ID="../x"),
            "interval too small": dict(REPLICA_SYNC_INTERVAL="5"),
        }
        for name, env in cases.items():
            with self.subTest(name), self.assertRaises(ClusterConfigError):
                self._from_env(**env)

    def test_plain_http_allowed_for_private_addresses(self) -> None:
        config = self._from_env(
            SERVER_ROLE="replica", PRIMARY_SERVER_URL="http://10.0.0.5:8000", PRIMARY_INTERNAL_TOKEN=INTERNAL_TOKEN
        )
        self.assertEqual(config.primary_url, "http://10.0.0.5:8000")


class MonitorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        self.responses: list = []

        def handler(request):
            item = self.responses.pop(0)
            if isinstance(item, Exception):
                raise item
            return item

        transport = httpx.MockTransport(handler)
        self.config = replica_config(self.root, primary_failure_threshold=2, primary_recovery_threshold=2)
        self.client = PrimaryClient(self.config, sync_transport=transport, async_transport=transport)
        self.monitor = PrimaryMonitor(self.config, self.client)

    def ok(self, role="primary"):
        return httpx.Response(200, json={"role": role, "node_id": "p1"})

    def test_hysteresis(self) -> None:
        self.responses = [self.ok(), httpx.ConnectError("x"), self.ok(), httpx.ConnectError("x"),
                          httpx.ConnectTimeout("x"), self.ok(), self.ok()]
        states = [self.monitor.probe_once() for _ in range(7)]
        self.assertEqual(
            states,
            ["available", "available", "available", "available", "unavailable", "unavailable", "available"],
        )

    def test_wrong_role_or_token_is_misconfigured(self) -> None:
        self.responses = [self.ok(role="replica")]
        self.assertEqual(self.monitor.probe_once(), "misconfigured")
        self.responses = [httpx.Response(404)]
        self.assertEqual(self.monitor.probe_once(), "misconfigured")
        self.responses = [httpx.Response(508)]
        self.assertEqual(self.monitor.probe_once(), "misconfigured")

    def test_failed_probes_do_not_wake_their_own_retry_loop(self) -> None:
        self.responses = [
            httpx.Response(503), httpx.ConnectTimeout("timeout"),
            httpx.ConnectError("down"), httpx.Response(200, content=b"not JSON"),
        ]
        # Inspect the event at the wait boundary, without sleeping or racing
        # a real thread. A set event would bypass the configured interval.
        waits = []

        def wait(*, timeout):
            waits.append((timeout, self.monitor._wake.is_set()))
            if len(waits) == 4:
                self.monitor._stop.set()

        with mock.patch.object(self.monitor._wake, "wait", side_effect=wait):
            self.monitor._run()
        self.assertEqual(len(waits), 4)
        for interval, already_awake in waits:
            self.assertFalse(already_awake)
            self.assertGreater(interval, 0)
        self.monitor.record_failure("forwarding_failed")
        self.assertTrue(self.monitor._wake.is_set())

    def test_introspection_singleflight_and_cache(self) -> None:
        calls = []

        async def handler(request):
            calls.append(request)
            await asyncio.sleep(0.05)
            return httpx.Response(
                200, json={"active": True, "principal": {"account_id": 1, "device_id": 2, "token_id": 3, "role": "user"}}
            )

        client = PrimaryClient(self.config, async_transport=httpx.MockTransport(handler))
        self.monitor.record_success()
        introspector = TokenIntrospector(self.config, client, self.monitor)

        async def scenario():
            results = await asyncio.gather(*(introspector.resolve("tok") for _ in range(10)))
            cached = await introspector.resolve("tok")
            await client.aclose()
            return results, cached

        results, cached = asyncio.run(scenario())
        self.assertEqual(len(calls), 1)
        self.assertTrue(all(verified and principal.account_id == 1 for principal, verified in results))
        self.assertEqual(cached[0].role, "user")
        self.assertEqual(introspector.cached("tok")[0], True)
        # Guest mode: the cache is not used for anything.
        self.monitor.record_misconfigured("x")
        self.assertEqual(introspector.cached("tok"), (False, None))


class RoleWorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        set_db_path_overrides(None)
        self._tmp.cleanup()

    def test_partial_replica_startup_stops_workers_and_closes_clients(self) -> None:
        settings = make_settings(self.root)
        config = replica_config(self.root)
        app = create_app(settings, cluster_config=config)
        runtime = ClusterRuntime(
            settings, config, sync_transport=httpx.MockTransport(lambda request: httpx.Response(503))
        )
        self.addCleanup(runtime.shutdown)
        with (
            mock.patch("app.main.ClusterRuntime", return_value=runtime),
            mock.patch.object(runtime.shipper, "start", side_effect=RuntimeError("shipper failed")),
            mock.patch.object(runtime.primary_client, "aclose", wraps=runtime.primary_client.aclose) as close,
            mock.patch("app.main.shutdown_logging") as shutdown_logging,
            mock.patch("app.main.setup_logging"),
            self.assertRaisesRegex(RuntimeError, "shipper failed"),
            TestClient(app),
        ):
            self.fail("lifespan should not reach ready")
        self.assertIsNone(runtime.monitor._thread)
        self.assertIsNone(runtime.synchronizer._thread)
        self.assertFalse(runtime.lifespan_ready)
        close.assert_awaited_once()
        shutdown_logging.assert_called_once()

    def test_late_startup_failure_unwinds_previously_started_resources(self) -> None:
        settings = make_settings(self.root)
        config = replica_config(self.root)
        app = create_app(settings, cluster_config=config, cluster_options={"start_workers": False})
        collector = mock.Mock()
        collector.start.side_effect = RuntimeError("collector failed")
        with (
            mock.patch("app.main.setup_logging"),
            mock.patch("app.main.shutdown_logging"),
            mock.patch("app.main.build_collector", return_value=collector),
            mock.patch("app.main.AnalyticsWriter") as writer,
            mock.patch("app.main.TDXClient") as tdx,
            mock.patch.object(ClusterRuntime, "shutdown") as shutdown,
            mock.patch.object(ClusterRuntime, "ashutdown") as ashutdown,
            self.assertRaisesRegex(RuntimeError, "collector failed"),
            TestClient(app),
        ):
            self.fail("lifespan should not reach ready")
        writer.return_value.start.assert_called_once()
        writer.return_value.close.assert_called_once()
        tdx.return_value.close.assert_called_once()
        shutdown.assert_called_once()
        ashutdown.assert_awaited_once()

    def test_primary_lifespan_runs_scheduler_and_owns_app_db(self) -> None:
        settings = make_settings(self.root, reminder_engine_enabled=True)
        app = create_app(settings, cluster_config=primary_config(self.root))
        with mock.patch("app.main._reconcile_database_versions"), TestClient(app) as client:
            self.assertIsNotNone(app.state.scheduler_thread)
            self.assertTrue(app.state.scheduler_thread.is_alive())
            self.assertTrue(app.state.integration_engine._thread.is_alive())
            self.assertTrue(app.state.announcement_dispatcher._thread.is_alive())
            self.assertTrue(Path(settings.app_db_path).exists())
            self.assertFalse(hasattr(app.state, "auth_token_resolver"))
            self.assertEqual(Path(app.state.analytics_writer.db_path), Path(settings.app_db_path))
            self.assertEqual(client.get("/health/live").status_code, 200)
        self.assertFalse(app.state.integration_engine._thread.is_alive())
        self.assertFalse(app.state.announcement_dispatcher._thread.is_alive())
        self.assertFalse(app.state.scheduler_thread.is_alive())

    def test_scheduler_start_failure_unwinds_started_workers_and_preserves_the_error(self) -> None:
        settings = make_settings(self.root, reminder_engine_enabled=True)
        app = create_app(settings, cluster_config=primary_config(self.root))
        scheduler = mock.Mock()
        scheduler.start.side_effect = RuntimeError("scheduler start failed")
        with (
            mock.patch("app.main.threading", wraps=threading) as threads,
            mock.patch("app.main.setup_logging"),
            mock.patch("app.main.shutdown_logging") as shutdown_logging,
            mock.patch("app.main._embedded_tunnel_token", return_value=None),
            mock.patch("app.main.AnalyticsWriter") as writer,
            mock.patch("app.main.build_collector") as collector,
            mock.patch("app.main.IntegrationEngine") as engine,
            mock.patch("app.main.ClusterRuntime.shutdown") as shutdown,
            mock.patch("app.main.ClusterRuntime.ashutdown") as ashutdown,
        ):
            threads.Thread.return_value = scheduler
            with self.assertRaisesRegex(RuntimeError, "scheduler start failed"), TestClient(app):
                self.fail("startup unexpectedly succeeded")
        scheduler.join.assert_not_called()
        engine.return_value.start.assert_called_once()
        engine.return_value.stop.assert_called_once()
        collector.return_value.close.assert_called_once()
        writer.return_value.close.assert_called_once()
        shutdown.assert_called_once()
        ashutdown.assert_awaited_once()
        shutdown_logging.assert_called_once()
        self.assertFalse(app.state.cluster.lifespan_ready)

    def test_replica_lifespan_never_touches_app_db_or_runs_static_sync(self) -> None:
        settings = make_settings(self.root)
        config = replica_config(self.root, primary_url="http://127.0.0.1:9")
        app = create_app(settings, cluster_config=config, cluster_options={"start_workers": False})
        with mock.patch("app.main.sync_static") as sync, mock.patch(
            "app.main._reconcile_database_versions"
        ) as reconcile, TestClient(app) as client:
            self.assertIsNone(app.state.scheduler_thread)
            self.assertIsNone(app.state.integration_engine)
            self.assertIsNone(app.state.announcement_dispatcher)
            self.assertIsNotNone(app.state.auth_token_resolver)
            self.assertEqual(Path(app.state.analytics_writer.db_path), config.analytics_spool_path)
            ready = client.get("/health/ready")
            self.assertEqual(ready.status_code, 503)
            self.assertIn("no_static_generation", ready.json()["reasons"])
        sync.assert_not_called()
        reconcile.assert_not_called()
        self.assertFalse(Path(settings.app_db_path).exists())
        self.assertFalse(Path(settings.db_path).exists())


if __name__ == "__main__":
    unittest.main()
