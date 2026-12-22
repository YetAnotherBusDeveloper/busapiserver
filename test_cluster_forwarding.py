"""Replica forwarding, guest mode and primary-side internal authentication."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from urllib.parse import unquote

import httpx
from fastapi.testclient import TestClient

from app.cluster.middleware import _restore_forwarded_origin
from app.cluster.runtime import ClusterRuntime
from app.main import create_app
from app.rate_limit import reset_rate_limit_state
from cluster_test_utils import (
    INTERNAL_TOKEN,
    make_settings,
    primary_config,
    replica_config,
    seed_account,
)


class ReplicaHarness:
    """A replica app whose primary is an httpx MockTransport handler."""

    def __init__(self, root: Path, handler, **config_overrides) -> None:
        self.calls: list[httpx.Request] = []

        def recording(request: httpx.Request) -> httpx.Response:
            request.read()
            self.calls.append(request)
            return handler(request)

        self.settings = make_settings(root)
        self.config = replica_config(root, **config_overrides)
        transport = httpx.MockTransport(recording)
        self.app = create_app(self.settings, cluster_config=self.config)
        self.runtime = ClusterRuntime(
            self.settings, self.config, async_transport=transport, sync_transport=transport,
            start_workers=False,
        )
        self.runtime.lifespan_ready = True
        self.app.state.cluster = self.runtime
        self.app.state.auth_token_resolver = self.runtime.auth_token_resolver
        self.client = TestClient(self.app, follow_redirects=False)

    def primary_up(self) -> None:
        self.runtime.monitor.record_success()

    def primary_down(self) -> None:
        self.runtime.monitor.record_failure("connect_error")


def _introspection(role: str | None):
    if role is None:
        return {"active": False}
    return {"active": True, "principal": {"account_id": 7, "device_id": 3, "token_id": 9, "role": role}}


class ForwardingTests(unittest.TestCase):
    def setUp(self) -> None:
        reset_rate_limit_state()
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        reset_rate_limit_state()
        self._tmp.cleanup()

    def test_ambiguous_paths_are_rejected_before_forwarding(self) -> None:
        harness = ReplicaHarness(self.root, lambda request: httpx.Response(200))
        harness.primary_up()

        # Deliver the ASGI scope directly: an HTTP client's URL parser may
        # remove literal dot segments before the application sees them.
        async def ingress(scope, receive, send):
            scope.update(raw_path=raw_path, path=unquote(raw_path))
            await harness.app(scope, receive, send)

        client = TestClient(ingress, follow_redirects=False)
        for suffix in (
            b".", b"../me", b"%2e/me", b".%2E/me", b"%2e%2e%2fme",
            b"other%5C..%5Cme", b"%252e%252e/me", b"me%00", b"me%0a",
        ):
            raw_path = b"/api/v1/auth/" + suffix
            with self.subTest(suffix=suffix):
                self.assertEqual(client.get("/").status_code, 400)
        self.assertEqual(harness.calls, [])

    def test_forwarding_uses_the_classified_path_not_raw_path(self) -> None:
        harness = ReplicaHarness(self.root, lambda request: httpx.Response(200))
        harness.primary_up()
        path = "/api/v1/account/sync/台北.v2?#%"

        async def ingress(scope, receive, send):
            scope.update(raw_path=b"/unrelated", path=path)
            await harness.app(scope, receive, send)

        response = TestClient(ingress).get("/?x=1&x=2&next=..%2Fhere")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(harness.calls[0].url.path, path)
        self.assertEqual(harness.calls[0].url.query, b"x=1&x=2&next=..%2Fhere")

    def test_forwarded_request_and_response_are_preserved(self) -> None:
        def handler(request):
            return httpx.Response(
                201,
                headers=[
                    ("set-cookie", "a=1; Path=/; HttpOnly"),
                    ("set-cookie", "b=2; Path=/"),
                    ("location", "https://bus.example/account"),
                    ("x-custom", "kept"),
                    ("X-YABUS-Sync-Revision", "7"),
                    ("x-yabus-client-ip", "192.0.2.1"),
                    ("access-control-allow-origin", "*"),
                    ("x-yabus-served-by", "p1"),
                    ("content-type", "application/json"),
                ],
                content=b'{"ok": true}',
            )

        harness = ReplicaHarness(self.root, handler)
        harness.primary_up()
        response = harness.client.post(
            "/api/v1/feedback?lang=zh&x=1",
            content=b'{"message": "hi"}',
            headers={
                "Authorization": "Bearer user-token",
                "Cookie": "yabus_auth_token=cookie-token; other=1",
                "Content-Type": "application/json",
                "X-Client": "app/1.0",
                "x-yabus-internal-token": "spoofed",
                "x-yabus-unknown": "not a public header",
                "Host": "bus.example",
                "X-Forwarded-Proto": "https",
            },
        )
        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json(), {"ok": True})
        self.assertEqual(response.headers.get_list("set-cookie"), ["a=1; Path=/; HttpOnly", "b=2; Path=/"])
        self.assertEqual(response.headers["location"], "https://bus.example/account")
        self.assertEqual(response.headers["x-custom"], "kept")
        self.assertEqual(response.headers["x-yabus-sync-revision"], "7")
        self.assertNotIn("x-yabus-client-ip", response.headers)
        self.assertNotIn("access-control-allow-origin", response.headers)
        self.assertNotIn("x-yabus-served-by", response.headers)

        sent = harness.calls[0]
        self.assertEqual(sent.method, "POST")
        self.assertEqual(sent.url.path, "/api/v1/feedback")
        self.assertEqual(sent.url.query, b"lang=zh&x=1")
        self.assertEqual(sent.content, b'{"message": "hi"}')
        self.assertEqual(sent.headers["authorization"], "Bearer user-token")
        self.assertEqual(sent.headers["cookie"], "yabus_auth_token=cookie-token; other=1")
        self.assertEqual(sent.headers["x-client"], "app/1.0")
        self.assertEqual(sent.headers["x-forwarded-host"], "bus.example")
        self.assertEqual(sent.headers["x-forwarded-proto"], "https")
        self.assertEqual(sent.headers.get_list("x-yabus-internal-token"), [INTERNAL_TOKEN])
        self.assertNotIn("x-yabus-unknown", sent.headers)
        self.assertEqual(sent.headers["x-yabus-forwarded-by"], "r1")
        self.assertEqual(sent.headers["accept-encoding"], "identity")
        self.assertIn("cf-connecting-ip", sent.headers)

    def test_cookies_from_one_user_never_reach_another(self) -> None:
        def handler(request):
            return httpx.Response(
                200, headers={"set-cookie": "session=user-a; Path=/", "x-yabus-served-by": "p1"}
            )

        harness = ReplicaHarness(self.root, handler)
        harness.primary_up()
        harness.client.get("/api/v1/auth/me", headers={"Authorization": "Bearer a"})
        other = TestClient(harness.app, follow_redirects=False)
        other.get("/api/v1/auth/me")
        self.assertNotIn("cookie", harness.calls[1].headers)

    def test_redirects_are_passed_through_not_followed(self) -> None:
        harness = ReplicaHarness(
            self.root,
            lambda request: httpx.Response(
                307,
                headers={"location": "https://discord.com/oauth2/authorize?state=s", "x-yabus-served-by": "p1"},
            ),
        )
        harness.primary_up()
        response = harness.client.get("/api/v1/auth/discord-start")
        self.assertEqual(response.status_code, 307)
        self.assertEqual(response.headers["location"], "https://discord.com/oauth2/authorize?state=s")
        self.assertEqual(len(harness.calls), 1)

    def test_primary_errors_keep_their_status(self) -> None:
        harness = ReplicaHarness(
            self.root,
            lambda request: httpx.Response(
                401, json={"detail": "Authentication required."}, headers={"x-yabus-served-by": "p1"}
            ),
        )
        harness.primary_up()
        response = harness.client.get("/api/v1/auth/me")
        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json(), {"detail": "Authentication required."})

    def test_unreachable_primary_gives_503_and_guest_mode(self) -> None:
        def handler(request):
            raise httpx.ConnectError("refused")

        harness = ReplicaHarness(self.root, handler)
        response = harness.client.get("/api/v1/account/sync", headers={"Authorization": "Bearer t"})
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()["code"], "primary_unavailable")
        self.assertIn("retry-after", response.headers)
        self.assertEqual(harness.runtime.mode(), "guest")
        # Now short-circuited: no further attempt, no added latency.
        calls = len(harness.calls)
        response = harness.client.put("/api/v1/account/sync/favorites", json={})
        self.assertEqual(response.status_code, 503)
        self.assertEqual(len(harness.calls), calls)

    def test_proxy_error_without_primary_marker_counts_as_unavailable(self) -> None:
        harness = ReplicaHarness(self.root, lambda request: httpx.Response(502, text="Bad gateway"))
        harness.primary_up()
        response = harness.client.get("/api/v1/auth/me")
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()["code"], "primary_unavailable")

    def test_genuine_primary_503_is_passed_through(self) -> None:
        harness = ReplicaHarness(
            self.root,
            lambda request: httpx.Response(
                503, json={"detail": "Static sync busy"}, headers={"x-yabus-served-by": "p1"}
            ),
        )
        harness.primary_up()
        response = harness.client.post("/api/v1/admin/static-sync", json={})
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json(), {"detail": "Static sync busy"})
        self.assertEqual(harness.runtime.mode(), "normal")

    def test_forwarding_loop_is_refused(self) -> None:
        harness = ReplicaHarness(self.root, lambda request: httpx.Response(200))
        harness.primary_up()
        response = harness.client.get(
            "/api/v1/auth/me", headers={"x-yabus-forwarded-by": "r2", "x-yabus-internal-token": INTERNAL_TOKEN}
        )
        self.assertEqual(response.status_code, 508)
        self.assertEqual(response.json()["code"], "forwarding_loop_detected")
        self.assertEqual(harness.calls, [])

    def test_oversized_body_is_rejected_before_forwarding(self) -> None:
        harness = ReplicaHarness(
            self.root, lambda request: httpx.Response(200), forward_max_body_bytes=1024
        )
        harness.primary_up()
        response = harness.client.put("/api/v1/account/sync/favorites", content=b"x" * 2048)
        self.assertEqual(response.status_code, 413)
        self.assertEqual(harness.calls, [])


class GuestModeTests(unittest.TestCase):
    def setUp(self) -> None:
        reset_rate_limit_state()
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.role: str | None = "admin"
        self.fail = False

        def handler(request):
            if self.fail:
                raise httpx.ConnectTimeout("timeout")
            if request.url.path == "/internal/v1/auth/introspect":
                return httpx.Response(200, json=_introspection(self.role))
            return httpx.Response(200, json={"forwarded": True}, headers={"x-yabus-served-by": "p1"})

        self.harness = ReplicaHarness(self.root, handler)

    def tearDown(self) -> None:
        reset_rate_limit_state()
        self._tmp.cleanup()

    def test_replica_never_touches_local_app_db_for_tokens(self) -> None:
        self.harness.primary_up()
        with mock.patch("app.rate_limit.authenticate_token", side_effect=AssertionError("app.db used")), \
                mock.patch("app.auth_service.get_connection", side_effect=AssertionError("app.db used")):
            response = self.harness.client.get(
                "/api/v1/service-status", headers={"Authorization": "Bearer some-token"}
            )
        self.assertEqual(response.status_code, 200)
        self.assertFalse(Path(self.harness.settings.app_db_path).exists())

    def test_public_endpoint_with_unverifiable_token_is_anonymous_not_401(self) -> None:
        self.harness.primary_down()
        response = self.harness.client.get(
            "/api/v1/service-status", headers={"Authorization": "Bearer whatever"}
        )
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["mode"], "guest")
        self.assertFalse(body["capabilities"]["accounts"])
        self.assertTrue(body["capabilities"]["public_transit"])
        self.assertEqual(self.harness.calls, [])  # no waiting on the primary

    def test_node_admin_requires_fresh_verification(self) -> None:
        self.harness.primary_up()
        headers = {"Authorization": "Bearer admin-token"}
        ok = self.harness.client.get("/api/v1/admin/eta-observations", headers=headers)
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(ok.json(), {"enabled": False})

        # A cached admin answer is not enough once the primary is gone.
        self.harness.primary_down()
        refused = self.harness.client.get("/api/v1/admin/eta-observations", headers=headers)
        self.assertEqual(refused.status_code, 503)
        self.assertEqual(refused.json()["code"], "primary_unavailable")

    def test_node_admin_with_failing_introspection_is_503_not_401(self) -> None:
        self.harness.primary_up()
        self.fail = True
        response = self.harness.client.get(
            "/api/v1/admin/eta-observations", headers={"Authorization": "Bearer admin-token"}
        )
        self.assertEqual(response.status_code, 503)
        self.assertEqual(self.harness.runtime.mode(), "guest")

    def test_node_admin_rejects_non_admin_and_anonymous(self) -> None:
        self.harness.primary_up()
        self.role = "user"
        response = self.harness.client.get(
            "/api/v1/admin/eta-observations", headers={"Authorization": "Bearer user-token"}
        )
        self.assertEqual(response.status_code, 403)
        self.assertEqual(self.harness.client.get("/api/v1/admin/eta-observations").status_code, 401)
        self.role = None
        response = self.harness.client.get(
            "/api/v1/admin/eta-observations", headers={"Authorization": "Bearer revoked"}
        )
        self.assertEqual(response.status_code, 401)

    def test_internal_api_is_hidden_on_replicas(self) -> None:
        response = self.harness.client.get(
            "/internal/v1/status", headers={"x-yabus-internal-token": INTERNAL_TOKEN}
        )
        self.assertEqual(response.status_code, 404)


class PrimarySideTests(unittest.TestCase):
    def setUp(self) -> None:
        reset_rate_limit_state()
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.settings = make_settings(self.root)
        self.token = seed_account(self.settings.app_db_path, role="admin")
        config = primary_config(self.root)
        self.app = create_app(self.settings, cluster_config=config)
        self.runtime = ClusterRuntime(self.settings, config, start_workers=False)
        self.runtime.lifespan_ready = True
        self.app.state.cluster = self.runtime
        self.client = TestClient(self.app)

    def tearDown(self) -> None:
        reset_rate_limit_state()
        self._tmp.cleanup()

    def test_internal_api_requires_the_internal_token(self) -> None:
        self.assertEqual(self.client.get("/internal/v1/status").status_code, 404)
        wrong = self.client.get("/internal/v1/status", headers={"x-yabus-internal-token": "x" * 40})
        self.assertEqual(wrong.status_code, 404)
        self.assertNotIn("x-yabus-served-by", wrong.headers)
        ok = self.client.get("/internal/v1/status", headers={"x-yabus-internal-token": INTERNAL_TOKEN})
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(ok.json()["role"], "primary")
        self.assertEqual(ok.headers["x-yabus-served-by"], "p1")

    def test_forwarded_requests_cannot_authorize_internal_endpoints(self) -> None:
        # Even if an intermediary rewrites the path, a user forward isn't a
        # node-to-node RPC. Use the real forwarding headers, not a guessed set.
        harness = ReplicaHarness(self.root / "replica", lambda request: httpx.Response(200))
        harness.client.get("/api/v1/auth/me")
        response = self.client.get("/internal/v1/status", headers=harness.calls[0].headers)
        self.assertEqual(response.status_code, 404)

    def test_manifest_etag_belongs_to_the_body_even_during_publication(self) -> None:
        # Simulate a pointer swap just after the endpoint captured the body.
        old, new = ({"generation": char * 24} for char in "ab")
        publisher = mock.Mock()
        type(publisher).manifest = mock.PropertyMock(side_effect=[old, new, new])
        publisher.manifest_etag = f'"{new["generation"]}"'
        self.runtime.publisher = publisher
        headers = {"x-yabus-internal-token": INTERNAL_TOKEN}
        url = "/internal/v1/static/manifest"
        first = self.client.get(url, headers=headers)
        self.assertEqual(first.json(), old)
        self.assertEqual(first.headers["etag"], f'"{old["generation"]}"')
        headers["If-None-Match"] = first.headers["etag"]
        second = self.client.get(url, headers=headers)
        self.assertEqual(second.json(), new)
        headers["If-None-Match"] = second.headers["etag"]
        unchanged = self.client.get(url, headers=headers)
        self.assertEqual(unchanged.status_code, 304)
        self.assertEqual(unchanged.headers["etag"], second.headers["etag"])
        self.assertEqual(unchanged.content, b"")

    def test_mcp_guard_counts_each_forwarded_peer_not_the_replica(self) -> None:
        root = self.root / "replica"
        settings = make_settings(root)
        config = replica_config(root)
        replica = create_app(settings, cluster_config=config)
        replica.state.cluster = ClusterRuntime(
            settings, config, start_workers=False,
            async_transport=httpx.ASGITransport(app=self.app, client=("10.0.0.5", 8000)),
        )
        # Malformed registration is counted by the real guard but creates
        # no client. Changing untrusted headers cannot reset that counter.
        def register(app, ip, claimed):
            client = TestClient(app, client=(ip, 1234))
            return client.post(
                "/register", content=b"not json",
                headers={"cf-connecting-ip": claimed, "x-yabus-client-ip": claimed},
            ).status_code

        for i in range(1, 12):
            self.assertEqual(register(replica, f"192.0.2.{i}", "192.0.2.50"), 400)
        for app, ip in ((replica, "192.0.2.80"), (self.app, "192.0.2.90")):
            with self.subTest(peer=ip):
                results = [register(app, ip, f"198.51.100.{i}") for i in range(1, 12)]
                self.assertEqual(results, [400] * 10 + [429])

    def test_introspection(self) -> None:
        headers = {"x-yabus-internal-token": INTERNAL_TOKEN}
        active = self.client.post("/internal/v1/auth/introspect", json={"token": self.token}, headers=headers)
        self.assertEqual(active.json()["active"], True)
        self.assertEqual(active.json()["principal"]["role"], "admin")
        inactive = self.client.post("/internal/v1/auth/introspect", json={"token": "nope"}, headers=headers)
        self.assertEqual(inactive.json(), {"active": False})
        unauthenticated = self.client.post("/internal/v1/auth/introspect", json={"token": self.token})
        self.assertEqual(unauthenticated.status_code, 404)

    def test_spoofed_forwarding_headers_grant_nothing(self) -> None:
        response = self.client.get(
            "/api/v1/auth/me",
            headers={"x-yabus-forwarded-by": "r1", "x-yabus-internal-token": "guess" * 10},
        )
        self.assertEqual(response.status_code, 401)
        self.assertNotIn("x-yabus-served-by", response.headers)

    def test_trusted_forward_restores_original_host_and_scheme(self) -> None:
        scope = {
            "scheme": "http",
            "headers": [(b"host", b"10.0.0.2:8000"), (b"x-forwarded-host", b"bus.example"), (b"x-forwarded-proto", b"https")],
        }
        _restore_forwarded_origin(scope)
        self.assertIn((b"host", b"bus.example"), scope["headers"])
        self.assertNotIn((b"host", b"10.0.0.2:8000"), scope["headers"])
        self.assertEqual(scope["scheme"], "https")
        bad = {"scheme": "http", "headers": [(b"host", b"a"), (b"x-forwarded-host", b"evil/path")]}
        _restore_forwarded_origin(bad)
        self.assertIn((b"host", b"a"), bad["headers"])

    def test_analytics_ingest_is_exactly_once(self) -> None:
        headers = {"x-yabus-internal-token": INTERNAL_TOKEN}
        rows = [
            {"id": i, "requested_at": 1_700_000_000 + i, "method": "GET", "endpoint": "/api/v1/holidays",
             "path": "/api/v1/holidays", "status_code": 200, "user_agent": "YABus/1.0"}
            for i in (1, 2, 3)
        ]
        payload = {"node_id": "r1", "epoch": "e1", "rows": rows}
        first = self.client.post("/internal/v1/analytics/ingest", json=payload, headers=headers)
        again = self.client.post("/internal/v1/analytics/ingest", json=payload, headers=headers)
        self.assertEqual(first.json(), {"last_id": 3})
        self.assertEqual(again.json(), {"last_id": 3})
        import sqlite3
        from contextlib import closing

        with closing(sqlite3.connect(self.settings.app_db_path)) as connection:
            count = connection.execute("SELECT COUNT(*) FROM request_analytics").fetchone()[0]
        self.assertEqual(count, 3)
        bad = self.client.post(
            "/internal/v1/analytics/ingest", json={**payload, "rows": [{"id": "x"}]}, headers=headers
        )
        self.assertEqual(bad.status_code, 400)

    def test_service_status_exposes_no_secrets(self) -> None:
        body = self.client.get("/api/v1/service-status").json()
        text = json.dumps(body)
        self.assertEqual(body["role"], "primary")
        self.assertEqual(body["mode"], "normal")
        self.assertNotIn(INTERNAL_TOKEN, text)
        self.assertNotIn(str(self.root).replace("\\", "\\\\"), text)
        self.assertNotIn("http://", text)


if __name__ == "__main__":
    unittest.main()
