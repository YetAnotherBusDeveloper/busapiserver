"""MCP account tools over real JSON-RPC: OAuth scopes, devices, trip requests,
arrival reminders, route shares, revocation races and cluster routing.

Temporary databases, synthetic identities, a seeded static route and a fake
FCM sender (``app.fcm.send_one``); no network access.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import sqlite3
import tempfile
import time
import unittest
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import fcm
from app.api.auth import router as auth_router
from app.api.integrations import router as integrations_router
from app.auth_service import OAuthIdentity, _upsert_login, authenticate_token, delete_account, revoke_token
from app.cluster.routing import Policy, classify
from app.config import Settings
from app.db import get_connection, init_app_db, init_db
from app.integrations import shares as shares_service
from app.integrations import trips as trips_service
from app.integrations.actors import mcp_actor
from app.integrations.common import IntegrationError
from app.integrations.engine import IntegrationEngine
from app.integrations.reminders import TAIPEI, evaluate_reminders
from app.integrations.scopes import MCP_SCOPES
from app.integrations.service_auth import hash_service_token
from app.integrations.trips import expire_trip_requests
from app.mcp_auth import MCPAuthorizationProvider
from app.mcp_server import install_mcp
from app.rate_limit import reset_rate_limit_state
from test_account_sync_api import _settings
from test_integrations_api import ALICE_DISCORD, SERVICE_TOKEN, _seed_route

ACCOUNT_TOOLS = {
    "list_my_devices": "devices:read",
    "request_trip_tracking": "trips:write",
    "list_my_trip_requests": "trips:read",
    "get_trip_status": "trips:read",
    "cancel_trip_request": "trips:write",
    "create_arrival_reminder": "reminders:write",
    "list_my_reminders": "reminders:read",
    "update_arrival_reminder": "reminders:write",
    "delete_arrival_reminder": "reminders:write",
    "send_route_to_device": "notifications:write",
}
ALL = " ".join(MCP_SCOPES)
# A client name is chosen by whoever registers the client: it must never
# become notification text.
HOSTILE_NAME = "Open https://evil.example now"


class MCPAccountTestBase(unittest.TestCase):
    settings_overrides: dict = {}

    def setUp(self) -> None:
        reset_rate_limit_state()
        self.directory = tempfile.TemporaryDirectory()
        base = _settings(Path(self.directory.name) / "bus.db")
        self.settings = Settings(
            **{
                **base.__dict__,
                "discord_bot_service_token_hashes": (hash_service_token(SERVICE_TOKEN),),
                **self.settings_overrides,
            }
        )
        init_db(self.settings.db_path)
        init_app_db(self.settings.app_db_path)
        _seed_route(self.settings.db_path)

        @asynccontextmanager
        async def lifespan(app):
            async with mcp_lifespan():
                yield

        from app.integrations.common import install_error_handler

        self.app = FastAPI(lifespan=lifespan)
        self.app.state.settings = self.settings
        install_error_handler(self.app)
        self.app.include_router(auth_router)
        self.app.include_router(integrations_router)
        self.app.state.realtime_service = SimpleNamespace(get_snapshot=lambda *a, **k: {"paths": []})
        mcp_lifespan = install_mcp(self.app, self.settings)
        self.client = TestClient(self.app, base_url=self.settings.auth_public_base_url, follow_redirects=False)
        self.client.__enter__()
        self.provider = self.app.state.mcp_provider

        # The mock FCM sender: every accepted message is recorded.
        self.sent: list[dict] = []
        self.fcm_patches = [
            patch.object(fcm, "access_token", lambda settings, **_: "fcm-access"),
            patch.object(fcm, "send_one", self._fake_send),
        ]
        for item in self.fcm_patches:
            item.start()

        self.alice_phone = self.login("discord", ALICE_DISCORD, "alice-phone")
        self.alice_web = self.login("discord", ALICE_DISCORD, "alice-web")
        self.bob_phone = self.login("google", "bob-google", "bob-phone")
        self.register_push(self.alice_phone, "fcm-alice-phone", "android",
                           {"trip_tracking": "confirm", "notifications": True, "route_share": True})
        self.register_push(self.alice_web, "fcm-alice-web", "web", {"notifications": True})
        self.register_push(self.bob_phone, "fcm-bob-phone", "android",
                           {"trip_tracking": "confirm", "notifications": True, "route_share": True})
        self.verifier = "v" * 64
        self.challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(self.verifier.encode()).digest()).decode().rstrip("=")
        )

    def tearDown(self) -> None:
        for item in self.fcm_patches:
            item.stop()
        self.client.__exit__(None, None, None)
        self.directory.cleanup()

    def _fake_send(self, settings, bearer, message):
        self.sent.append(message)
        return None, None

    # --- accounts and devices ------------------------------------------------

    def login(self, provider: str, user_id: str, device_key: str):
        return _upsert_login(
            self.settings,
            identity=OAuthIdentity(provider=provider, provider_user_id=user_id, email=None,
                                   display_name=device_key.split("-")[0], avatar_url=None),
            device_key=device_key,
            redirect_uri=self.settings.auth_public_base_url + "/account",
            device_name=f"{device_key} device",
        )

    def device_headers(self, login) -> dict[str, str]:
        return {"Authorization": f"Bearer {login.token}"}

    def register_push(self, login, token: str, platform: str, capabilities: dict) -> None:
        response = self.client.put(
            "/api/v1/account/devices/current/push",
            headers=self.device_headers(login),
            json={"token": token, "platform": platform, "capabilities": capabilities},
        )
        self.assertEqual(response.status_code, 200, response.text)

    def link_alice_discord(self) -> None:
        code = self.client.post(
            "/api/v1/integrations/discord/link-requests",
            headers={"X-YABus-Service-Token": SERVICE_TOKEN},
            json={"discord_user_id": ALICE_DISCORD, "discord_name": "alice"},
        ).json()["code"]
        response = self.client.post(
            "/api/v1/account/integrations/link-requests/approve",
            headers=self.device_headers(self.alice_phone), json={"code": code},
        )
        self.assertEqual(response.status_code, 200, response.text)

    # --- OAuth ------------------------------------------------------------------

    def register(self, scope: str | None = None, name: str = HOSTILE_NAME) -> dict:
        metadata = {
            "client_name": name,
            "redirect_uris": ["https://client.example/callback"],
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
        }
        if scope is not None:
            metadata["scope"] = scope
        response = self.client.post("/register", json=metadata)
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()

    def begin(self, client: dict, scope: str | None):
        params = {
            "client_id": client["client_id"],
            "redirect_uri": client["redirect_uris"][0],
            "response_type": "code",
            "state": "s",
            "code_challenge": self.challenge,
            "code_challenge_method": "S256",
            "resource": self.provider.resource,
        }
        if scope is not None:
            params["scope"] = scope
        return self.client.get("/authorize", params=params)

    def consent_page(self, client: dict, scope: str | None, login=None):
        started = self.begin(client, scope)
        self.assertEqual(started.status_code, 302, started.text)
        self.assertIn("/oauth/consent", started.headers["location"])
        self.client.cookies.set("yabus_auth_token", (login or self.alice_phone).token)
        page = self.client.get(started.headers["location"])
        self.assertEqual(page.status_code, 200)
        pending = parse_qs(urlsplit(started.headers["location"]).query)["request_id"][0]
        csrf = re.search("name='csrf' value='([^']+)'", page.text)[1]
        return page, pending, csrf

    def authorize(self, scope: str | None = ALL, *, login=None, keep: list[str] | None = None,
                  client: dict | None = None) -> tuple[dict, dict]:
        client = client or self.register()
        _, pending, csrf = self.consent_page(client, scope, login)
        requested = (scope or "favorites:read").split()
        result = self.client.post(
            "/oauth/consent",
            data={"request_id": pending, "csrf": csrf, "decision": "approve", "scope_form": "1",
                  "scope": keep if keep is not None else requested},
            headers={"Origin": self.provider.issuer},
        )
        self.client.cookies.clear()
        self.assertEqual(result.status_code, 303, result.text)
        code = parse_qs(urlsplit(result.headers["location"]).query)["code"][0]
        tokens = self.client.post(
            "/token",
            data={"grant_type": "authorization_code", "client_id": client["client_id"], "code": code,
                  "redirect_uri": client["redirect_uris"][0], "code_verifier": self.verifier,
                  "resource": self.provider.resource},
        )
        self.assertEqual(tokens.status_code, 200, tokens.text)
        return client, tokens.json()

    def grant_id(self, access_token: str) -> str:
        import asyncio

        return asyncio.run(self.provider.load_access_token(access_token)).grant_id

    # --- JSON-RPC -----------------------------------------------------------------

    def rpc(self, method: str, params: dict | None = None, token: str | None = None, path: str = "/mcp"):
        headers = {"Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-11-25"}
        if token:
            headers["Authorization"] = "Bearer " + token
        return self.client.post(
            path, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}, headers=headers
        )

    def tool(self, token: str, name: str, arguments: dict | None = None) -> dict:
        response = self.rpc("tools/call", {"name": name, "arguments": arguments or {}}, token)
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()["result"]

    def ok(self, token: str, name: str, arguments: dict | None = None) -> dict:
        result = self.tool(token, name, arguments)
        self.assertFalse(result.get("isError"), result)
        return result["structuredContent"]

    def error(self, token: str, name: str, arguments: dict | None = None) -> str:
        result = self.tool(token, name, arguments)
        self.assertTrue(result.get("isError"), result)
        return result["content"][0]["text"]

    def confirm(self, token: str, name: str, arguments: dict) -> tuple[dict, dict]:
        preview = self.ok(token, name, arguments)
        self.assertEqual(preview["status"], "confirmation_required", preview)
        done = self.ok(token, name, {**arguments, "confirmation_token": preview["confirmation_token"]})
        self.assertEqual(done["status"], "done", done)
        return done, preview

    def trip_args(self, device=None, board="1001", dest="1003") -> dict:
        return {"device_id": str((device or self.alice_phone).device_id), "route_id": "TPE307", "path_id": 0,
                "board_stop_id": board, "dest_stop_id": dest}

    def weekly_reminder_args(self, **extra) -> dict:
        return {"route_id": "TPE307", "path_id": 0, "stop_id": "1002", "threshold_minutes": 5,
                "schedule_type": "weekly", "weekdays": [1], "start_time": "07:30", "end_time": "09:00",
                "channels": ["app"], **extra}


class DiscoveryAndScopeTests(MCPAccountTestBase):
    def test_public_endpoint_is_anonymous_read_only_and_has_no_account_tools(self) -> None:
        _, tokens = self.authorize()
        for token in (None, tokens["access_token"]):
            tools = self.rpc("tools/list", token=token, path="/mcp/public").json()["result"]["tools"]
            names = {tool["name"] for tool in tools}
            self.assertFalse(names & set(ACCOUNT_TOOLS), names)
            self.assertTrue(all(tool["annotations"]["readOnlyHint"] for tool in tools))
            result = self.rpc(
                "tools/call", {"name": "create_arrival_reminder", "arguments": self.weekly_reminder_args()},
                token=token, path="/mcp/public",
            ).json()["result"]
            self.assertTrue(result["isError"])
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM arrival_reminders").fetchone()[0], 0)

    def test_metadata_annotations_and_per_tool_security_schemes(self) -> None:
        metadata = self.client.get("/.well-known/oauth-authorization-server").json()
        self.assertEqual(set(metadata["scopes_supported"]), set(MCP_SCOPES))
        resource = self.client.get("/.well-known/oauth-protected-resource/mcp").json()
        self.assertEqual(set(resource["scopes_supported"]), set(MCP_SCOPES))
        _, tokens = self.authorize("favorites:read")
        tools = {tool["name"]: tool for tool in self.rpc("tools/list", token=tokens["access_token"]).json()["result"]["tools"]}
        for name, scope in ACCOUNT_TOOLS.items():
            self.assertEqual(tools[name]["_meta"]["securitySchemes"], [{"type": "oauth2", "scopes": [scope]}])
            writes = scope.endswith(":write")
            self.assertEqual(tools[name]["annotations"]["readOnlyHint"], not writes, name)
            if writes:
                self.assertIn("confirmation_token", tools[name]["inputSchema"]["properties"])
        self.assertTrue(tools["delete_arrival_reminder"]["annotations"]["destructiveHint"])
        self.assertTrue(tools["cancel_trip_request"]["annotations"]["destructiveHint"])
        self.assertFalse(tools["create_arrival_reminder"]["annotations"]["destructiveHint"])
        # No tool lets a caller pick the account, write free text or a URL.
        for tool in tools.values():
            properties = set(tool["inputSchema"].get("properties", {}))
            self.assertFalse(properties & {"account_id", "title", "body", "text", "url", "link", "payload"}, tool["name"])
        self.assertEqual(
            set(tools["send_route_to_device"]["inputSchema"]["properties"]),
            {"device_id", "route_id", "path_id", "stop_id", "confirmation_token"},
        )

    def test_every_account_tool_enforces_its_scope_on_the_server(self) -> None:
        _, tokens = self.authorize("favorites:read")
        token = tokens["access_token"]
        arguments = {
            "list_my_devices": {},
            "request_trip_tracking": self.trip_args(),
            "list_my_trip_requests": {},
            "get_trip_status": {"request_id": "trip_x"},
            "cancel_trip_request": {"request_id": "trip_x"},
            "create_arrival_reminder": self.weekly_reminder_args(),
            "list_my_reminders": {},
            "update_arrival_reminder": {"reminder_id": "rem_x", "enabled": False},
            "delete_arrival_reminder": {"reminder_id": "rem_x"},
            "send_route_to_device": {"device_id": str(self.alice_phone.device_id), "route_id": "TPE307"},
        }
        for name, scope in ACCOUNT_TOOLS.items():
            with self.subTest(tool=name):
                result = self.tool(token, name, arguments[name])
                self.assertTrue(result["isError"])
                self.assertIn("insufficient_scope", result["content"][0]["text"])
                challenge = result["_meta"]["mcp/www_authenticate"][0]
                self.assertIn('error="insufficient_scope"', challenge)
                wanted = " ".join(s for s in MCP_SCOPES if s in {"favorites:read", scope})
                self.assertIn(f'scope="{wanted}"', challenge)
                self.assertIn("oauth-protected-resource/mcp", challenge)
        self.assertEqual(self.sent, [])
        self.assertTrue(self.ok(token, "get_my_favorites")["source"] == "cloud_sync")

        _, narrow = self.authorize("devices:read")
        self.assertEqual(len(self.ok(narrow["access_token"], "list_my_devices")["devices"]), 2)
        result = self.tool(narrow["access_token"], "get_my_favorites")
        self.assertIn("insufficient_scope", result["content"][0]["text"])
        self.assertIn("error=\"insufficient_scope\"", result["_meta"]["mcp/www_authenticate"][0])

    def test_consent_lists_requested_scopes_and_the_user_can_narrow_them(self) -> None:
        client = self.register()
        page, pending, csrf = self.consent_page(client, "favorites:read reminders:write notifications:write")
        for label in ("讀取收藏", "管理到站提醒", "傳送路線到裝置"):
            self.assertIn(label, page.text)
        self.assertNotIn("查看乘車要求", page.text)
        self.assertIn("name='scope' value='reminders:write' checked", page.text)
        empty = self.client.post(
            "/oauth/consent",
            data={"request_id": pending, "csrf": csrf, "decision": "approve", "scope_form": "1"},
            headers={"Origin": self.provider.issuer},
        )
        self.assertEqual(empty.status_code, 400)
        self.client.cookies.clear()
        _, tokens = self.authorize("favorites:read reminders:write notifications:write",
                                   keep=["favorites:read", "reminders:write"])
        self.assertEqual(tokens["scope"], "favorites:read reminders:write")
        text = self.error(tokens["access_token"], "send_route_to_device",
                          {"device_id": str(self.alice_phone.device_id), "route_id": "TPE307"})
        self.assertIn("insufficient_scope", text)
        # Cannot widen by submitting a scope that was not requested.
        client = self.register()
        _, pending, csrf = self.consent_page(client, "favorites:read")
        widened = self.client.post(
            "/oauth/consent",
            data={"request_id": pending, "csrf": csrf, "decision": "approve", "scope_form": "1",
                  "scope": ["favorites:read", "trips:write"]},
            headers={"Origin": self.provider.issuer},
        )
        self.assertEqual(widened.status_code, 400)

    def test_request_without_scope_still_means_favorites_read_only(self) -> None:
        _, tokens = self.authorize(None)
        self.assertEqual(tokens["scope"], "favorites:read")
        self.assertIn("insufficient_scope", self.error(tokens["access_token"], "list_my_devices"))

    def test_mcp_tokens_device_tokens_and_service_tokens_stay_separate(self) -> None:
        _, tokens = self.authorize()
        access = tokens["access_token"]
        for path in ("/api/v1/account/devices/targets", "/api/v1/account/reminders", "/api/v1/account/trip-requests"):
            self.assertEqual(self.client.get(path, headers={"Authorization": f"Bearer {access}"}).status_code, 401)
        self.assertEqual(self.rpc("tools/list", token=self.alice_phone.token).status_code, 401)
        response = self.client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers={"Accept": "application/json, text/event-stream", "X-YABus-Service-Token": SERVICE_TOKEN,
                     "X-YABus-Discord-User": ALICE_DISCORD},
        )
        self.assertEqual(response.status_code, 401)
        devices = json.dumps(self.ok(access, "list_my_devices"))
        for secret in ("fcm-alice-phone", "fcm-alice-web", self.alice_phone.token):
            self.assertNotIn(secret, devices)


class LegacyAuthorizationTests(MCPAccountTestBase):
    def test_legacy_grant_keeps_working_and_never_gains_scopes(self) -> None:
        client = self.register("favorites:read")
        _, tokens = self.authorize("favorites:read", client=client)
        grant = self.grant_id(tokens["access_token"])
        with get_connection(self.settings.app_db_path) as db:
            # What a grant and registration from before granular scopes look like.
            db.execute("UPDATE mcp_grants SET scopes=NULL WHERE id=?", (grant,))
            db.execute("UPDATE mcp_clients SET scope_policy='legacy' WHERE client_id=?", (client["client_id"],))
            db.commit()
        access = tokens["access_token"]
        self.assertEqual(self.ok(access, "get_my_favorites")["source"], "cloud_sync")
        self.assertIn("insufficient_scope", self.error(access, "list_my_reminders"))
        refresh = self.client.post("/token", data={"client_id": client["client_id"], "grant_type": "refresh_token",
                                                    "refresh_token": tokens["refresh_token"], "scope": "reminders:read"})
        self.assertEqual(refresh.status_code, 400)
        refreshed = self.client.post("/token", data={"client_id": client["client_id"], "grant_type": "refresh_token",
                                                      "refresh_token": tokens["refresh_token"]})
        self.assertEqual(refreshed.json()["scope"], "favorites:read")

        # Re-authorization: the legacy registration may ask for more; the new
        # grant replaces the old one once exchanged.
        page, _, _ = self.consent_page(client, "favorites:read reminders:read")
        self.assertIn("這會取代", page.text)
        self.client.cookies.clear()
        _, upgraded = self.authorize("favorites:read reminders:read", client=client)
        self.assertEqual(upgraded["scope"], "favorites:read reminders:read")
        self.assertEqual(self.ok(upgraded["access_token"], "list_my_reminders")["reminders"], [])
        self.assertEqual(self.rpc("tools/list", token=refreshed.json()["access_token"]).status_code, 401)
        self.assertEqual(len(self.provider.account_grants(self.alice_phone.account_id)), 1)

    def test_a_new_registration_is_bound_to_its_registered_scopes(self) -> None:
        client = self.register("favorites:read")
        response = self.begin(client, "favorites:read trips:write")
        self.assertIn("error=invalid_scope", response.headers["location"])
        unrestricted = self.register(None)
        self.assertEqual(self.begin(unrestricted, ALL).status_code, 302)

    def test_schema_migration_reads_old_rows_as_favorites_read(self) -> None:
        path = Path(self.directory.name) / "old-app.db"
        init_app_db(path)
        with get_connection(path) as db:
            db.executescript(
                """
                CREATE TABLE mcp_clients (client_id TEXT PRIMARY KEY, metadata TEXT NOT NULL, created_at INTEGER NOT NULL);
                CREATE TABLE mcp_grants (id TEXT PRIMARY KEY, account_id INTEGER NOT NULL, client_id TEXT NOT NULL,
                    created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, revoked_at INTEGER, resource TEXT NOT NULL);
                CREATE TABLE mcp_tokens (hash TEXT PRIMARY KEY, grant_id TEXT NOT NULL, kind TEXT NOT NULL,
                    scopes TEXT NOT NULL, expires_at INTEGER NOT NULL);
                """
            )
            db.execute("INSERT INTO accounts (id, role, created_at, updated_at) VALUES (5, 'user', 0, 0)")
            db.execute("INSERT INTO mcp_clients VALUES ('c1', ?, 0)",
                       (json.dumps({"client_id": "c1", "redirect_uris": ["https://x.example/cb"], "scope": "favorites:read"}),))
            db.execute("INSERT INTO mcp_grants VALUES ('g1', 5, 'c1', 0, ?, NULL, ?)",
                       (int(time.time()) + 3600, self.provider.resource))
            db.execute("INSERT INTO mcp_tokens VALUES (?, 'g1', 'access', '[\"favorites:read\"]', ?)",
                       (hashlib.sha256(b"old-token").hexdigest(), int(time.time()) + 3600))
            db.commit()
        import asyncio
        from dataclasses import replace

        provider = MCPAuthorizationProvider(replace(self.settings, app_db_path=path))
        provider.initialize()
        provider.initialize()  # idempotent
        self.assertEqual(asyncio.run(provider.load_access_token("old-token")).scopes, ["favorites:read"])
        self.assertEqual(set(asyncio.run(provider.get_client("c1")).scope.split()), set(MCP_SCOPES))


class TripRequestTests(MCPAccountTestBase):
    def test_trip_request_confirmation_push_dedupe_status_and_cancel(self) -> None:
        _, tokens = self.authorize()
        token = tokens["access_token"]
        preview = self.ok(token, "request_trip_tracking", self.trip_args())
        self.assertEqual(preview["summary"]["board_stop"], "板橋前站")
        self.assertEqual(preview["summary"]["dest_stop"], "西門")
        self.assertEqual(self.sent, [], "a preview pushes nothing")
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM trip_requests").fetchone()[0], 0)

        done = self.ok(token, "request_trip_tracking", {**self.trip_args(), "confirmation_token": preview["confirmation_token"]})
        trip = done["trip_request"]
        self.assertEqual((trip["status"], trip["push_status"], trip["source"]), ("pending", "sent", "mcp"))
        self.assertEqual(trip["source_name"], HOSTILE_NAME)
        self.assertTrue(trip["progress"]["push_accepted_by_fcm"])
        self.assertFalse(trip["progress"]["tracking_started"])
        self.assertEqual(len(self.sent), 1)
        message = self.sent[0]
        self.assertEqual(message["token"], "fcm-alice-phone")
        self.assertEqual(message["data"]["type"], "trip_request")
        self.assertEqual(message["data"]["request_id"], trip["request_id"])
        self.assertIn("AI 助理", message["notification"]["body"])
        self.assertNotIn("evil", json.dumps(message, ensure_ascii=False))

        # Retrying the confirmed call returns the stored result; no second push.
        replay = self.ok(token, "request_trip_tracking", {**self.trip_args(), "confirmation_token": preview["confirmation_token"]})
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["trip_request"]["request_id"], trip["request_id"])
        again, _ = self.confirm(token, "request_trip_tracking", self.trip_args())
        self.assertTrue(again["duplicate"])
        self.assertEqual(len(self.sent), 1)

        # The phone fetches it (delivered), then confirms and starts tracking.
        pending = self.client.get("/api/v1/account/trip-requests/pending", headers=self.device_headers(self.alice_phone))
        self.assertEqual(pending.json()["requests"][0]["status"], "delivered")
        for status in ("opened", "started"):
            response = self.client.post(f"/api/v1/account/trip-requests/{trip['request_id']}/status",
                                        headers=self.device_headers(self.alice_phone), json={"status": status})
            self.assertEqual(response.status_code, 200, response.text)
        status = self.ok(token, "get_trip_status", {"request_id": trip["request_id"]})["trip_request"]
        self.assertEqual(status["status"], "started")
        self.assertTrue(status["progress"]["tracking_started"])
        listed = self.ok(token, "list_my_trip_requests")["trip_requests"]
        self.assertEqual([item["request_id"] for item in listed], [trip["request_id"]])
        self.assertIn("trip_request_closed", self.error(token, "cancel_trip_request", {"request_id": trip["request_id"]}))

        other, _ = self.confirm(token, "request_trip_tracking", self.trip_args(board="1002", dest="1004"))
        cancelled, _ = self.confirm(token, "cancel_trip_request", {"request_id": other["trip_request"]["request_id"]})
        self.assertEqual(cancelled["trip_request"]["status"], "cancelled")

    def test_confirmation_tokens_are_bound_single_use_and_expire(self) -> None:
        _, tokens = self.authorize()
        _, second = self.authorize()
        token = tokens["access_token"]
        preview = self.ok(token, "request_trip_tracking", self.trip_args())
        changed = self.error(token, "request_trip_tracking",
                             {**self.trip_args(dest="1004"), "confirmation_token": preview["confirmation_token"]})
        self.assertIn("confirmation_invalid", changed)
        other_tool = self.error(token, "send_route_to_device", {"device_id": str(self.alice_phone.device_id),
                                                                "route_id": "TPE307", "confirmation_token": preview["confirmation_token"]})
        self.assertIn("confirmation_invalid", other_tool)
        other_grant = self.error(second["access_token"], "request_trip_tracking",
                                 {**self.trip_args(), "confirmation_token": preview["confirmation_token"]})
        self.assertIn("confirmation_invalid", other_grant)
        with get_connection(self.settings.app_db_path) as db:
            db.execute("UPDATE mcp_confirmations SET expires_at=0")
            db.commit()
        expired = self.error(token, "request_trip_tracking", {**self.trip_args(), "confirmation_token": preview["confirmation_token"]})
        self.assertIn("confirmation_expired", expired)
        self.assertEqual(self.sent, [])

    def test_device_capability_login_and_cross_account_checks(self) -> None:
        _, tokens = self.authorize()
        token = tokens["access_token"]
        self.assertIn("device_unavailable", self.error(token, "request_trip_tracking", self.trip_args(self.alice_web)))
        self.assertIn("device_not_found", self.error(token, "request_trip_tracking", self.trip_args(self.bob_phone)))
        self.assertIn("invalid_trip", self.error(token, "request_trip_tracking", self.trip_args(board="1003", dest="1001")))
        self.assertIn("stop_not_found", self.error(token, "request_trip_tracking", self.trip_args(dest="9999")))
        self.assertIn("device_needs_update", self.error(token, "send_route_to_device",
                                                        {"device_id": str(self.alice_web.device_id), "route_id": "TPE307"}))
        revoke_token(self.settings, authenticate_token(self.settings, self.alice_phone.token))
        self.assertIn("device_not_found", self.error(token, "request_trip_tracking", self.trip_args()))
        devices = self.ok(token, "list_my_devices")["devices"]
        self.assertEqual([device["device_id"] for device in devices], [str(self.alice_web.device_id)])

        # Bob's authorization sees only Bob's account, whatever the arguments say.
        alice_reminder, _ = self.confirm(token, "create_arrival_reminder", self.weekly_reminder_args())
        _, bob = self.authorize(login=self.bob_phone)
        self.assertEqual(self.ok(bob["access_token"], "list_my_reminders")["reminders"], [])
        rid = alice_reminder["reminder"]["reminder_id"]
        self.assertIn("reminder_not_found", self.error(bob["access_token"], "delete_arrival_reminder", {"reminder_id": rid}))
        self.assertIn("reminder_not_found", self.error(bob["access_token"], "update_arrival_reminder",
                                                       {"reminder_id": rid, "enabled": False}))
        bob_devices = self.ok(bob["access_token"], "list_my_devices", {"account_id": self.alice_phone.account_id})
        self.assertEqual([d["device_id"] for d in bob_devices["devices"]], [str(self.bob_phone.device_id)])

    def test_trip_requests_expire(self) -> None:
        _, tokens = self.authorize()
        done, _ = self.confirm(tokens["access_token"], "request_trip_tracking", self.trip_args())
        with get_connection(self.settings.app_db_path) as db:
            db.execute("UPDATE trip_requests SET expires_at=?", (int(time.time()) - 1,))
            db.commit()
        self.assertEqual(self.ok(tokens["access_token"], "get_trip_status",
                                 {"request_id": done["trip_request"]["request_id"]})["trip_request"]["status"], "expired")
        self.assertEqual(expire_trip_requests(self.settings), 1)


class ReminderTests(MCPAccountTestBase):
    def test_weekly_reminder_fires_to_app_and_discord_and_reports_delivery(self) -> None:
        self.link_alice_discord()
        _, tokens = self.authorize()
        token = tokens["access_token"]
        done, preview = self.confirm(token, "create_arrival_reminder", self.weekly_reminder_args(channels=["app", "discord"]))
        self.assertEqual(preview["summary"]["stop"], "新月橋")
        reminder = done["reminder"]
        self.assertEqual((reminder["state"], reminder["source"], sorted(reminder["channels"])),
                         ("active", "mcp", ["app", "discord"]))
        duplicate, _ = self.confirm(token, "create_arrival_reminder", self.weekly_reminder_args(channels=["discord", "app"]))
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual(len(self.ok(token, "list_my_reminders")["reminders"]), 1)

        now = int(datetime(2027, 1, 4, 8, 0, tzinfo=TAIPEI).timestamp())  # a Monday
        snapshot = {"routeid": "TPE307", "paths": [{"pathid": 0, "stops": [
            {"stopid": "1002", "eta": 120, "updated_at": now - 5, "eta_reference_at": now - 5}]}]}
        result = evaluate_reminders(self.settings, lambda routeid: snapshot, now=now)
        self.assertEqual(result.fired, 1)
        pushed = [m for m in self.sent if m["data"]["type"] == "arrival_reminder"]
        self.assertEqual({m["token"] for m in pushed}, {"fcm-alice-phone", "fcm-alice-web"})
        listed = self.ok(token, "list_my_reminders")["reminders"][0]
        self.assertEqual(listed["delivery"]["app"]["status"], "sent")
        self.assertEqual(listed["delivery"]["discord"]["status"], "queued")
        self.assertEqual(listed["last_status"], "fired")

        bot = {"X-YABus-Service-Token": SERVICE_TOKEN}
        events = self.client.get("/api/v1/integrations/discord/events", headers=bot).json()["events"]
        self.assertEqual([event["kind"] for event in events], ["arrival_reminder"])
        self.assertEqual(events[0]["payload"]["source"], "mcp")
        self.client.post("/api/v1/integrations/discord/events/ack", headers=bot, json={"delivered": [events[0]["id"]]})
        listed = self.ok(token, "list_my_reminders")["reminders"][0]
        self.assertEqual(listed["delivery"]["discord"]["status"], "delivered")

        paused, _ = self.confirm(token, "update_arrival_reminder", {"reminder_id": reminder["reminder_id"], "enabled": False})
        self.assertEqual((paused["reminder"]["state"], paused["reminder"]["enabled"]), ("paused", False))
        resumed, _ = self.confirm(token, "update_arrival_reminder", {"reminder_id": reminder["reminder_id"], "enabled": True})
        self.assertEqual(resumed["reminder"]["state"], "active")
        deleted, _ = self.confirm(token, "delete_arrival_reminder", {"reminder_id": reminder["reminder_id"]})
        self.assertTrue(deleted["deleted"])
        self.assertEqual(self.ok(token, "list_my_reminders")["reminders"], [])

    def test_one_time_reminders_now_and_in_a_later_window(self) -> None:
        _, tokens = self.authorize()
        token = tokens["access_token"]
        now_once, _ = self.confirm(token, "create_arrival_reminder", {
            "route_id": "TPE307", "path_id": 0, "stop_id": "1003", "threshold_minutes": 3,
            "schedule_type": "once", "duration_minutes": 30})
        self.assertEqual(now_once["reminder"]["schedule"]["type"], "once")
        tomorrow = datetime.fromtimestamp(time.time() + 86400, TAIPEI).strftime("%Y-%m-%d")
        later, preview = self.confirm(token, "create_arrival_reminder", {
            "route_id": "TPE307", "path_id": 0, "stop_id": "1003", "threshold_minutes": 3,
            "schedule_type": "once", "date": tomorrow, "start_time": "07:00", "end_time": "08:00"})
        schedule = later["reminder"]["schedule"]
        self.assertTrue(schedule["from"].startswith(tomorrow + "T07:00"))
        self.assertTrue(schedule["until"].startswith(tomorrow + "T08:00"))
        self.assertEqual(preview["summary"]["schedule"]["from"], schedule["from"])

        # Before its window a later one-time reminder never fires, even with a bus arriving.
        with get_connection(self.settings.app_db_path) as db:
            start = db.execute("SELECT once_from FROM arrival_reminders WHERE id=?",
                               (later["reminder"]["reminder_id"],)).fetchone()[0]
        for at, expected in ((start - 600, 0), (start + 60, 1)):
            snapshot = {"paths": [{"pathid": 0, "stops": [{"stopid": "1003", "eta": 60, "updated_at": at, "eta_reference_at": at}]}]}
            fired = evaluate_reminders(self.settings, lambda routeid: snapshot, now=at).fired
            self.assertEqual(fired, expected)
        state = {r["reminder_id"]: r["state"] for r in self.ok(token, "list_my_reminders")["reminders"]}
        self.assertEqual(state[later["reminder"]["reminder_id"]], "completed")
        past = self.error(token, "create_arrival_reminder", {
            "route_id": "TPE307", "path_id": 0, "stop_id": "1003", "threshold_minutes": 3, "schedule_type": "once",
            "date": "2026-01-01", "start_time": "07:00", "end_time": "08:00"})
        self.assertIn("invalid_schedule", past)

    def test_once_reminder_dedupe_distinguishes_effective_start_times(self) -> None:
        _, tokens = self.authorize()
        token = tokens["access_token"]
        now = int(datetime(2027, 1, 4, 7, 0, tzinfo=TAIPEI).timestamp())
        duration = {"duration_minutes": 180}
        future = {"date": "2027-01-04", "start_time": "09:00", "end_time": "10:00"}

        with patch("app.integrations.reminders.now_seconds", return_value=now):
            # Same end time but different notification windows, in either
            # creation order. Exact repeats should still reuse their own row.
            for stop, first, second in (("1002", future, duration), ("1003", duration, future)):
                with self.subTest(stop=stop):
                    base = {"route_id": "TPE307", "path_id": 0, "stop_id": stop,
                            "threshold_minutes": 3, "schedule_type": "once"}
                    one, _ = self.confirm(token, "create_arrival_reminder", {**base, **first})
                    two, _ = self.confirm(token, "create_arrival_reminder", {**base, **second})
                    self.assertFalse(one["duplicate"])
                    self.assertFalse(two["duplicate"])
                    self.assertNotEqual(one["reminder"]["reminder_id"], two["reminder"]["reminder_id"])
                    for args, original in ((first, one), (second, two)):
                        repeated, _ = self.confirm(token, "create_arrival_reminder", {**base, **args})
                        self.assertTrue(repeated["duplicate"])
                        self.assertEqual(repeated["reminder"]["reminder_id"], original["reminder"]["reminder_id"])

            # Once a scheduled window is already active, its effective start
            # is now, like a duration-based reminder with the same end.
            base = {"route_id": "TPE307", "path_id": 0, "stop_id": "1001",
                    "threshold_minutes": 3, "schedule_type": "once"}
            ongoing, _ = self.confirm(token, "create_arrival_reminder", {
                **base, "date": "2027-01-04", "start_time": "06:00", "end_time": "10:00"})
            repeated, _ = self.confirm(token, "create_arrival_reminder", {**base, **duration})
            self.assertTrue(repeated["duplicate"])
            self.assertEqual(repeated["reminder"]["reminder_id"], ongoing["reminder"]["reminder_id"])

    def test_discord_channel_needs_a_link_and_bob_cannot_use_alices(self) -> None:
        self.link_alice_discord()
        _, bob = self.authorize(login=self.bob_phone)
        self.assertIn("discord_not_linked", self.error(bob["access_token"], "create_arrival_reminder",
                                                       self.weekly_reminder_args(channels=["discord"])))


class RouteShareTests(MCPAccountTestBase):
    def test_route_share_push_open_status_and_dedupe(self) -> None:
        _, tokens = self.authorize()
        token = tokens["access_token"]
        arguments = {"device_id": str(self.alice_phone.device_id), "route_id": "TPE307", "path_id": 0, "stop_id": "1003"}
        done, preview = self.confirm(token, "send_route_to_device", arguments)
        self.assertEqual((preview["summary"]["direction"], preview["summary"]["stop"]), ("往撫遠街", "西門"))
        share = done["route_share"]
        self.assertEqual((share["status"], share["push_status"]), ("pending", "sent"))
        self.assertEqual(len(self.sent), 1)
        message = self.sent[0]
        self.assertEqual(message["data"]["type"], "route_share")
        self.assertEqual(message["data"]["share_id"], share["share_id"])
        self.assertTrue(message["data"]["link"].startswith("/route/tpe/"))
        self.assertIn("routeId=TPE307", message["data"]["link"])
        self.assertEqual(message["notification"]["title"], "307 路線資訊")
        self.assertNotIn("evil", json.dumps(message, ensure_ascii=False))
        self.assertNotIn("announcement_id", message["data"])
        self.assertNotIn("category", json.dumps(message))

        again, _ = self.confirm(token, "send_route_to_device", arguments)
        self.assertTrue(again["duplicate"])
        self.assertEqual(len(self.sent), 1)
        opened = self.client.post(f"/api/v1/account/route-shares/{share['share_id']}/opened",
                                  headers=self.device_headers(self.alice_phone))
        self.assertEqual(opened.json()["status"], "opened")
        other_device = self.client.post(f"/api/v1/account/route-shares/{share['share_id']}/opened",
                                        headers=self.device_headers(self.alice_web))
        self.assertEqual(other_device.status_code, 404)
        self.assertIn("invalid_route", self.error(token, "send_route_to_device",
                                                  {"device_id": str(self.alice_phone.device_id), "route_id": "TPE307", "stop_id": "1003"}))
        self.assertIn("route_not_found", self.error(token, "send_route_to_device",
                                                    {"device_id": str(self.alice_phone.device_id), "route_id": "TPE999"}))

    def test_a_signed_in_device_can_share_through_the_same_service(self) -> None:
        response = self.client.post(
            "/api/v1/account/route-shares",
            headers=self.device_headers(self.alice_web),
            json={"device_id": str(self.alice_phone.device_id), "routeid": "TPE307", "pathid": 0},
        )
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()["source"], "app")
        self.assertEqual(self.sent[0]["data"]["type"], "route_share")
        self.assertNotIn("AI", self.sent[0]["notification"]["body"])

    def test_engine_purges_old_shares_and_spent_confirmations(self) -> None:
        _, tokens = self.authorize()
        token = tokens["access_token"]
        arguments = {"device_id": str(self.alice_phone.device_id), "route_id": "TPE307", "path_id": 0}
        done, _ = self.confirm(token, "send_route_to_device", arguments)
        share_id = done["route_share"]["share_id"]
        engine = IntegrationEngine(self.settings, interval_seconds=60)
        engine.tick()
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM route_shares").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM mcp_confirmations").fetchone()[0], 1)
            old = int(time.time()) - 31 * 86400
            db.execute("UPDATE route_shares SET created_at=? WHERE id=?", (old, share_id))
            db.execute("UPDATE mcp_confirmations SET expires_at=?", (int(time.time()) - 86401,))
            db.commit()
        engine.tick()
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM route_shares").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM mcp_confirmations").fetchone()[0], 0)


class RevocationAndRaceTests(MCPAccountTestBase):
    def actor(self, access_token: str):
        import asyncio

        token = asyncio.run(self.provider.load_access_token(access_token))
        return mcp_actor(account_id=int(token.subject), client_id=token.client_id, grant_id=token.grant_id,
                         scopes=token.scopes, client_name="test")

    def queue_trip(self, actor, **overrides):
        captured = []
        args = {"device_id": self.alice_phone.device_id, "routeid": "TPE307", "pathid": 0,
                "board_stopid": "1001", "dest_stopid": "1003", **overrides}
        trip = trips_service.create_trip_request(self.settings, actor=actor, enqueue=lambda fn, *a: captured.append((fn, a)), **args)
        self.assertEqual(trip["push_status"], "queued")
        return trip, captured

    def test_revocation_cancels_queued_trip_and_share_before_any_push(self) -> None:
        client, tokens = self.authorize()
        actor = self.actor(tokens["access_token"])
        trip, trip_push = self.queue_trip(actor)
        share_push = []
        share = shares_service.create_route_share(self.settings, actor=actor, device_id=self.alice_phone.device_id,
                                                  routeid="TPE307", enqueue=lambda fn, *a: share_push.append((fn, a)))
        reminder, _ = self.confirm(tokens["access_token"], "create_arrival_reminder", self.weekly_reminder_args())
        revoked = self.client.post("/revoke", data={"client_id": client["client_id"], "token": tokens["refresh_token"]})
        self.assertEqual(revoked.status_code, 200)
        for fn, args in trip_push + share_push:
            fn(*args)
        self.assertEqual(self.sent, [])
        self.assertEqual(trips_service.get_trip_request(self.settings, account_id=actor.account_id,
                                                        request_id=trip["request_id"])["status"], "cancelled")
        self.assertEqual(shares_service.get_route_share(self.settings, account_id=actor.account_id,
                                                        share_id=share["share_id"])["status"], "cancelled")
        self.assertEqual(self.client.get("/api/v1/account/trip-requests/pending",
                                         headers=self.device_headers(self.alice_phone)).json()["requests"], [])
        # A reminder the user confirmed keeps running after the revocation.
        rows = self.client.get("/api/v1/account/reminders", headers=self.device_headers(self.alice_phone)).json()
        self.assertEqual([(r["reminder_id"], r["state"]) for r in rows["reminders"]],
                         [(reminder["reminder"]["reminder_id"], "active")])
        self.assertEqual(self.rpc("tools/list", token=tokens["access_token"]).status_code, 401)

    def test_expiry_between_queue_and_send_is_checked_at_send_time(self) -> None:
        _, tokens = self.authorize()
        actor = self.actor(tokens["access_token"])
        trip, captured = self.queue_trip(actor)
        with get_connection(self.settings.app_db_path) as db:
            db.execute("UPDATE mcp_grants SET expires_at=0 WHERE id=?", (actor.grant_id,))
            db.commit()
        for fn, args in captured:
            fn(*args)
        self.assertEqual(self.sent, [])
        self.assertEqual(self.client.get("/api/v1/account/trip-requests/pending",
                                         headers=self.device_headers(self.alice_phone)).json()["requests"], [])
        opened = self.client.post(f"/api/v1/account/trip-requests/{trip['request_id']}/status",
                                  headers=self.device_headers(self.alice_phone), json={"status": "started"})
        self.assertEqual(opened.status_code, 409)

    def test_revocation_committed_before_the_write_wins(self) -> None:
        _, tokens = self.authorize()
        actor = self.actor(tokens["access_token"])
        self.provider.revoke_grant(actor.grant_id, actor.account_id)
        for call in (
            lambda: self.queue_trip(actor),
            lambda: shares_service.create_route_share(self.settings, actor=actor, device_id=self.alice_phone.device_id, routeid="TPE307"),
        ):
            with self.assertRaises(IntegrationError) as caught:
                call()
            self.assertEqual(caught.exception.code, "authorization_revoked")
        self.assertEqual(self.sent, [])

    def test_connection_page_can_pause_the_clients_reminders(self) -> None:
        _, tokens = self.authorize()
        token = tokens["access_token"]
        self.confirm(token, "create_arrival_reminder", self.weekly_reminder_args())
        self.client.cookies.set("yabus_auth_token", self.alice_phone.token)
        page = self.client.get("/oauth/connections")
        self.assertIn("同時暫停它建立的 1 個到站提醒", page.text)
        self.assertIn("管理到站提醒", page.text)
        csrf = re.search("name='csrf' value='([^']+)'", page.text)[1]
        grant = self.provider.account_grants(self.alice_phone.account_id)[0]["id"]
        response = self.client.post("/oauth/connections", data={"grant_id": grant, "csrf": csrf, "pause_reminders": "1"},
                                    headers={"Origin": self.provider.issuer})
        self.client.cookies.clear()
        self.assertEqual(response.status_code, 303)
        rows = self.client.get("/api/v1/account/reminders", headers=self.device_headers(self.alice_phone)).json()
        self.assertEqual([(r["state"], r["source"]) for r in rows["reminders"]], [("paused", "mcp")])

    def test_reauthorization_moves_open_work_within_the_new_scopes(self) -> None:
        client, tokens = self.authorize()
        done, _ = self.confirm(tokens["access_token"], "request_trip_tracking", self.trip_args())
        request_id = done["trip_request"]["request_id"]
        _, same = self.authorize(client=client)
        self.assertEqual(self.ok(same["access_token"], "get_trip_status", {"request_id": request_id})["trip_request"]["status"], "pending")
        _, narrower = self.authorize("favorites:read trips:read", client=client)
        self.assertEqual(self.ok(narrower["access_token"], "get_trip_status",
                                 {"request_id": request_id})["trip_request"]["status"], "cancelled")

    def test_push_token_rotation_and_sign_out(self) -> None:
        _, tokens = self.authorize()
        actor = self.actor(tokens["access_token"])
        _, captured = self.queue_trip(actor)
        self.register_push(self.alice_phone, "fcm-alice-phone-2", "android",
                           {"trip_tracking": "confirm", "notifications": True, "route_share": True})
        for fn, args in captured:
            fn(*args)
        self.assertEqual([m["token"] for m in self.sent], ["fcm-alice-phone-2"])

        share_push = []
        share = shares_service.create_route_share(self.settings, actor=actor, device_id=self.alice_phone.device_id,
                                                  routeid="TPE307", pathid=0,
                                                  enqueue=lambda fn, *a: share_push.append((fn, a)))
        trip, trip_push = self.queue_trip(actor, board_stopid="1002", dest_stopid="1004")
        revoke_token(self.settings, authenticate_token(self.settings, self.alice_phone.token))
        for fn, args in share_push + trip_push:
            fn(*args)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(shares_service.get_route_share(self.settings, account_id=actor.account_id,
                                                        share_id=share["share_id"])["status"], "cancelled")
        self.assertEqual(trips_service.get_trip_request(self.settings, account_id=actor.account_id,
                                                        request_id=trip["request_id"])["status"], "cancelled")

    def test_account_deletion_removes_grants_and_shares(self) -> None:
        _, tokens = self.authorize()
        self.confirm(tokens["access_token"], "send_route_to_device",
                     {"device_id": str(self.alice_phone.device_id), "route_id": "TPE307"})
        delete_account(self.settings, authenticate_token(self.settings, self.alice_web.token))
        with get_connection(self.settings.app_db_path) as db:
            for table in ("route_shares", "mcp_grants", "arrival_reminders", "trip_requests"):
                self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0, table)
        self.assertEqual(self.rpc("tools/list", token=tokens["access_token"]).status_code, 401)


class RateLimitTests(MCPAccountTestBase):
    settings_overrides = {"mcp_account_writes_per_10_minutes": 2}

    def test_account_write_budget_and_durable_push_quota(self) -> None:
        _, tokens = self.authorize()
        token = tokens["access_token"]
        for stop in ("1001", "1002"):
            self.confirm(token, "create_arrival_reminder", self.weekly_reminder_args(stop_id=stop))
        preview = self.ok(token, "create_arrival_reminder", self.weekly_reminder_args(stop_id="1003"))
        limited = self.error(token, "create_arrival_reminder",
                             {**self.weekly_reminder_args(stop_id="1003"), "confirmation_token": preview["confirmation_token"]})
        self.assertIn("rate_limited", limited)
        reset_rate_limit_state()
        # The limited attempt did not use up the confirmation.
        self.ok(token, "create_arrival_reminder",
                {**self.weekly_reminder_args(stop_id="1003"), "confirmation_token": preview["confirmation_token"]})

    def test_durable_quota_for_trip_requests(self) -> None:
        _, tokens = self.authorize()
        actor = RevocationAndRaceTests.actor(self, tokens["access_token"])
        pairs = [("1001", "1002"), ("1001", "1003"), ("1001", "1004"), ("1002", "1003"), ("1002", "1004"), ("1003", "1004")]
        for index, (board, dest) in enumerate(pairs):
            call = lambda: trips_service.create_trip_request(  # noqa: E731
                self.settings, actor=actor, device_id=self.alice_phone.device_id, routeid="TPE307", pathid=0,
                board_stopid=board, dest_stopid=dest, quota=(5, 600))
            if index < 5:
                call()
            else:
                with self.assertRaises(IntegrationError) as caught:
                    call()
                self.assertEqual(caught.exception.code, "rate_limited")


class ClusterRoutingTests(MCPAccountTestBase):
    def test_account_endpoints_are_primary_and_public_mcp_stays_local(self) -> None:
        for path, method in (("/mcp", "POST"), ("/api/v1/account/route-shares", "POST"),
                             ("/api/v1/account/route-shares/share_x/opened", "POST"), ("/oauth/connections", "POST"),
                             ("/token", "POST"), ("/revoke", "POST"), ("/.well-known/oauth-protected-resource/mcp", "GET")):
            self.assertEqual(classify(path, method), Policy.PRIMARY, path)
        self.assertEqual(classify("/mcp/public", "POST"), Policy.PUBLIC)

    def test_replica_forwards_account_tool_calls_to_the_primary(self) -> None:
        from test_cluster_forwarding import ReplicaHarness

        _, tokens = self.authorize()
        forwarded: list[httpx.Request] = []

        def primary(request: httpx.Request) -> httpx.Response:
            forwarded.append(request)
            headers = {key: request.headers[key] for key in ("authorization", "content-type", "accept", "mcp-protocol-version")
                       if key in request.headers}
            response = self.client.request(request.method, request.url.path, content=request.content, headers=headers)
            return httpx.Response(response.status_code, content=response.content,
                                  headers={"content-type": response.headers.get("content-type", "application/json")})

        root = Path(self.directory.name) / "replica"
        root.mkdir()
        harness = ReplicaHarness(root, primary)
        harness.primary_up()
        response = harness.client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                  "params": {"name": "list_my_devices", "arguments": {}}},
            headers={"Authorization": "Bearer " + tokens["access_token"], "Accept": "application/json, text/event-stream",
                     "MCP-Protocol-Version": "2025-11-25"},
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(len(response.json()["result"]["structuredContent"]["devices"]), 2)
        self.assertEqual([request.url.path for request in forwarded], ["/mcp"])
        self.assertFalse(Path(harness.settings.app_db_path).exists(), "a replica never opens app.db")
        harness.primary_down()
        unavailable = harness.client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                                          headers={"Authorization": "Bearer " + tokens["access_token"]})
        self.assertEqual(unavailable.status_code, 503)
        self.assertEqual(unavailable.json()["code"], "primary_unavailable")


if __name__ == "__main__":
    unittest.main()
