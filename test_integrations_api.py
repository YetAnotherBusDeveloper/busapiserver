"""Integration features for the Discord bot and other clients.

Covers service authentication, account linking (including the identity check
that stops a forwarded /link code from granting access), the event outbox,
account-bound push registration, remote trip requests and arrival reminders.
Uses temporary databases, a fake FCM sender and synthetic realtime snapshots;
no network access.
"""

from __future__ import annotations

import sqlite3
import tempfile
import time
import unittest
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import db
from app.api.integrations import router as integrations_router
from app.auth_service import (
    OAuthIdentity,
    _upsert_login,
    authenticate_token,
    confirm_account_merge,
    delete_account,
    link_oauth_identity,
)
from app.config import Settings
from app.db import get_connection, init_app_db, init_db
from app.integrations import push as push_module
from app.integrations.common import install_error_handler
from app.integrations.devices import FOREGROUND_TRIP_TTL_SECONDS
from app.integrations.engine import IntegrationEngine
from app.integrations.events import (
    LEASE_SECONDS,
    MAX_ATTEMPTS,
    ack_events,
    lease_events,
)
from app.integrations.reminders import TAIPEI, estimate_for_stop, evaluate_reminders
from app.integrations.service_auth import hash_service_token
from app.integrations.transit import app_route_key, app_route_path, app_stop_id
from app.integrations.trips import expire_trip_requests
from app.rate_limit import (
    RATE_LIMIT_REQUESTS,
    check_rate_limit,
    request_rate_limit_key,
    reset_rate_limit_state,
)
from app.sync_realtime import RealtimeService
from app.tdx_client import TDXJSONResponse
from test_account_sync_api import _settings

SERVICE_TOKEN = "test-service-token-0123456789"
ALICE_DISCORD = "111111111111111111"
MALLORY_DISCORD = "222222222222222222"


def _seed_route(db_path: Path, routeid: str = "TPE307") -> None:
    with get_connection(db_path) as connection:
        connection.execute("INSERT INTO routes (routeid, name) VALUES (?, ?)", (routeid, routeid[3:]))
        connection.execute(
            "INSERT INTO paths (routeid, pathid, name) VALUES (?, 0, '往撫遠街')", (routeid,)
        )
        for seq, stopid, name in ((1, "1001", "板橋前站"), (2, "1002", "新月橋"), (3, "1003", "西門"), (4, "1004", "撫遠街")):
            connection.execute(
                "INSERT INTO stops (routeid, pathid, seq, stopid, name, lat, lon) VALUES (?, 0, ?, ?, ?, 25.0, 121.5)",
                (routeid, seq, stopid, name),
            )
        connection.commit()


class IntegrationApiTestBase(unittest.TestCase):
    def setUp(self) -> None:
        reset_rate_limit_state()
        self.directory = tempfile.TemporaryDirectory()
        base = _settings(Path(self.directory.name) / "bus.db")
        self.settings = Settings(
            **{
                **base.__dict__,
                "discord_bot_service_token_hashes": (hash_service_token(SERVICE_TOKEN),),
            }
        )
        init_db(self.settings.db_path)
        init_app_db(self.settings.app_db_path)
        _seed_route(self.settings.db_path)

        self.app = FastAPI()
        self.app.state.settings = self.settings
        install_error_handler(self.app)
        self.app.include_router(integrations_router)
        self.client = TestClient(self.app, base_url=self.settings.auth_public_base_url)

        self.sent_messages: list[dict] = []
        self._original_sender = push_module.fcm.send_one
        self._original_token = push_module.fcm.access_token
        push_module.fcm.access_token = lambda settings: "fcm-access"

        def fake_sender(settings, access_token, message):
            self.sent_messages.append(message)
            return None, None

        push_module.fcm.send_one = fake_sender

        self.alice = self._login("discord", ALICE_DISCORD, "alice-phone")
        self.bob = self._login("google", "bob-google", "bob-phone")

    def tearDown(self) -> None:
        push_module.fcm.send_one = self._original_sender
        push_module.fcm.access_token = self._original_token
        self.client.close()
        self.directory.cleanup()

    def _login(self, provider: str, user_id: str, device_key: str):
        return _upsert_login(
            self.settings,
            identity=OAuthIdentity(
                provider=provider,
                provider_user_id=user_id,
                email=None,
                display_name=device_key.split("-")[0],
                avatar_url=None,
            ),
            device_key=device_key,
            redirect_uri=self.settings.auth_public_base_url + "/account",
            device_name=f"{device_key} device",
        )

    @staticmethod
    def device(login) -> dict[str, str]:
        return {"Authorization": f"Bearer {login.token}"}

    @staticmethod
    def bot(discord_user: str | None = None) -> dict[str, str]:
        headers = {"X-YABus-Service-Token": SERVICE_TOKEN}
        if discord_user is not None:
            headers["X-YABus-Discord-User"] = discord_user
        return headers

    def link_alice(self, login=None) -> None:
        """Link ALICE_DISCORD, approved by ``login`` (Alice's account by default)."""
        code = self.client.post(
            "/api/v1/integrations/discord/link-requests",
            headers=self.bot(),
            json={"discord_user_id": ALICE_DISCORD, "discord_name": "alice#0"},
        ).json()["code"]
        response = self.client.post(
            "/api/v1/account/integrations/link-requests/approve",
            headers=self.device(login or self.alice),
            json={"code": code},
        )
        self.assertEqual(response.status_code, 200, response.text)

    def register_alice_push(self) -> None:
        response = self.client.put(
            "/api/v1/account/devices/current/push",
            headers=self.device(self.alice),
            json={
                "token": "fcm-alice",
                "platform": "android",
                "capabilities": {"trip_tracking": "confirm", "notifications": True},
            },
        )
        self.assertEqual(response.status_code, 200, response.text)


class ServiceAuthAndLinkingTests(IntegrationApiTestBase):
    def test_service_endpoints_require_a_valid_service_token(self) -> None:
        for headers in ({}, {"X-YABus-Service-Token": "wrong"}):
            response = self.client.post(
                "/api/v1/integrations/discord/link-requests",
                headers=headers,
                json={"discord_user_id": ALICE_DISCORD},
            )
            self.assertEqual(response.status_code, 401)
            self.assertEqual(response.json()["code"], "service_auth_required")

    def test_discord_user_header_alone_is_never_trusted(self) -> None:
        self.link_alice()
        response = self.client.get(
            "/api/v1/account/favorites", headers={"X-YABus-Discord-User": ALICE_DISCORD}
        )
        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json()["code"], "auth_required")

    def test_unlinked_or_missing_acting_user_is_rejected(self) -> None:
        response = self.client.get("/api/v1/account/favorites", headers=self.bot(ALICE_DISCORD))
        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json()["code"], "not_linked")
        response = self.client.get("/api/v1/account/favorites", headers=self.bot())
        self.assertEqual(response.status_code, 400)
        response = self.client.get("/api/v1/account/favorites", headers=self.bot("not-a-snowflake"))
        self.assertEqual(response.json()["code"], "invalid_discord_user")

    def test_link_flow_grants_scoped_access_and_codes_are_single_use(self) -> None:
        created = self.client.post(
            "/api/v1/integrations/discord/link-requests",
            headers=self.bot(),
            json={"discord_user_id": ALICE_DISCORD, "discord_name": "alice"},
        ).json()
        self.assertTrue(created["url"].startswith("https://bus.example.test/account#discord_link="))
        preview = self.client.post(
            "/api/v1/account/integrations/link-requests/preview",
            headers=self.device(self.alice),
            json={"code": created["code"]},
        ).json()
        self.assertTrue(preview["identity_matches"])
        self.assertEqual(preview["discord_user_id"], ALICE_DISCORD)
        approved = self.client.post(
            "/api/v1/account/integrations/link-requests/approve",
            headers=self.device(self.alice),
            json={"code": created["code"]},
        )
        self.assertEqual(approved.status_code, 200)
        again = self.client.post(
            "/api/v1/account/integrations/link-requests/approve",
            headers=self.device(self.alice),
            json={"code": created["code"]},
        )
        self.assertEqual(again.json()["code"], "link_code_invalid")

        status = self.client.get("/api/v1/account/integrations/status", headers=self.bot(ALICE_DISCORD)).json()
        self.assertEqual(status["via"], "service")
        self.assertIn("reminders:write", status["scopes"])
        favorites = self.client.get("/api/v1/account/favorites", headers=self.bot(ALICE_DISCORD))
        self.assertEqual(favorites.status_code, 200)
        self.assertFalse(favorites.json()["has_data"])

        links = self.client.get("/api/v1/account/integrations/links", headers=self.device(self.alice)).json()
        self.assertEqual([link["external_user_id"] for link in links["links"]], [ALICE_DISCORD])

    def test_forwarded_code_cannot_link_someone_elses_account(self) -> None:
        # Mallory asks for a code for her own Discord account and sends it to Bob.
        code = self.client.post(
            "/api/v1/integrations/discord/link-requests",
            headers=self.bot(),
            json={"discord_user_id": MALLORY_DISCORD},
        ).json()["code"]
        preview = self.client.post(
            "/api/v1/account/integrations/link-requests/preview",
            headers=self.device(self.bob),
            json={"code": code},
        ).json()
        self.assertFalse(preview["identity_matches"])
        response = self.client.post(
            "/api/v1/account/integrations/link-requests/approve",
            headers=self.device(self.bob),
            json={"code": code},
        )
        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json()["code"], "discord_identity_mismatch")
        response = self.client.get("/api/v1/account/favorites", headers=self.bot(MALLORY_DISCORD))
        self.assertEqual(response.json()["code"], "not_linked")

    def test_expired_code_is_refused(self) -> None:
        code = self.client.post(
            "/api/v1/integrations/discord/link-requests",
            headers=self.bot(),
            json={"discord_user_id": ALICE_DISCORD},
        ).json()["code"]
        with get_connection(self.settings.app_db_path) as connection:
            connection.execute("UPDATE integration_link_requests SET expires_at = 1")
            connection.commit()
        response = self.client.post(
            "/api/v1/account/integrations/link-requests/approve",
            headers=self.device(self.alice),
            json={"code": code},
        )
        self.assertEqual(response.status_code, 410)

    def test_unlink_and_identity_removal_end_access(self) -> None:
        self.link_alice()
        self.assertEqual(
            self.client.get("/api/v1/account/favorites", headers=self.bot(ALICE_DISCORD)).status_code, 200
        )
        with get_connection(self.settings.app_db_path) as connection:
            connection.execute("DELETE FROM account_oauth_identities WHERE provider = 'discord'")
            connection.commit()
        self.assertEqual(
            self.client.get("/api/v1/account/favorites", headers=self.bot(ALICE_DISCORD)).json()["code"],
            "not_linked",
        )

    def test_bot_unlink_and_web_revoke(self) -> None:
        self.link_alice()
        response = self.client.post(
            "/api/v1/integrations/discord/unlink", headers=self.bot(), json={"discord_user_id": ALICE_DISCORD}
        )
        self.assertTrue(response.json()["revoked"])
        self.assertEqual(
            self.client.get("/api/v1/account/favorites", headers=self.bot(ALICE_DISCORD)).json()["code"],
            "not_linked",
        )
        self.link_alice()
        link_id = self.client.get(
            "/api/v1/account/integrations/links", headers=self.device(self.alice)
        ).json()["links"][0]["link_id"]
        self.assertEqual(
            self.client.delete(
                f"/api/v1/account/integrations/links/{link_id}", headers=self.device(self.bob)
            ).status_code,
            404,
        )
        self.client.delete(f"/api/v1/account/integrations/links/{link_id}", headers=self.device(self.alice))
        self.assertEqual(
            self.client.get("/api/v1/account/favorites", headers=self.bot(ALICE_DISCORD)).json()["code"],
            "not_linked",
        )

    def test_service_actor_cannot_use_device_only_endpoints(self) -> None:
        self.link_alice()
        for method, path, body in (
            ("put", "/api/v1/account/devices/current/push", {"token": "x", "platform": "android"}),
            ("get", "/api/v1/account/integrations/links", None),
            ("post", "/api/v1/account/integrations/link-requests/approve", {"code": "abc"}),
            ("get", "/api/v1/account/trip-requests/pending", None),
        ):
            kwargs = {"headers": self.bot(ALICE_DISCORD)}
            if body is not None:
                kwargs["json"] = body
            response = getattr(self.client, method)(path, **kwargs)
            self.assertEqual(response.status_code, 403, path)
            self.assertEqual(response.json()["code"], "device_required", path)

    def test_rate_limit_key_is_per_acting_user_for_the_service(self) -> None:
        request = SimpleNamespace(
            headers={"x-yabus-service-token": SERVICE_TOKEN, "x-yabus-discord-user": ALICE_DISCORD},
            app=SimpleNamespace(state=SimpleNamespace(settings=self.settings)),
            state=SimpleNamespace(),
            cookies={},
            client=SimpleNamespace(host="10.0.0.1"),
        )
        self.assertEqual(request_rate_limit_key(request), f"svc:discord-bot:{ALICE_DISCORD}")
        request.headers = {"x-yabus-service-token": "wrong"}
        request.state = SimpleNamespace()
        self.assertEqual(request_rate_limit_key(request), "ip:10.0.0.1")

    def test_link_traffic_does_not_exhaust_event_lease_or_ack_budgets(self) -> None:
        root = "/api/v1/integrations/discord"
        with self.client as client:
            self.assertEqual(client.get(f"{root}/events", headers=self.bot()).status_code, 200)
            for n in range(RATE_LIMIT_REQUESTS):
                response = client.post(
                    f"{root}/link-requests", headers=self.bot(), json={"discord_user_id": str(10000 + n)},
                )
                self.assertEqual(response.status_code, 200)
            self.assertEqual(client.post(f"{root}/events/ack", headers=self.bot(), json={}).status_code, 200)
            self.assertEqual(client.get(f"{root}/events", headers=self.bot()).status_code, 200)

    def test_link_and_unlink_use_the_body_subjects_account_budget(self) -> None:
        root = "/api/v1/integrations/discord"
        for _ in range(RATE_LIMIT_REQUESTS - 1):
            check_rate_limit(f"svc:discord-bot:{ALICE_DISCORD}", "global")
        alice = {"discord_user_id": ALICE_DISCORD}
        # An acting header cannot change the subject of this service operation.
        self.assertEqual(self.client.post(
            f"{root}/link-requests", headers=self.bot(MALLORY_DISCORD), json=alice,
        ).status_code, 200)
        blocked = self.client.post(f"{root}/unlink", headers=self.bot(), json=alice)
        self.assertEqual(blocked.status_code, 429)
        self.assertIn("retry-after", blocked.headers)
        self.assertEqual(self.client.get(
            "/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD),
        ).status_code, 429)
        self.assertEqual(self.client.post(
            f"{root}/unlink", headers=self.bot(), json={"discord_user_id": MALLORY_DISCORD},
        ).status_code, 200)

    def test_service_poll_and_ack_are_separately_capped_regardless_of_acting_header(self) -> None:
        path = "/api/v1/integrations/discord/events"
        with self.client as client:
            for _ in range(RATE_LIMIT_REQUESTS):
                self.assertEqual(client.get(path, headers=self.bot()).status_code, 200)
            self.assertEqual(client.get(path, headers=self.bot(ALICE_DISCORD)).status_code, 429)
            for _ in range(RATE_LIMIT_REQUESTS):
                self.assertEqual(client.post(f"{path}/ack", headers=self.bot(), json={}).status_code, 200)
            self.assertEqual(client.post(f"{path}/ack", headers=self.bot(ALICE_DISCORD), json={}).status_code, 429)

    def test_invalid_service_credentials_still_consume_the_normal_ip_budget(self) -> None:
        ip = "192.0.2.5"
        for _ in range(RATE_LIMIT_REQUESTS - 1):
            check_rate_limit(f"ip:{ip}", "global")
        headers = {**self.bot(ALICE_DISCORD), "X-YABus-Service-Token": "wrong", "CF-Connecting-IP": ip}
        path = "/api/v1/integrations/discord/events"
        self.assertEqual(self.client.get(path, headers=headers).status_code, 401)
        self.assertEqual(self.client.post(f"{path}/ack", headers=headers, json={}).status_code, 429)
        self.assertEqual(self.client.get(path, headers={**self.bot(), "CF-Connecting-IP": ip}).status_code, 200)


class ForegroundTripTests(IntegrationApiTestBase):
    endpoint = "/api/v1/account/devices/current/foreground-trip"

    def setUp(self) -> None:
        super().setUp()
        self.link_alice()

    def targets(self):
        response = self.client.get("/api/v1/account/devices/targets", headers=self.bot(ALICE_DISCORD))
        self.assertEqual(response.status_code, 200, response.text)
        return {item["device_id"]: item for item in response.json()["devices"]}

    def declare(self, login, enabled=True, platform="ios"):
        body = {"platform": platform, "enabled": enabled}
        response = self.client.put(self.endpoint, headers=self.device(login), json=body)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), {"ok": True, **body})

    def test_only_a_device_can_explicitly_register_its_own_native_prompt(self) -> None:
        body = {"platform": "ios", "enabled": True}
        for headers, status in (({}, 401), (self.bot(ALICE_DISCORD), 403)):
            self.assertEqual(self.client.put(self.endpoint, headers=headers, json=body).status_code, status)
        for invalid in (
            {"platform": "ios"},
            {**body, "platform": "web"},
            {**body, "enabled": "true"},
            {**body, "device_id": str(self.alice.device_id)},
            {**body, "trip_tracking": "auto"},
            {**body, "token": "not-a-push-token"},
        ):
            response = self.client.put(self.endpoint, headers=self.device(self.alice), json=invalid)
            self.assertEqual(response.status_code, 422, response.text)
        # Pulling pending requests alone never implicitly enables a device.
        self.client.get("/api/v1/account/trip-requests/pending", headers=self.device(self.alice))
        self.assertFalse(self.targets()[str(self.alice.device_id)]["can_start_trip"])

    def test_foreground_device_can_decline_a_request_without_any_push(self) -> None:
        phone_id = str(self.alice.device_id)
        self.declare(self.alice)
        self.declare(self.alice)
        phone = self.targets()[phone_id]
        self.assertTrue(phone["can_start_trip"])
        self.assertEqual(phone["trip_tracking"], "confirm")
        self.assertIsNone(phone["push_platform"])
        self.assertFalse(phone["can_receive_reminders"])
        response = self.client.post(
            "/api/v1/account/trip-requests",
            headers=self.bot(ALICE_DISCORD),
            json={
                "device_id": phone_id, "routeid": "TPE307", "pathid": 0,
                "board_stopid": "1001", "dest_stopid": "1003",
            },
        )
        self.assertEqual(response.status_code, 201, response.text)
        request = response.json()
        self.assertEqual(request["status"], "pending")
        self.assertEqual(request["push_status"], "skipped:no_push_device")
        self.assertEqual(self.sent_messages, [])
        pending = self.client.get(
            "/api/v1/account/trip-requests/pending", headers=self.device(self.alice)
        ).json()["requests"]
        self.assertEqual([item["status"] for item in pending], ["delivered"])
        declined = self.client.post(
            f"/api/v1/account/trip-requests/{request['request_id']}/status",
            headers=self.device(self.alice),
            json={"status": "declined", "reason": "user_declined"},
        )
        self.assertEqual(declined.json()["status"], "declined")
        self.declare(self.alice, enabled=False)
        self.assertFalse(self.targets()[phone_id]["can_start_trip"])

    def test_other_devices_keep_their_own_capabilities_and_push(self) -> None:
        self.register_alice_push()
        tablet = self._login("discord", ALICE_DISCORD, "alice-tablet")
        other = self._login("discord", ALICE_DISCORD, "alice-other")
        self.declare(tablet, platform="android")
        targets = self.targets()
        self.assertEqual(len(targets), 3)
        self.assertEqual(targets[str(self.alice.device_id)]["push_platform"], "android")
        self.assertTrue(targets[str(self.alice.device_id)]["can_receive_reminders"])
        self.assertTrue(targets[str(tablet.device_id)]["can_start_trip"])
        self.assertFalse(targets[str(other.device_id)]["can_start_trip"])
        self.declare(tablet, enabled=False, platform="android")
        self.assertTrue(self.targets()[str(self.alice.device_id)]["can_start_trip"])

    def test_declaration_expires_independently_of_account_activity_and_on_new_login(self) -> None:
        phone_id = str(self.alice.device_id)
        self.declare(self.alice)
        with get_connection(self.settings.app_db_path) as db:
            at = db.execute("SELECT updated_at FROM account_foreground_trip_devices").fetchone()[0]
            db.execute("UPDATE account_devices SET last_seen_at = ? WHERE id = ?", (at + 1, self.alice.device_id))
            db.commit()
        with patch("app.integrations.devices.now_seconds", return_value=at + FOREGROUND_TRIP_TTL_SECONDS):
            self.assertFalse(self.targets()[phone_id]["can_start_trip"])
        self.declare(self.alice)
        with get_connection(self.settings.app_db_path) as db:
            db.execute("UPDATE account_devices SET last_seen_at = 1 WHERE id = ?", (self.alice.device_id,))
            db.commit()
        self.assertFalse(self.targets()[phone_id]["can_start_trip"])
        self.declare(self.alice)
        self.assertTrue(self.targets()[phone_id]["can_start_trip"])
        renewed = self._login("discord", ALICE_DISCORD, "alice-phone")
        self.assertEqual(renewed.device_id, self.alice.device_id)
        self.assertFalse(self.targets()[phone_id]["can_start_trip"])
        self.declare(renewed)
        self.assertTrue(self.targets()[phone_id]["can_start_trip"])


class TripRequestTests(IntegrationApiTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.link_alice()
        self.register_alice_push()
        self.alice_device_id = str(self.alice.device_id)

    def create(self, **overrides):
        body = {
            "device_id": self.alice_device_id,
            "routeid": "TPE307",
            "pathid": 0,
            "board_stopid": "1001",
            "dest_stopid": "1003",
        }
        body.update(overrides)
        return self.client.post("/api/v1/account/trip-requests", headers=self.bot(ALICE_DISCORD), json=body)

    def test_targets_show_which_devices_can_start_a_trip(self) -> None:
        targets = self.client.get(
            "/api/v1/account/devices/targets", headers=self.bot(ALICE_DISCORD)
        ).json()["devices"]
        self.assertEqual(len(targets), 1)
        self.assertTrue(targets[0]["can_start_trip"])
        self.assertEqual(targets[0]["device_name"], "alice-phone device")

    def test_full_flow_reports_every_status_back_to_discord(self) -> None:
        response = self.create()
        self.assertEqual(response.status_code, 201, response.text)
        created = response.json()
        self.assertEqual(created["status"], "pending")
        self.assertEqual(created["push_status"], "queued")
        after = self.push_result(created)
        self.assertEqual((after["push_status"], after["status"]), ("sent", "pending"))
        message = self.sent_messages[-1]
        self.assertEqual(message["token"], "fcm-alice")
        self.assertEqual(message["data"]["type"], "trip_request")
        self.assertIn(f"tripRequest={created['request_id']}", message["data"]["link"])
        self.assertIn("destinationStopId=1003", message["data"]["link"])
        self.assertEqual(message["android"]["priority"], "high")
        self.assertIn("notification", message)

        duplicate = self.create()
        self.assertEqual(duplicate.status_code, 200)
        self.assertTrue(duplicate.json()["duplicate"])
        self.assertEqual(len(self.sent_messages), 1, "a duplicate must not push again")

        pending = self.client.get(
            "/api/v1/account/trip-requests/pending", headers=self.device(self.alice)
        ).json()["requests"]
        self.assertEqual([item["status"] for item in pending], ["delivered"])
        started = self.client.post(
            f"/api/v1/account/trip-requests/{created['request_id']}/status",
            headers=self.device(self.alice),
            json={"status": "started"},
        ).json()
        self.assertEqual(started["status"], "started")

        events = lease_events(self.settings, client_id="discord-bot")
        self.assertEqual(
            [(event["kind"], event["payload"]["status"]) for event in events],
            [("trip_request_status", "delivered"), ("trip_request_status", "started")],
        )
        self.assertTrue(all(event["discord_user_id"] == ALICE_DISCORD for event in events))

        cancel = self.client.post(
            f"/api/v1/account/trip-requests/{created['request_id']}/cancel", headers=self.bot(ALICE_DISCORD)
        )
        self.assertEqual(cancel.status_code, 409)
        self.assertEqual(cancel.json()["status"], "started")

    def test_validation(self) -> None:
        self.assertEqual(self.create(board_stopid="1003", dest_stopid="1001").json()["code"], "invalid_trip")
        self.assertEqual(self.create(dest_stopid="9999").json()["code"], "stop_not_found")
        self.assertEqual(self.create(routeid="TPE000").json()["code"], "route_not_found")
        bob_device = str(self.bob.device_id)
        self.assertEqual(self.create(device_id=bob_device).json()["code"], "device_not_found")
        self.assertEqual(self.create(device_id="abc").status_code, 404)

    def test_repeated_stop_uses_first_occurrence_like_the_bot_selector(self) -> None:
        # The selector sends just an ID for A in A -> B -> A -> C.
        with get_connection(self.settings.db_path) as connection:
            connection.execute(
                "UPDATE stops SET stopid = '1001' WHERE routeid = 'TPE307' AND pathid = 0 AND seq = 3"
            )
            connection.commit()
        response = self.create(dest_stopid="1002")
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()["board_stop"], {"stopid": "1001", "name": "板橋前站"})
        self.assertEqual(self.create(board_stopid="1002", dest_stopid="1001").json()["code"], "invalid_trip")

    def test_other_devices_cannot_report_and_bob_cannot_read(self) -> None:
        request_id = self.create().json()["request_id"]
        response = self.client.post(
            f"/api/v1/account/trip-requests/{request_id}/status",
            headers=self.device(self.bob),
            json={"status": "started"},
        )
        self.assertEqual(response.status_code, 404)
        response = self.client.get(f"/api/v1/account/trip-requests/{request_id}", headers=self.device(self.bob))
        self.assertEqual(response.status_code, 404)

    def test_new_request_supersedes_and_expiry_is_reported(self) -> None:
        first = self.create().json()
        second = self.create(dest_stopid="1004").json()
        self.assertEqual(
            self.client.get(
                f"/api/v1/account/trip-requests/{first['request_id']}", headers=self.bot(ALICE_DISCORD)
            ).json()["status"],
            "superseded",
        )
        with get_connection(self.settings.app_db_path) as connection:
            connection.execute("UPDATE trip_requests SET expires_at = 1 WHERE id = ?", (second["request_id"],))
            connection.commit()
        # Before the sweep, reads already say expired and the device cannot start it.
        response = self.client.post(
            f"/api/v1/account/trip-requests/{second['request_id']}/status",
            headers=self.device(self.alice),
            json={"status": "started"},
        )
        self.assertEqual(response.json()["code"], "trip_request_closed")
        self.assertEqual(expire_trip_requests(self.settings), 1)
        kinds = [(event["payload"]["request_id"], event["payload"]["status"]) for event in lease_events(self.settings, client_id="discord-bot")]
        self.assertIn((first["request_id"], "superseded"), kinds)
        self.assertIn((second["request_id"], "expired"), kinds)

    def test_replacement_before_sweep_preserves_expiry_and_emits_it_once(self) -> None:
        first = self.create(ttl_seconds=60).json()
        path = f"/api/v1/account/trip-requests/{first['request_id']}"
        with patch("app.integrations.trips.now_seconds", return_value=first["expires_at"] - 1):
            self.assertTrue(self.create().json()["duplicate"])
        with patch("app.integrations.trips.now_seconds", return_value=first["expires_at"]):
            self.assertEqual(self.client.get(path, headers=self.bot(ALICE_DISCORD)).json()["status"], "expired")
            replacement = self.create()
            self.assertEqual(replacement.status_code, 201)
            self.assertEqual(self.client.get(path, headers=self.bot(ALICE_DISCORD)).json()["status"], "expired")
            self.assertEqual(expire_trip_requests(self.settings), 0)
        [event] = lease_events(self.settings, client_id="discord-bot")
        self.assertEqual(event["kind"], "trip_request_status")
        self.assertEqual(event["payload"]["request_id"], first["request_id"])
        self.assertEqual(event["payload"]["status"], "expired")

    def test_failure_reasons_are_normalized(self) -> None:
        request_id = self.create().json()["request_id"]
        result = self.client.post(
            f"/api/v1/account/trip-requests/{request_id}/status",
            headers=self.device(self.alice),
            json={"status": "failed", "reason": "made-up"},
        ).json()
        self.assertEqual((result["status"], result["status_reason"]), ("failed", "other"))

    def test_device_without_push_gets_pull_only_request(self) -> None:
        self.client.delete("/api/v1/account/devices/current/push", headers=self.device(self.alice))
        self.assertEqual(self.create().json()["code"], "device_unavailable")
        self.client.put("/api/v1/account/devices/current/foreground-trip", headers=self.device(self.alice),
                        json={"platform": "ios", "enabled": True})
        created = self.create().json()
        self.assertEqual(created["push_status"], "skipped:no_push_device")
        self.assertEqual(self.sent_messages, [])

    def push_result(self, created):
        return self.client.get(
            f"/api/v1/account/trip-requests/{created['request_id']}", headers=self.bot(ALICE_DISCORD)
        ).json()

    def test_invalid_push_removes_only_the_registration_that_failed(self) -> None:
        attempted = []

        def rotate_during_send(settings, access_token, message):
            attempted.append(message["token"])
            if len(attempted) == 1:
                self.client.put("/api/v1/account/devices/current/push", headers=self.device(self.alice),
                                json={"token": "fcm-replacement", "platform": "android",
                                      "capabilities": {"notifications": True, "trip_tracking": "confirm"}})
                return "UNREGISTERED", None
            return ("NOT_FOUND" if len(attempted) == 2 else "UNREGISTERED"), None

        push_module.fcm.send_one = rotate_during_send
        self.assertEqual(self.push_result(self.create().json())["push_status"], "failed")
        self.assertEqual(self.push_result(self.create(dest_stopid="1004").json())["push_status"], "failed")
        self.assertEqual(attempted, ["fcm-alice", "fcm-replacement"])
        self.assertEqual(self.push_result(self.create(dest_stopid="1002").json())["push_status"], "failed")
        self.assertEqual(attempted[-1], "fcm-replacement")
        self.assertEqual(self.create().json()["code"], "device_unavailable")

    def test_non_object_fcm_error_does_not_abort_a_pending_trip_or_clear_its_token(self) -> None:
        response = Mock(ok=False, status_code=503)
        response.json.return_value = ["temporarily unavailable"]
        push_module.fcm.send_one = self._original_sender
        with patch.object(push_module.fcm.requests.Session, "post", return_value=response), patch("app.fcm.time.sleep"):
            result = self.create()
        self.assertEqual(result.status_code, 201)
        self.assertEqual(self.push_result(result.json())["push_status"], "failed")
        self.assertEqual(push_module.fcm.error_code(response), "HTTP_503")
        self.assertEqual(len(push_module.device_push_entries(self.settings, account_id=self.alice.account_id)), 1)


class ReminderTests(IntegrationApiTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.link_alice()
        self.register_alice_push()

    def create(self, **overrides):
        body = {
            "routeid": "TPE307",
            "pathid": 0,
            "stopid": "1002",
            "threshold_minutes": 5,
            "schedule": {"weekdays": [1, 2, 3, 4, 5], "start": "07:30", "end": "08:30"},
            "channels": ["discord", "app"],
        }
        body.update(overrides)
        return self.client.post("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD), json=body)

    @staticmethod
    def at(text: str) -> int:
        return int(datetime.fromisoformat(text).replace(tzinfo=TAIPEI).timestamp())

    @staticmethod
    def snapshot(now: int, eta: int | None, *, age: int = 10, message: str = "") -> dict:
        return {
            "routeid": "TPE307",
            "paths": [
                {
                    "pathid": 0,
                    "stops": [
                        {
                            "stopid": "1002",
                            "eta": eta,
                            "message": message,
                            "updated_at": now - age,
                            "eta_reference_at": now,
                            "etas": [],
                        }
                    ],
                }
            ],
        }

    def test_crud_and_validation(self) -> None:
        created = self.create()
        self.assertEqual(created.status_code, 201, created.text)
        reminder = created.json()
        self.assertEqual(reminder["stop_name"], "新月橋")
        self.assertEqual(reminder["schedule"]["start"], "07:30")
        self.assertIn("/route/tpe/", reminder["app_link"])
        self.assertEqual(reminder["warnings"], [])

        for overrides, code in (
            ({"threshold_minutes": 0}, "invalid_threshold"),
            ({"schedule": {"weekdays": [8], "start": "07:30", "end": "08:30"}}, "invalid_schedule"),
            ({"schedule": {"weekdays": [1], "start": "09:00", "end": "08:00"}}, "invalid_schedule"),
            ({"schedule": {"once_minutes": 600}}, "invalid_schedule"),
            ({"channels": ["sms"]}, "invalid_channels"),
            ({"stopid": "nope"}, "stop_not_found"),
        ):
            response = self.create(**overrides)
            self.assertEqual(response.json().get("code"), code, overrides)

        listed = self.client.get("/api/v1/account/reminders", headers=self.device(self.alice)).json()["reminders"]
        self.assertEqual(len(listed), 1)
        patched = self.client.patch(
            f"/api/v1/account/reminders/{reminder['reminder_id']}",
            headers=self.bot(ALICE_DISCORD),
            json={"enabled": False, "threshold_minutes": 8},
        ).json()
        self.assertEqual((patched["enabled"], patched["threshold_minutes"]), (False, 8))
        self.assertEqual(
            self.client.delete(
                f"/api/v1/account/reminders/{reminder['reminder_id']}", headers=self.device(self.bob)
            ).status_code,
            404,
        )
        self.client.delete(f"/api/v1/account/reminders/{reminder['reminder_id']}", headers=self.bot(ALICE_DISCORD))
        self.assertEqual(self.client.get("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD)).json()["reminders"], [])

    def test_discord_channel_from_the_app_needs_a_link(self) -> None:
        response = self.client.post(
            "/api/v1/account/reminders",
            headers=self.device(self.bob),
            json={
                "routeid": "TPE307",
                "pathid": 0,
                "stopid": "1002",
                "threshold_minutes": 5,
                "schedule": {"once_minutes": 30},
                "channels": ["discord"],
            },
        )
        self.assertEqual(response.json()["code"], "discord_not_linked")
        response = self.client.post(
            "/api/v1/account/reminders",
            headers=self.device(self.bob),
            json={
                "routeid": "TPE307",
                "pathid": 0,
                "stopid": "1002",
                "threshold_minutes": 5,
                "schedule": {"once_minutes": 30},
                "channels": ["app"],
            },
        )
        self.assertEqual(response.json()["warnings"], ["no_push_device"])

    def test_fires_once_per_window_and_ignores_stale_or_missing_estimates(self) -> None:
        reminder_id = self.create().json()["reminder_id"]
        monday_0800 = self.at("2026-12-07T08:00:00")
        calls = []

        def provider_for(snapshot):
            def provider(routeid):
                calls.append(routeid)
                return snapshot
            return provider

        # Outside the window: not even evaluated.
        saturday = self.at("2026-12-12T08:00:00")
        result = evaluate_reminders(self.settings, provider_for(self.snapshot(saturday, 60)), now=saturday)
        self.assertEqual((result.evaluated, calls), (0, []))

        # Bus 12 minutes away: waiting.
        result = evaluate_reminders(self.settings, provider_for(self.snapshot(monday_0800, 720)), now=monday_0800)
        self.assertEqual(result.fired, 0)
        # Stale estimate that *would* match: still nothing.
        result = evaluate_reminders(
            self.settings, provider_for(self.snapshot(monday_0800, 120, age=600)), now=monday_0800
        )
        self.assertEqual(result.fired, 0)
        status = self.client.get("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD)).json()["reminders"][0]
        self.assertEqual(status["last_status"], "no_realtime")

        # 4.5 minutes away (source data 30 s old, ETA already adjusted to the
        # snapshot's eta_reference_at = now): fires, once.
        result = evaluate_reminders(
            self.settings, provider_for(self.snapshot(monday_0800, 270, age=30)), now=monday_0800
        )
        self.assertEqual(result.fired, 1)
        result = evaluate_reminders(
            self.settings, provider_for(self.snapshot(monday_0800 + 60, 30)), now=monday_0800 + 60
        )
        self.assertEqual(result.fired, 0, "ETA fluctuation must not fire twice in one window")

        events = lease_events(self.settings, client_id="discord-bot")
        self.assertEqual([event["kind"] for event in events], ["arrival_reminder"])
        self.assertEqual(events[0]["payload"]["reminder_id"], reminder_id)
        self.assertEqual(events[0]["payload"]["eta_seconds"], 270)
        app_pushes = [m for m in self.sent_messages if m["data"]["type"] == "arrival_reminder"]
        self.assertEqual(len(app_pushes), 1)
        self.assertIn("307", app_pushes[0]["notification"]["title"])

        # Next day it may fire again.
        tuesday = monday_0800 + 86400
        result = evaluate_reminders(self.settings, provider_for(self.snapshot(tuesday, 60)), now=tuesday)
        self.assertEqual(result.fired, 1)

    def test_failed_refresh_cannot_fire_an_arrival_by_counting_down_an_old_eta(self) -> None:
        self.create(threshold_minutes=1)
        now = self.at("2026-12-07T08:00:00")
        # The cache kept an ETA of 75 on a failed refresh. Counting down
        # another 20 seconds would turn it into a false one-minute alert.
        old = dict(self.snapshot(now - 20, 75, age=0), stale=True)
        result = evaluate_reminders(self.settings, lambda _: old, now=now)
        self.assertEqual(result.fired, 0)
        self.assertEqual(self.sent_messages, [])
        self.assertEqual(lease_events(self.settings, client_id="discord-bot"), [])
        reminder = self.client.get("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD)).json()["reminders"][0]
        self.assertEqual((reminder["last_status"], reminder["last_fired_at"]), ("no_realtime", None))

        fresh = dict(self.snapshot(now + 30, 55), stale=False)
        for offset, expected in ((30, 1), (35, 0)):
            result = evaluate_reminders(self.settings, lambda _: fresh, now=now + offset)
            self.assertEqual(result.fired, expected)
        events = lease_events(self.settings, client_id="discord-bot")
        self.assertEqual([event["payload"]["eta_seconds"] for event in events], [55])
        self.assertEqual(len(self.sent_messages), 1)

    def test_only_the_old_stop_is_suppressed_in_a_fresh_mixed_age_cache_entry(self) -> None:
        now = self.at("2026-12-07T08:00:00")
        settings = replace(self.settings, tdx_cities=("Taipei",), realtime_cache_ttl=15)
        service = RealtimeService(settings, Mock())
        for stopid in ("1001", "1002"):
            self.assertEqual(self.create(stopid=stopid).status_code, 201)
        snapshot = self.snapshot(now - 5, 120, age=0)
        snapshot["paths"][0]["stops"].insert(0, {
            "stopid": "1001", "eta": 60, "updated_at": now - 95, "eta_reference_at": now - 5,
        })
        with patch("app.sync_realtime.time", wraps=time) as clock:
            clock.time.return_value = now
            service._set_cached("TPE307", snapshot)
            self.assertTrue(service.get_snapshot("TPE307")["stale"])  # UI still warns about the route
            result = evaluate_reminders(
                settings, batch_snapshot_provider=service.get_batch_snapshots, now=now,
            )
            self.assertEqual((result.evaluated, result.fired), (2, 1))
            [event] = lease_events(settings, client_id="discord-bot")
            self.assertEqual((event["payload"]["stopid"], event["payload"]["eta_seconds"]), ("1002", 115))
            self.assertEqual(len(self.sent_messages), 1)

            # A failed forced refresh while the entry is still within its TTL
            # must override the old stop warning, including on subsequent hits.
            with patch.object(service, "_refresh_city_cache", side_effect=TimeoutError):
                fallback = service.get_snapshot("TPE307", force_refresh=True)
            for retained in (fallback, service.get_batch_snapshots(["TPE307"])["TPE307"]):
                self.assertEqual(estimate_for_stop(retained, pathid=0, stopid="1002", now=now).status, "no_realtime")
            service._set_cached("TPE307", snapshot)
            clock.time.return_value = now + 16
            expired = service._get_cached("TPE307", allow_expired=True)
            self.assertEqual(estimate_for_stop(expired, pathid=0, stopid="1002", now=now + 16).status, "no_realtime")

    def test_stop_observation_and_countdown_reference_have_independent_freshness_limits(self) -> None:
        now = self.at("2026-12-07T08:00:00")
        for age, reference_age, expected in (
            (90, 5, 55), (91, 5, None), (-16, 0, None), (5, 91, None), (5, -16, None),
        ):
            with self.subTest(age=age, reference_age=reference_age):
                snapshot = self.snapshot(now, 60, age=age)
                snapshot["paths"][0]["stops"][0]["eta_reference_at"] = now - reference_age
                result = estimate_for_stop(snapshot, pathid=0, stopid="1002", now=now)
                self.assertEqual(result.status, "no_realtime" if expected is None else "eta")
                self.assertEqual(result.seconds, expected)

        # A different stop's recent timestamp cannot validate this one.
        snapshot = self.snapshot(now, 30)
        snapshot["updated_at"] = now
        del snapshot["paths"][0]["stops"][0]["updated_at"]
        self.assertEqual(estimate_for_stop(snapshot, pathid=0, stopid="1002", now=now).status, "no_realtime")

    def test_reminder_ticks_share_city_refresh_and_respect_failed_refresh_cooldown(self) -> None:
        settings = replace(self.settings, tdx_cities=("Taipei",), realtime_cache_ttl=15)
        _seed_route(settings.db_path, "TPE308")
        routes = ["TPE307", "TPE308"]
        for routeid in routes:
            self.assertEqual(self.create(routeid=routeid, threshold_minutes=1).status_code, 201)
        self.assertEqual(self.client.put(
            "/api/v1/account/devices/current/push", headers=self.device(self.bob),
            json={"token": "fcm-bob", "platform": "android", "capabilities": {"notifications": True}},
        ).status_code, 200)
        self.assertEqual(self.client.post(
            "/api/v1/account/reminders", headers=self.device(self.bob),
            json={
                "routeid": "TPE307", "pathid": 0, "stopid": "1002", "threshold_minutes": 1,
                "schedule": {"weekdays": [1], "start": "07:30", "end": "08:30"}, "channels": ["app"],
            },
        ).status_code, 201)

        start = self.at("2026-12-07T08:00:00")

        def response(offset, eta):
            return TDXJSONResponse(payload=[
                {"SubRouteUID": routeid, "Direction": 0, "StopID": "1002", "EstimateTime": eta,
                 "UpdateTime": datetime.fromtimestamp(start + offset, TAIPEI).isoformat()}
                for routeid in routes
            ], status_code=200, last_modified=None)

        client = Mock()
        fetch = client.fetch_estimated_time_of_arrival_batch
        fetch.side_effect = [response(0, 75), TimeoutError("offline"), response(60, 55)]
        vehicles = client.fetch_realtime_by_frequency_batch
        vehicles.return_value = TDXJSONResponse(payload=[], status_code=200, last_modified=None)
        service = RealtimeService(settings, client)
        engine = IntegrationEngine(settings, batch_snapshot_provider=service.get_batch_snapshots)

        def tick(offset):
            with (
                patch("app.integrations.reminders.now_seconds", return_value=start + offset),
                patch("app.sync_realtime.time", wraps=time) as clock,
            ):
                clock.time.return_value = start + offset
                engine.tick()

        tick(0)
        tick(5)  # A valid cache hit must not refresh.
        self.assertEqual((fetch.call_count, vehicles.call_count), (1, 1))
        tick(30)  # The failed refresh retained both old ETAs, now below the threshold.
        tick(35)  # Still in the failed refresh's cache TTL.
        self.assertEqual((fetch.call_count, vehicles.call_count), (2, 1))
        self.assertEqual(self.sent_messages, [])
        self.assertEqual(lease_events(settings, client_id="discord-bot"), [])
        tick(60)  # New observations for both routes, in one request.
        tick(90)  # No unfired occurrences left to fetch.
        self.assertEqual((fetch.call_count, vehicles.call_count), (3, 2))
        for call in fetch.call_args_list:
            self.assertEqual(call.args, ("Taipei", routes))
        self.assertCountEqual([m["token"] for m in self.sent_messages], ["fcm-alice", "fcm-alice", "fcm-bob"])
        events = lease_events(settings, client_id="discord-bot")
        self.assertCountEqual([e["payload"]["routeid"] for e in events], routes)
        self.assertEqual([e["payload"]["eta_seconds"] for e in events], [55, 55])

    def test_once_reminder_fires_then_disables_or_expires(self) -> None:
        fired_id = self.create(schedule={"once_minutes": 30}).json()["reminder_id"]
        now = int(datetime.now(TAIPEI).timestamp())
        result = evaluate_reminders(self.settings, lambda routeid: self.snapshot(now, 100), now=now)
        self.assertEqual(result.fired, 1)
        reminder = self.client.get("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD)).json()["reminders"][0]
        self.assertEqual((reminder["reminder_id"], reminder["enabled"]), (fired_id, False))

        expiring_id = self.create(schedule={"once_minutes": 5}).json()["reminder_id"]
        later = now + 400
        result = evaluate_reminders(self.settings, lambda routeid: self.snapshot(later, 900), now=later)
        self.assertEqual(result.expired, 1)
        kinds = {(event["kind"], event["payload"]["reminder_id"]) for event in lease_events(self.settings, client_id="discord-bot")}
        self.assertIn(("arrival_reminder_expired", expiring_id), kinds)

    def test_not_operating_message_and_provider_errors(self) -> None:
        self.create(schedule={"once_minutes": 30})
        now = int(datetime.now(TAIPEI).timestamp())
        evaluate_reminders(self.settings, lambda routeid: self.snapshot(now, None, message="末班駛離"), now=now)
        reminder = self.client.get("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD)).json()["reminders"][0]
        self.assertEqual(reminder["last_status"], "not_operating")

        def broken(routeid):
            raise RuntimeError("TDX down")

        evaluate_reminders(self.settings, broken, now=now)
        reminder = self.client.get("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD)).json()["reminders"][0]
        self.assertEqual(reminder["last_status"], "no_realtime")

    def test_push_exception_is_recorded_without_skipping_the_next_account(self) -> None:
        now = self.at("2026-12-07T08:00:00")
        self.create(channels=["app"])
        self.assertEqual(self.client.put(
            "/api/v1/account/devices/current/push", headers=self.device(self.bob),
            json={"token": "fcm-bob", "platform": "android"},
        ).status_code, 200)
        self.assertEqual(self.client.post(
            "/api/v1/account/reminders", headers=self.device(self.bob),
            json={
                "routeid": "TPE307", "pathid": 0, "stopid": "1002", "threshold_minutes": 5,
                "schedule": {"weekdays": [1], "start": "07:30", "end": "08:30"}, "channels": ["app"],
            },
        ).status_code, 201)
        attempted = []

        def fail_first(*args, **kwargs):
            attempted.append(kwargs["account_id"])
            if len(attempted) == 1:
                raise RuntimeError("private transport details")
            return push_module.send_to_devices(*args, **kwargs)

        with patch("app.integrations.reminders.send_to_devices", side_effect=fail_first):
            result = evaluate_reminders(self.settings, lambda _: self.snapshot(now, 120), now=now)
            self.assertEqual(result.fired, 2)
            self.assertEqual(evaluate_reminders(self.settings, lambda _: self.snapshot(now, 90), now=now).fired, 0)
        self.assertCountEqual(attempted, [self.alice.account_id, self.bob.account_id])
        self.assertEqual(len(self.sent_messages), 1)
        with get_connection(self.settings.app_db_path) as connection:
            errors = dict(connection.execute("SELECT account_id, last_delivery_error FROM arrival_reminders"))
        self.assertEqual(errors, {attempted[0]: "app: failed", attempted[1]: None})

    def test_sender_exception_does_not_skip_another_device_on_the_same_account(self) -> None:
        tablet = self._login("discord", ALICE_DISCORD, "alice-tablet")
        self.client.put("/api/v1/account/devices/current/push", headers=self.device(tablet),
                        json={"token": "fcm-tablet", "platform": "android", "capabilities": {"notifications": True}})
        push_module.fcm.send_one = Mock(side_effect=[RuntimeError("transport failed"), (None, None)])
        self.create(channels=["app"])
        now = self.at("2026-12-07T08:00:00")
        result = evaluate_reminders(self.settings, lambda _: self.snapshot(now, 120), now=now)
        self.assertEqual(result.fired, 1)
        self.assertEqual(push_module.fcm.send_one.call_count, 2)
        [reminder] = self.client.get("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD)).json()["reminders"]
        self.assertIsNone(reminder["last_delivery_error"])

    def test_permanent_discord_failure_is_visible_on_the_reminder(self) -> None:
        self.create(schedule={"once_minutes": 30}, channels=["discord"])
        now = int(datetime.now(TAIPEI).timestamp())
        evaluate_reminders(self.settings, lambda routeid: self.snapshot(now, 60), now=now)
        event = lease_events(self.settings, client_id="discord-bot")[0]
        ack_events(
            self.settings,
            client_id="discord-bot",
            delivered=[],
            failed=[{"id": event["id"], "error": "50278 no mutual guilds", "permanent": True}],
        )
        reminder = self.client.get("/api/v1/account/reminders", headers=self.bot(ALICE_DISCORD)).json()["reminders"][0]
        self.assertIn("50278", reminder["last_delivery_error"])

    def test_estimate_prefers_soonest_vehicle_and_counts_down(self) -> None:
        # Shape of RealtimeService snapshots: ETAs are already adjusted to
        # eta_reference_at (snapshot build time); updated_at is the upstream
        # source time and only decides freshness.
        snapshot = {
            "eta_reference_at": 1030,
            "paths": [
                {
                    "pathid": 0,
                    "stops": [
                        {
                            "stopid": "1002",
                            "eta": 600,
                            "updated_at": 1000,
                            "eta_reference_at": 1030,
                            "etas": [{"eta": 300}, {"eta": None}],
                        }
                    ],
                }
            ],
        }
        estimate = estimate_for_stop(snapshot, pathid=0, stopid="1002", now=1060)
        # Counts down only from the reference (30 s), not from the source time.
        self.assertEqual((estimate.status, estimate.seconds), ("eta", 270))
        self.assertEqual(estimate_for_stop(snapshot, pathid=1, stopid="1002", now=1060).status, "no_realtime")
        # Observations older than the freshness window are ignored.
        self.assertEqual(estimate_for_stop(snapshot, pathid=0, stopid="1002", now=1000 + 181).status, "no_realtime")


class EventOutboxTests(IntegrationApiTestBase):
    def queue_trip_status(self) -> None:
        self.link_alice()
        self.register_alice_push()
        self.client.post(
            "/api/v1/account/trip-requests",
            headers=self.bot(ALICE_DISCORD),
            json={
                "device_id": str(self.alice.device_id),
                "routeid": "TPE307",
                "pathid": 0,
                "board_stopid": "1001",
                "dest_stopid": "1002",
            },
        )
        self.client.get("/api/v1/account/trip-requests/pending", headers=self.device(self.alice))

    def test_lease_ack_retry_and_service_isolation(self) -> None:
        self.queue_trip_status()
        self.assertEqual(self.client.get("/api/v1/integrations/discord/events").status_code, 401)
        first = self.client.get("/api/v1/integrations/discord/events", headers=self.bot()).json()["events"]
        self.assertEqual(len(first), 1)
        # Leased: a second poll does not hand it out again.
        self.assertEqual(self.client.get("/api/v1/integrations/discord/events", headers=self.bot()).json()["events"], [])
        ack = self.client.post(
            "/api/v1/integrations/discord/events/ack",
            headers=self.bot(),
            json={"failed": [{"id": first[0]["id"], "error": "timeout"}]},
        ).json()
        self.assertEqual(ack["retrying"], 1)
        with get_connection(self.settings.app_db_path) as connection:
            connection.execute("UPDATE integration_events SET lease_until = 0")
            connection.commit()
        retried = self.client.get("/api/v1/integrations/discord/events", headers=self.bot()).json()["events"]
        self.assertEqual([event["id"] for event in retried], [first[0]["id"]])
        self.assertEqual(retried[0]["attempt"], 2)
        ack = self.client.post(
            "/api/v1/integrations/discord/events/ack", headers=self.bot(), json={"delivered": [first[0]["id"]]}
        ).json()
        self.assertEqual(ack["delivered"], 1)
        with get_connection(self.settings.app_db_path) as connection:
            connection.execute("UPDATE integration_events SET lease_until = 0")
            connection.commit()
        self.assertEqual(self.client.get("/api/v1/integrations/discord/events", headers=self.bot()).json()["events"], [])

    def test_delayed_failed_ack_cannot_shorten_or_cancel_a_newer_lease(self) -> None:
        self.queue_trip_status()
        path = "/api/v1/integrations/discord/events"
        now = int(time.time())

        def fail(**fields):
            response = self.client.post(
                f"{path}/ack", headers=self.bot(),
                json={"failed": [{"id": first["id"], "error": "timeout", **fields}]},
            )
            self.assertEqual(response.status_code, 200, response.text)
            return response.json()

        ignored = {"ok": True, "delivered": 0, "failed": 0, "retrying": 0}
        with patch("app.integrations.events.now_seconds", return_value=now) as clock:
            [first] = self.client.get(path, headers=self.bot()).json()["events"]
            clock.return_value = now + LEASE_SECONDS + 1
            self.assertEqual(fail(attempt=first["attempt"]), ignored)  # expired, not yet re-leased
            [second] = self.client.get(path, headers=self.bot()).json()["events"]
            self.assertEqual(second["attempt"], 2)
            self.assertEqual(fail(), ignored)  # old poller without an attempt
            self.assertEqual(fail(attempt=first["attempt"]), ignored)
            self.assertEqual(fail(attempt=first["attempt"], permanent=True), ignored)
            with get_connection(self.settings.app_db_path) as connection:
                row = connection.execute("SELECT * FROM integration_events WHERE id = ?", (first["id"],)).fetchone()
            self.assertEqual(row["lease_until"], clock.return_value + LEASE_SECONDS)
            self.assertIsNone(row["last_error"])
            self.assertIsNone(row["failed_at"])
            self.assertEqual(fail(attempt=second["attempt"])["retrying"], 1)
            self.assertEqual(fail(attempt=second["attempt"], permanent=True), ignored)  # duplicate
            clock.return_value += 31
            [third] = self.client.get(path, headers=self.bot()).json()["events"]
            self.assertEqual(fail(attempt=third["attempt"], permanent=True)["failed"], 1)
            late = self.client.post(f"{path}/ack", headers=self.bot(), json={"delivered": [first["id"]]})
            self.assertEqual(late.json(), ignored)

    def test_lost_acks_do_not_bypass_the_attempt_limit(self) -> None:
        self.queue_trip_status()
        with patch("app.integrations.events.now_seconds", return_value=int(time.time())) as clock:
            for attempt in range(1, MAX_ATTEMPTS + 1):
                [event] = lease_events(self.settings, client_id="discord-bot")
                self.assertEqual(event["attempt"], attempt)
                clock.return_value += LEASE_SECONDS + 1
            self.assertEqual(lease_events(self.settings, client_id="discord-bot"), [])
        with get_connection(self.settings.app_db_path) as connection:
            row = connection.execute("SELECT * FROM integration_events WHERE id = ?", (event["id"],)).fetchone()
        self.assertIsNotNone(row["failed_at"])
        self.assertIsNone(row["lease_until"])


class RevocationTests(IntegrationApiTestBase):
    """Unlinking stops everything the bot would send to that Discord account:
    DMs already queued, future reminder DMs and trip status relays, also across
    a later re-link or an account merge, while app push keeps working."""

    MONDAY_0800 = ReminderTests.at("2026-12-07T08:00:00")
    DAY = 86400

    def setUp(self) -> None:
        super().setUp()
        self.link_alice()
        self.register_alice_push()

    def link_id(self, login=None) -> str:
        links = self.client.get(
            "/api/v1/account/integrations/links", headers=self.device(login or self.alice)
        ).json()["links"]
        self.assertEqual(len(links), 1, links)
        return links[0]["link_id"]

    def unlink(self, via: str) -> None:
        if via == "bot":
            response = self.client.post(
                "/api/v1/integrations/discord/unlink", headers=self.bot(), json={"discord_user_id": ALICE_DISCORD}
            )
            self.assertTrue(response.json()["revoked"], response.text)
        else:
            response = self.client.delete(
                f"/api/v1/account/integrations/links/{self.link_id()}", headers=self.device(self.alice)
            )
            self.assertEqual(response.status_code, 200, response.text)

    def create_reminder(self, channels: list[str], headers=None) -> str:
        response = self.client.post(
            "/api/v1/account/reminders",
            headers=headers or self.bot(ALICE_DISCORD),
            json={
                "routeid": "TPE307",
                "pathid": 0,
                "stopid": "1002",
                "threshold_minutes": 5,
                "schedule": {"weekdays": [1, 2, 3, 4, 5], "start": "07:30", "end": "08:30"},
                "channels": channels,
            },
        )
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()["reminder_id"]

    def create_trip(self) -> str:
        response = self.client.post(
            "/api/v1/account/trip-requests",
            headers=self.bot(ALICE_DISCORD),
            json={
                "device_id": str(self.alice.device_id),
                "routeid": "TPE307",
                "pathid": 0,
                "board_stopid": "1001",
                "dest_stopid": "1003",
            },
        )
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()["request_id"]

    def report(self, request_id: str, status: str) -> dict:
        response = self.client.post(
            f"/api/v1/account/trip-requests/{request_id}/status",
            headers=self.device(self.alice),
            json={"status": status},
        )
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def fire(self, now: int | None = None) -> int:
        now = self.MONDAY_0800 if now is None else now
        return evaluate_reminders(self.settings, lambda routeid: ReminderTests.snapshot(now, 60), now=now).fired

    def lease(self) -> list[dict]:
        return lease_events(self.settings, client_id="discord-bot")

    def reminder(self, reminder_id: str) -> dict:
        listed = self.client.get("/api/v1/account/reminders", headers=self.device(self.alice)).json()["reminders"]
        return next(item for item in listed if item["reminder_id"] == reminder_id)

    def app_pushes(self) -> list[dict]:
        return [message for message in self.sent_messages if message["data"]["type"] == "arrival_reminder"]

    def event_rows(self) -> list:
        with get_connection(self.settings.app_db_path) as connection:
            return connection.execute("SELECT * FROM integration_events ORDER BY id").fetchall()

    def test_unlink_before_firing_sends_nothing_to_discord_but_app_push_continues(self) -> None:
        reminder_id = self.create_reminder(["discord", "app"])
        self.unlink("bot")
        reminder = self.reminder(reminder_id)
        self.assertEqual((reminder["channels"], reminder["enabled"]), (["app"], True))

        self.assertEqual(self.fire(), 1)
        self.assertEqual(self.lease(), [])
        self.assertEqual(self.event_rows(), [], "nothing may even be queued for the unlinked account")
        self.assertEqual(len(self.app_pushes()), 1)

    def test_unlink_after_firing_drops_the_queued_dm_before_the_bot_leases_it(self) -> None:
        reminder_id = self.create_reminder(["discord"])
        self.assertEqual(self.fire(), 1)
        self.unlink("web")

        self.assertEqual(self.lease(), [])
        [event] = self.event_rows()
        self.assertIsNotNone(event["failed_at"])
        self.assertEqual(event["last_error"], "link_revoked")
        reminder = self.reminder(reminder_id)
        self.assertEqual(
            (reminder["enabled"], reminder["channels"], reminder["last_delivery_error"]),
            (False, ["discord"], "discord: link_revoked"),
        )
        # A Discord-only reminder stays off: nothing on the next day either.
        self.assertEqual(self.fire(self.MONDAY_0800 + self.DAY), 0)
        self.assertEqual(self.lease(), [])

    def test_relinking_does_not_resurrect_old_events_or_channels(self) -> None:
        reminder_id = self.create_reminder(["discord", "app"])
        request_id = self.create_trip()
        # Queued for Discord, not leased yet: the trip's "delivered" status and the reminder DM.
        self.client.get("/api/v1/account/trip-requests/pending", headers=self.device(self.alice))
        self.assertEqual(self.fire(), 1)
        self.assertEqual(len(self.event_rows()), 2)
        old_link_id = self.link_id()

        self.unlink("bot")
        self.link_alice()
        self.assertNotEqual(self.link_id(), old_link_id)
        self.assertEqual(self.lease(), [])
        self.assertEqual(self.reminder(reminder_id)["channels"], ["app"])

        # Re-linking doesn't authorize a stale notification.
        self.assertEqual(self.client.post(f"/api/v1/account/trip-requests/{request_id}/status",
                         headers=self.device(self.alice), json={"status": "opened"}).status_code, 409)
        self.assertEqual(self.lease(), [])

        # The old reminder now reaches the app only.
        pushes = len(self.app_pushes())
        self.assertEqual(self.fire(self.MONDAY_0800 + self.DAY), 1)
        self.assertEqual(self.lease(), [])
        self.assertEqual(len(self.app_pushes()), pushes + 1)

        # What is set up under the new link is delivered normally.
        new_id = self.create_reminder(["discord"])
        self.assertEqual(self.fire(self.MONDAY_0800 + 2 * self.DAY), 2)
        self.assertEqual(
            [(event["kind"], event["payload"]["reminder_id"], event["discord_user_id"]) for event in self.lease()],
            [("arrival_reminder", new_id, ALICE_DISCORD)],
        )

    def test_unlink_during_evaluation_is_honoured(self) -> None:
        discord_only = self.create_reminder(["discord"])
        both = self.create_reminder(["discord", "app"])

        def provider(routeid):
            # The user unlinks while the engine is fetching realtime data.
            self.unlink("bot")
            return ReminderTests.snapshot(self.MONDAY_0800, 60)

        result = evaluate_reminders(self.settings, provider, now=self.MONDAY_0800)
        self.assertEqual(result.fired, 1, "the reminder switched off by the unlink must not fire")
        self.assertEqual(self.lease(), [])
        self.assertEqual(len(self.app_pushes()), 1)
        self.assertEqual(
            (self.reminder(discord_only)["enabled"], self.reminder(discord_only)["last_status"]), (False, None)
        )
        self.assertEqual(
            (self.reminder(both)["enabled"], self.reminder(both)["channels"]), (True, ["app"])
        )

    def test_trip_status_is_not_relayed_after_unlink(self) -> None:
        request_id = self.create_trip()
        self.unlink("web")
        pending = self.client.get("/api/v1/account/trip-requests/pending", headers=self.device(self.alice)).json()
        self.assertEqual(pending["requests"], [])
        self.assertEqual(self.client.post(f"/api/v1/account/trip-requests/{request_id}/status",
                         headers=self.device(self.alice), json={"status": "started"}).status_code, 409)
        self.assertEqual(self.lease(), [])
        self.assertEqual(self.event_rows(), [])

    def test_an_event_leased_when_the_link_is_revoked_is_not_retried(self) -> None:
        reminder_id = self.create_reminder(["discord"])
        self.assertEqual(self.fire(), 1)
        [event] = self.lease()
        self.unlink("bot")
        # The bot's delivery fails after the revocation: it is not scheduled again.
        counts = ack_events(
            self.settings,
            client_id="discord-bot",
            delivered=[],
            failed=[{"id": event["id"], "error": "timeout", "permanent": False}],
        )
        self.assertEqual(counts, {"delivered": 0, "failed": 0, "retrying": 0})
        with get_connection(self.settings.app_db_path) as connection:
            connection.execute("UPDATE integration_events SET lease_until = 0")
            connection.commit()
        self.assertEqual(self.lease(), [])
        self.assertEqual(self.reminder(reminder_id)["last_delivery_error"], "discord: link_revoked")

    def assert_lease_drops_queued_dm_after(self, statement: str) -> None:
        # Even if a path changes the link without the revocation cleanup, the
        # lease does not hand out an event whose link is no longer in force.
        self.create_reminder(["discord"])
        self.assertEqual(self.fire(), 1)
        with get_connection(self.settings.app_db_path) as connection:
            connection.execute(statement)
            connection.commit()
        self.assertEqual(self.lease(), [])
        [event] = self.event_rows()
        self.assertEqual(event["last_error"], "link_inactive")

    def test_lease_rechecks_a_link_revoked_without_cleanup(self) -> None:
        self.assert_lease_drops_queued_dm_after("UPDATE integration_links SET revoked_at = 1")

    def test_lease_rechecks_that_the_account_still_owns_the_identity(self) -> None:
        self.assert_lease_drops_queued_dm_after("DELETE FROM account_oauth_identities WHERE provider = 'discord'")

    def test_account_deletion_erases_outbox_and_only_its_own_link_requests(self) -> None:
        self.create_reminder(["discord", "app"])
        self.assertEqual(self.fire(), 1)
        self.assertEqual(len(self.lease()), 1)
        self.report(self.create_trip(), "delivered")
        self.assertEqual(len(self.event_rows()), 2)  # one leased, one pending
        for subject in (ALICE_DISCORD, MALLORY_DISCORD):
            response = self.client.post(
                "/api/v1/integrations/discord/link-requests", headers=self.bot(),
                json={"discord_user_id": subject},
            )
            self.assertEqual(response.status_code, 200)

        principal = authenticate_token(self.settings, self.alice.token)
        self.assertIsNotNone(principal)
        delete_account(self.settings, principal)
        # No reliance on a running bot to lease or garbage-collect deleted data.
        self.assertEqual(len(self.event_rows()), 0)
        with get_connection(self.settings.app_db_path) as connection:
            subjects = connection.execute("SELECT external_user_id FROM integration_link_requests")
            self.assertEqual([row[0] for row in subjects], [MALLORY_DISCORD])
            for table in ("integration_links", "arrival_reminders", "trip_requests", "account_device_push"):
                count = connection.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE account_id = ?", (self.alice.account_id,),
                ).fetchone()[0]
                self.assertEqual(count, 0, table)

    def test_account_merge_drops_queued_events_and_relinking_does_not_resurrect_them(self) -> None:
        self.create_reminder(["discord"])
        self.assertEqual(self.fire(), 1)
        # Carol's account takes over Alice's Discord identity; Alice's account is merged away.
        carol = self._login("google", "carol-google", "carol-phone")
        pending = link_oauth_identity(
            self.settings,
            target_account_id=carol.account_id,
            identity=OAuthIdentity(
                provider="discord", provider_user_id=ALICE_DISCORD, email=None, display_name="alice", avatar_url=None
            ),
            redirect_uri=self.settings.auth_public_base_url + "/account",
        )
        self.assertEqual(pending.status, "merge_required")
        confirm_account_merge(self.settings, target_account_id=carol.account_id, merge_token=pending.merge_token)
        self.assertEqual(self.lease(), [])
        self.assertEqual(
            self.client.get("/api/v1/account/integrations/status", headers=self.bot(ALICE_DISCORD)).json()["code"],
            "not_linked",
        )

        # The surviving account links the bot itself: a new link; the old DM stays dropped.
        self.link_alice(carol)
        self.link_id(carol)
        self.assertEqual(
            self.client.get("/api/v1/account/integrations/status", headers=self.bot(ALICE_DISCORD)).status_code, 200
        )
        self.assertEqual(self.lease(), [])
        [event] = self.event_rows()
        self.assertIsNotNone(event["failed_at"])

    def test_approving_again_while_linked_keeps_the_link_and_its_reminders(self) -> None:
        reminder_id = self.create_reminder(["discord"])
        link_id = self.link_id()
        self.link_alice()
        self.assertEqual(self.link_id(), link_id)
        self.assertEqual(self.reminder(reminder_id)["channels"], ["discord"])
        self.assertEqual(self.fire(), 1)
        self.assertEqual(len(self.lease()), 1)

    def test_turning_a_discord_only_reminder_back_on_needs_a_link_in_force(self) -> None:
        reminder_id = self.create_reminder(["discord"])
        self.unlink("bot")
        response = self.client.patch(
            f"/api/v1/account/reminders/{reminder_id}", headers=self.device(self.alice), json={"enabled": True}
        )
        self.assertEqual((response.status_code, response.json()["code"]), (422, "discord_not_linked"))
        self.assertFalse(self.reminder(reminder_id)["enabled"])

        self.link_alice()
        response = self.client.patch(
            f"/api/v1/account/reminders/{reminder_id}", headers=self.bot(ALICE_DISCORD), json={"enabled": True}
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual((response.json()["enabled"], response.json()["last_delivery_error"]), (True, None))
        self.assertEqual(self.fire(), 1)
        [event] = self.lease()
        self.assertEqual((event["discord_user_id"], event["payload"]["reminder_id"]), (ALICE_DISCORD, reminder_id))

    def test_reminder_created_from_the_app_follows_the_accounts_link(self) -> None:
        reminder_id = self.create_reminder(["discord", "app"], headers=self.device(self.alice))
        self.unlink("web")
        self.assertEqual(self.reminder(reminder_id)["channels"], ["app"])
        self.assertEqual(self.fire(), 1)
        self.assertEqual(self.lease(), [])
        self.assertEqual(len(self.app_pushes()), 1)


class IntegrationSchemaMigrationTests(unittest.TestCase):
    # The three tables as an earlier build of the integration branch created them.
    EARLIER_TABLES = """
    CREATE TABLE trip_requests (
        id TEXT PRIMARY KEY, account_id INTEGER NOT NULL, target_device_id INTEGER NOT NULL,
        routeid TEXT NOT NULL, pathid INTEGER NOT NULL, board_stopid TEXT NOT NULL,
        dest_stopid TEXT NOT NULL, details_json TEXT NOT NULL, status TEXT NOT NULL,
        status_reason TEXT, source_client TEXT, source_external_id TEXT, push_status TEXT,
        created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, expires_at INTEGER NOT NULL
    );
    CREATE TABLE arrival_reminders (
        id TEXT PRIMARY KEY, account_id INTEGER NOT NULL, routeid TEXT NOT NULL,
        pathid INTEGER NOT NULL, stopid TEXT NOT NULL, details_json TEXT NOT NULL,
        threshold_minutes INTEGER NOT NULL, weekdays TEXT, window_start_minute INTEGER,
        window_end_minute INTEGER, once_until INTEGER, channels TEXT NOT NULL,
        discord_user_id TEXT, enabled INTEGER NOT NULL DEFAULT 1, source_client TEXT,
        created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, last_fired_at INTEGER,
        last_occurrence TEXT, last_status TEXT, last_status_at INTEGER, last_delivery_error TEXT
    );
    CREATE TABLE integration_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL,
        external_user_id TEXT NOT NULL, account_id INTEGER, kind TEXT NOT NULL,
        payload_json TEXT NOT NULL, dedupe_key TEXT UNIQUE, created_at INTEGER NOT NULL,
        expires_at INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, lease_until INTEGER,
        delivered_at INTEGER, failed_at INTEGER, last_error TEXT
    );
    INSERT INTO integration_events
        (client_id, external_user_id, account_id, kind, payload_json, created_at, expires_at)
    VALUES ('discord-bot', '111111111111111111', 1, 'arrival_reminder', '{}', 1, 4102444800);
    """

    def test_upgrade_holds_the_writer_lock_before_checking_for_link_columns(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "app.db"
            with get_connection(path) as contender:
                contender.executescript(self.EARLIER_TABLES)
                contender.execute("PRAGMA busy_timeout = 0")
                migrate = db._migrate_integration_link_binding

                def check_lock(connection):
                    # A second worker cannot change the schema between the
                    # first worker's table_info and ALTER TABLE.
                    with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                        contender.execute("BEGIN IMMEDIATE")
                    migrate(connection)

                with patch.object(db, "_migrate_integration_link_binding", side_effect=check_lock) as upgrade:
                    init_app_db(path)
                upgrade.assert_called_once()
                contender.execute("BEGIN IMMEDIATE")  # released on successful migration
                contender.rollback()

    def test_link_columns_are_added_idempotently_and_unbound_rows_never_go_out(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "app.db"
            with get_connection(path) as connection:
                connection.executescript(self.EARLIER_TABLES)
                connection.commit()
            init_app_db(path)
            init_app_db(path)
            with get_connection(path) as connection:
                for table, column in (
                    ("integration_events", "link_id"),
                    ("account_foreground_trip_devices", "token_id"),
                    ("arrival_reminders", "discord_link_id"),
                    ("trip_requests", "source_link_id"),
                ):
                    columns = {row["name"] for row in connection.execute(f"PRAGMA table_info({table})")}
                    self.assertIn(column, columns, table)
                indexes = {row["name"] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'index'")}
                self.assertTrue({"idx_integration_events_link", "idx_arrival_reminders_discord_link"} <= indexes)
            # An event queued by the earlier build has no link: it is dropped, not delivered.
            self.assertEqual(lease_events(SimpleNamespace(app_db_path=path), client_id="discord-bot"), [])


class AppLinkTests(unittest.TestCase):
    # Output of the app's own algorithms run with the Dart VM (copies of
    # BusRepository._routeKeyForRouteId / _parseStopId from
    # lib/core/bus_repository.dart, `dart run`, 2026-12-10). The Discord bot
    # repository asserts the same vectors.
    ROUTE_KEY_VECTORS = (
        ("TPE307", 355841368),
        ("NWT10417", 953950041),
        ("INT9001", 2030543924),
        ("TXG300", 902455435),
        ("KHH紅1", 224707172),
        ("TPE😀", 854885921),
    )
    STOP_ID_VECTORS = (
        ("1001", 1001), (" 42 ", 42), ("+7", 7), ("-3", -3), ("0x1F", 31),
        ("TPE12345", 1860763547), ("站牌A", 31636061),
        ("99999999999999999999", 558558417), ("1_000", 534825905), ("", 17),
    )

    def test_app_identifiers_match_the_dart_implementation(self) -> None:
        for routeid, expected in self.ROUTE_KEY_VECTORS:
            self.assertEqual(app_route_key(routeid), expected, routeid)
        for raw, expected in self.STOP_ID_VECTORS:
            self.assertEqual(app_stop_id(raw), expected, repr(raw))
        path = app_route_path("INT1234", pathid=1, stopid="9", dest_stopid="12")
        self.assertTrue(path.startswith(f"/route/inter/{app_route_key('INT1234')}?"))
        self.assertIn("destinationPathId=1", path)
