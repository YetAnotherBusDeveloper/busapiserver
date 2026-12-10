"""Integration features for the Discord bot and other clients.

Covers service authentication, account linking (including the identity check
that stops a forwarded /link code from granting access), the event outbox,
account-bound push registration, remote trip requests and arrival reminders.
Uses temporary databases, a fake FCM sender and synthetic realtime snapshots;
no network access.
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.integrations import router as integrations_router
from app.auth_service import OAuthIdentity, _upsert_login
from app.config import Settings
from app.db import get_connection, init_app_db, init_db
from app.integrations import push as push_module
from app.integrations.common import install_error_handler
from app.integrations.events import ack_events, lease_events
from app.integrations.reminders import TAIPEI, estimate_for_stop, evaluate_reminders
from app.integrations.service_auth import hash_service_token
from app.integrations.transit import app_route_key, app_route_path, app_stop_id
from app.integrations.trips import expire_trip_requests
from app.rate_limit import request_rate_limit_key, reset_rate_limit_state
from test_account_sync_api import _settings

SERVICE_TOKEN = "test-service-token-0123456789"
ALICE_DISCORD = "111111111111111111"
MALLORY_DISCORD = "222222222222222222"


def _seed_route(db_path: Path) -> None:
    with get_connection(db_path) as connection:
        connection.execute("INSERT INTO routes (routeid, name) VALUES ('TPE307', '307')")
        connection.execute(
            "INSERT INTO paths (routeid, pathid, name) VALUES ('TPE307', 0, '往撫遠街')"
        )
        for seq, stopid, name in ((1, "1001", "板橋前站"), (2, "1002", "新月橋"), (3, "1003", "西門"), (4, "1004", "撫遠街")):
            connection.execute(
                "INSERT INTO stops (routeid, pathid, seq, stopid, name, lat, lon) VALUES (?, 0, ?, ?, ?, 25.0, 121.5)",
                ("TPE307", seq, stopid, name),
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
        self._original_sender = push_module.SENDER
        self._original_token = push_module.ACCESS_TOKEN_PROVIDER
        push_module.ACCESS_TOKEN_PROVIDER = lambda settings: ("fcm-access", None)

        def fake_sender(settings, access_token, message):
            self.sent_messages.append(message)
            return True, "", ""

        push_module.SENDER = fake_sender

        self.alice = self._login("discord", ALICE_DISCORD, "alice-phone")
        self.bob = self._login("google", "bob-google", "bob-phone")

    def tearDown(self) -> None:
        push_module.SENDER = self._original_sender
        push_module.ACCESS_TOKEN_PROVIDER = self._original_token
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

    def link_alice(self) -> None:
        code = self.client.post(
            "/api/v1/integrations/discord/link-requests",
            headers=self.bot(),
            json={"discord_user_id": ALICE_DISCORD, "discord_name": "alice#0"},
        ).json()["code"]
        response = self.client.post(
            "/api/v1/account/integrations/link-requests/approve",
            headers=self.device(self.alice),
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
        self.assertEqual(created["push_status"], "sent")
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
        created = self.create().json()
        self.assertEqual(created["push_status"], "skipped:no_push_device")
        self.assertEqual(self.sent_messages, [])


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
    def test_lease_ack_retry_and_service_isolation(self) -> None:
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
