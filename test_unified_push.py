"""End-to-end BusAPI push contract with real SQLite and synthetic FCM/APNs."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

from fastapi.testclient import TestClient
from requests import ReadTimeout

import test_integrations_api as fixtures
from app import fcm
from app.announcement_push import AnnouncementDispatcher, send_announcement_push
from app.api.push import router as push_router
from app.auth_service import authenticate_token, revoke_token
from app.db import get_connection, init_app_db, migrate_app_tables_from_main
from app.integrations.events import lease_events
from app.integrations.push import device_push_entries
from app.integrations.reminders import evaluate_reminders
from app.main import create_app
from app.push_payloads import build_message
from app.push_registry import register_announcement_push_token
from test_integrations_api import ALICE_DISCORD, IntegrationApiTestBase
from test_push_api import _settings


def response(status, code=None, *, retry=None):
    value = Mock(status_code=status, headers={} if retry is None else {"Retry-After": retry})
    value.json.return_value = {
        "error": {
            "status": "NOT_FOUND" if status == 404 else "UNKNOWN",
            "message": "sensitive provider text",
            "details": [
                {
                    "@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError",
                    "errorCode": code,
                }
            ],
        },
    }
    return value


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.settings = _settings(Path(self.tmp.name) / "bus.db")
        init_app_db(self.settings.app_db_path)

    def test_oauth_cache_single_flight_and_401_refresh(self):
        expiry = time.time() + 3600
        with patch("app.fcm._refresh", side_effect=[("first", expiry), ("second", expiry)]) as refresh:
            with ThreadPoolExecutor(max_workers=8) as pool:
                self.assertEqual(set(pool.map(fcm.access_token, [self.settings] * 20)), {"first"})
            with patch(
                "app.fcm.requests.Session.post", side_effect=[response(401, "UNAUTHENTICATED"), response(200)]
            ):
                result = self.deliver()
            self.assertEqual(result["sent"], 1)
            self.assertEqual(fcm.access_token(self.settings, rejected="first"), "second")
            self.assertEqual(refresh.call_count, 2)

    def deliver(self):
        return fcm.deliver(
            self.settings,
            [{"platform": "ios", "token": "private-installation"}],
            lambda row, ttl: {"token": row["token"]},
            expires_at=int(time.time()) + 120,
        )

    def test_retries_respect_budget_and_never_invalidate_on_ambiguous_errors(self):
        for status, code, wait in [
            (429, "QUOTA_EXCEEDED", 60),
            (503, "UNAVAILABLE", 12),
            (500, "INTERNAL", 12),
            (503, "UNREGISTERED", 12),
            (404, None, None),
            (400, "INVALID_ARGUMENT", None),
            (401, "THIRD_PARTY_AUTH_ERROR", None),
            (403, "SENDER_ID_MISMATCH", None),
        ]:
            with (
                self.subTest(status=status, code=code),
                patch("app.fcm.access_token", return_value="mock"),
                patch(
                    "app.fcm.requests.Session.post", return_value=response(status, code, retry="12")
                ) as post,
                patch("app.fcm.time.sleep") as sleep,
            ):
                result = self.deliver()
                self.assertEqual((result["failed"], result["invalidated"]), (1, 0))
                self.assertNotIn("sensitive", json.dumps(result))
                self.assertNotIn("private-installation", json.dumps(result))
                self.assertEqual(post.call_count, 2 if wait else 1)
                if wait:
                    self.assertGreaterEqual(sleep.call_args.args[0], wait)
                else:
                    sleep.assert_not_called()
                self.assertFalse(post.call_args.kwargs["allow_redirects"])
        for failure in [response(429, retry="180"), ReadTimeout("private-installation")]:
            with (
                patch("app.fcm.access_token", return_value="mock"),
                patch("app.fcm.requests.Session.post", side_effect=[failure]) as post,
                patch("app.fcm.time.sleep") as sleep,
            ):
                self.assertNotIn("private-installation", json.dumps(self.deliver()))
                sleep.assert_not_called()
                self.assertEqual(post.call_count, 1)

    def test_platform_payloads_bound_unicode_size_ttl_and_no_silent_push(self):
        for platform in ("ios", "android", "web"):
            with self.subTest(platform=platform), patch("app.push_payloads.time.time", return_value=1000):
                message = build_message(
                    self.settings,
                    token="mock",
                    platform=platform,
                    kind="trip_request",
                    title="路線" * 500,
                    body='🚌"\\' * 4000,
                    link_path="/route/tpe/1",
                    data={"request_id": "test"},
                    collapse_key="要求" * 150,
                    ttl_seconds=500,
                    expires_at=1030,
                )
                self.assertLessEqual(len(json.dumps(message, ensure_ascii=False).encode()), 4096)
                self.assertEqual(message["data"]["expires_at"], "1030")
                self.assertTrue(all(isinstance(v, str) for v in message["data"].values()))
                self.assertEqual(message["data"]["request_id"], "test")
                if platform == "ios":
                    headers = message["apns"]["headers"]
                    self.assertEqual(headers["apns-push-type"], "alert")
                    self.assertEqual(headers["apns-priority"], "10")
                    self.assertEqual(headers["apns-expiration"], "1030")
                    self.assertLessEqual(len(headers["apns-collapse-id"].encode()), 64)
                    aps = message["apns"]["payload"]["aps"]
                    self.assertEqual(aps["category"], "yabus_trip_request")
                    self.assertNotIn("content-available", aps)
                    self.assertEqual(aps["sound"], "default")
                    self.assertNotIn("notification", message)
                elif platform == "android":
                    self.assertEqual(message["android"]["ttl"], "30s")
                    self.assertEqual(message["android"]["notification"]["channel_id"], "yabus_remote")
                else:
                    self.assertEqual(message["webpush"]["headers"]["TTL"], "30")
                    self.assertTrue(message["webpush"]["fcm_options"]["link"].endswith("/route/tpe/1"))

    def test_schema_upgrade_survives_repeated_and_concurrent_startup(self):
        with get_connection(self.settings.app_db_path) as db, db:
            db.executescript("""
                DROP TABLE announcement_push_tokens;
                CREATE TABLE announcement_push_tokens(
                    token TEXT PRIMARY KEY, platform TEXT CHECK(platform IN ('web','android')),
                    user_agent TEXT, created_at INTEGER, last_seen_at INTEGER);
                INSERT INTO announcement_push_tokens VALUES ('old','android','agent',1,2);
                DROP TABLE announcement_apns_tokens;
                CREATE TABLE announcement_apns_tokens(
                    token TEXT, environment TEXT, last_seen_ms INTEGER, PRIMARY KEY(token,environment));
                INSERT INTO announcement_apns_tokens VALUES ('abba','production',300);
                INSERT INTO announcement_apns_tokens VALUES ('abba','sandbox',300);
            """)
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(init_app_db, [self.settings.app_db_path] * 3))
        register_announcement_push_token(
            self.settings.app_db_path,
            token="new",
            platform="ios",
            user_agent=None,
            installation_key="1" * 64,
            apns_digest=hashlib.sha256(b"abba").hexdigest(),
            environment="production",
        )
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(
                [r[0] for r in db.execute("SELECT environment FROM announcement_apns_tokens")], ["sandbox"]
            )
            self.assertEqual(db.execute("SELECT COUNT(*) FROM announcement_push_tokens").fetchone()[0], 2)
            self.assertEqual(
                db.execute("SELECT last_seen_at FROM announcement_push_tokens WHERE token='old'").fetchone()[
                    0
                ],
                2,
            )
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_public_validation_does_not_echo_credentials_or_override_legacy_when_gate_closed(self):
        app = create_app(self.settings)
        client = TestClient(app)
        self.addCleanup(client.close)
        for path, method in [
            ("/api/v1/push/fcm-token", client.post),
            ("/api/v1/account/devices/current/push", client.put),
        ]:
            invalid = method(
                path, json={"platform": "ios", "token": "sensitive", "installation_key": "sensitive-key"}
            )
            self.assertEqual(invalid.status_code, 422)
            self.assertNotIn("sensitive", invalid.text)
        closed = client.post(
            "/api/v1/push/fcm-token",
            json={
                "platform": "ios",
                "token": "new",
                "installation_key": "1" * 64,
                "apns_digest": "a" * 64,
                "environment": "production",
            },
        )
        self.assertEqual(closed.status_code, 503)

    def test_splitting_legacy_db_backfills_digest_before_first_registration(self):
        with get_connection(self.settings.db_path) as db, db:
            db.executescript("""
                CREATE TABLE announcement_apns_tokens(
                    token TEXT, environment TEXT, last_seen_ms INTEGER, PRIMARY KEY(token, environment));
                INSERT INTO announcement_apns_tokens VALUES ('abcd', 'sandbox', 300);
            """)
        self.assertTrue(migrate_app_tables_from_main(self.settings.db_path, self.settings.app_db_path))
        with get_connection(self.settings.app_db_path) as db:
            digest = db.execute("SELECT token_digest FROM announcement_apns_tokens").fetchone()[0]
            self.assertEqual(digest, hashlib.sha256(b"abcd").hexdigest())

    def test_failed_install_transaction_keeps_testflight_delivery(self):
        with get_connection(self.settings.app_db_path) as db, db:
            db.executescript("""
                CREATE TRIGGER fail_test BEFORE INSERT ON announcement_push_tokens
                BEGIN SELECT RAISE(ABORT,'simulated failed write'); END;
            """)
            db.execute(
                """INSERT INTO announcement_apns_tokens (token, environment, last_seen_ms, token_digest)
                   VALUES ('abcd', 'sandbox', 300, ?)""",
                (hashlib.sha256(b"abcd").hexdigest(),),
            )
        with self.assertRaises(sqlite3.IntegrityError):
            register_announcement_push_token(
                self.settings.app_db_path,
                token="synthetic",
                platform="ios",
                target_kind="fid",
                user_agent=None,
                installation_key="1" * 64,
                apns_digest=hashlib.sha256(b"abcd").hexdigest(),
                environment="sandbox",
            )
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM announcement_apns_tokens").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT count(*) FROM announcement_push_tokens").fetchone()[0], 0)

    def test_broadcast_limits_workers_and_reuses_connections_across_batches(self):
        entries = [{"token": str(i), "platform": "android"} for i in range(275)]
        with (
            patch("app.fcm.access_token", return_value="mock"),
            patch("app.fcm.requests.Session", autospec=True) as sessions,
        ):
            sender = sessions.return_value.__enter__.return_value.post
            sender.return_value = response(200)
            result = fcm.deliver(
                self.settings,
                entries,
                lambda row, ttl: {"token": row["token"]},
                expires_at=int(time.time()) + 500,
            )
        self.assertEqual(result["sent"], len(entries))
        self.assertLessEqual(sessions.call_count, 8)
        self.assertEqual(sessions.return_value.__exit__.call_count, sessions.call_count)
        self.assertCountEqual(
            [call.kwargs["json"]["message"]["token"] for call in sender.call_args_list],
            [entry["token"] for entry in entries],
        )

    def test_concurrent_dispatch_claims_once_and_expiry_skips_provider(self):
        with get_connection(self.settings.app_db_path) as db, db:
            db.execute("""INSERT INTO announcements
                (id, title, content, content_type, author, created_at, expire_at, behavior_json, updated_at)
                VALUES ('a', 'Title', 'Body', 'markdown', 'mod', 1, 2, '{}', 1)""")
            db.execute(
                "INSERT INTO announcement_push_jobs (announcement_id,created_at,updated_at) VALUES ('a',1,1)"
            )
        with patch("app.fcm.access_token") as auth, ThreadPoolExecutor(max_workers=3) as pool:
            results = list(
                pool.map(lambda _: AnnouncementDispatcher(self.settings).dispatch_next(), range(3))
            )
            self.assertEqual(results.count(True), 1)
            auth.assert_not_called()
        with get_connection(self.settings.app_db_path) as db:
            record = db.execute("SELECT * FROM announcement_push_jobs").fetchone()
            self.assertEqual(record["state"], "complete")
            self.assertTrue(json.loads(record["result_json"])["skipped"])


class AppleIntegrationTests(IntegrationApiTestBase):
    public = "/api/v1/push/fcm-token"
    legacy = "/api/v1/push/apns-token"
    account = "/api/v1/account/devices/current/push"
    trips = "/api/v1/account/trip-requests"

    def setUp(self):
        super().setUp()
        self.settings = replace(self.settings, fcm_service_account_json="{}", fcm_ios_enrollment_enabled=True)
        self.app.state.settings = self.settings
        self.app.include_router(push_router)
        self.link_alice()
        self.install = {"platform": "ios", "fid": "apple-fcm", "installation_key": "1" * 64}
        self.metadata = {"environment": "production", "apns_digest": hashlib.sha256(b"ab" * 32).hexdigest()}
        self.caps = {"capabilities": {"notifications": True, "trip_tracking": "confirm"}}

    def register(self, *, enabled=True):
        result = self.client.post(self.public, json={**self.install, **self.metadata, "enabled": enabled})
        self.assertEqual(result.status_code, 200)
        result = self.client.put(
            self.account, headers=self.device(self.alice), json={**self.install, **self.caps}
        )
        self.assertEqual(result.status_code, 200)

    def request(self):
        return self.client.post(
            self.trips,
            headers=self.bot(ALICE_DISCORD),
            json={
                "device_id": str(self.alice.device_id),
                "routeid": "TPE307",
                "pathid": 0,
                "board_stopid": "1001",
                "dest_stopid": "1003",
            },
        )

    def targets(self):
        return self.client.get("/api/v1/account/devices/targets", headers=self.bot(ALICE_DISCORD)).json()[
            "devices"
        ]

    def test_testflight_migration_retry_rotation_reinstall_and_downgrade(self):
        old = {"token": "AB" * 32, "environment": "production"}
        self.client.post(self.legacy, json=old)
        self.client.post(self.legacy, json={**old, "environment": "sandbox"})
        self.assertEqual(self.client.post(self.public, json=self.install).status_code, 422)
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM announcement_apns_tokens").fetchone()[0], 2)
        self.register()
        self.register()
        self.install["fid"] = "rotated"
        self.register()
        self.install.update(fid="reinstalled", installation_key="2" * 64)
        self.register()
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(
                [r[0] for r in db.execute("SELECT environment FROM announcement_apns_tokens")], ["sandbox"]
            )
            self.assertEqual(
                [r[0] for r in db.execute("SELECT token FROM announcement_push_tokens")], ["reinstalled"]
            )
        result = send_announcement_push(self.settings, {"id": "a", "targets": {"platforms": ["ios"]}})
        self.assertEqual(result["sent"], 1)
        self.assertEqual(self.sent_messages[0]["fid"], "reinstalled")
        self.assertNotIn("token", self.sent_messages[0])
        self.assertEqual(self.sent_messages[0]["data"]["announcement_id"], "a")
        self.assertNotIn("category", self.sent_messages[0]["apns"]["payload"]["aps"])
        self.client.post(self.legacy, json=old)
        with get_connection(self.settings.app_db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM announcement_apns_tokens").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM announcement_push_tokens").fetchone()[0], 0)
        self.assertFalse(self.targets()[0]["can_receive_reminders"])

    def test_installation_and_login_proof_no_token_theft_even_using_old_api(self):
        self.register()
        for stolen in [
            {"token": "apple-fcm", "platform": "android"},
            {**self.install, "installation_key": "3" * 64},
            self.install,
        ]:
            self.assertEqual(
                self.client.put(self.account, headers=self.device(self.bob), json=stolen).status_code, 409
            )
        self.assertEqual(
            self.client.post(
                self.public,
                json={
                    **self.metadata,
                    **self.install,
                    "installation_key": "4" * 64,
                },
            ).status_code,
            409,
        )
        self.assertEqual(
            self.client.put(self.account, headers=self.bot(ALICE_DISCORD), json=self.install).status_code, 403
        )
        self.assertEqual(
            self.client.put(
                self.account,
                headers=self.device(self.alice),
                json={**self.install, "device_id": self.bob.device_id},
            ).status_code,
            422,
        )
        self.client.request("DELETE", self.public, json={"installation_key": "3" * 64})
        self.assertTrue(self.targets()[0]["can_start_trip"])
        old = authenticate_token(self.settings, self.alice.token)
        revoke_token(self.settings, old)
        self.assertEqual(self.targets(), [])
        self.assertFalse(device_push_entries(self.settings, account_id=self.alice.account_id))
        self.alice = self._login("discord", ALICE_DISCORD, "alice-phone")
        self.assertFalse(self.targets()[0]["can_start_trip"])
        self.register()
        self.client.request("DELETE", self.public, json={"installation_key": "1" * 64})
        self.assertFalse(self.targets()[0]["can_receive_reminders"])

    def test_pausing_enrollment_allows_existing_rotation_but_not_new_migrations(self):
        self.register()
        self.app.state.settings = replace(self.settings, fcm_ios_enrollment_enabled=False)
        self.install["fid"] = "rotated"
        self.register()
        other = dict(self.install, fid="another", installation_key="2" * 64)
        self.assertEqual(self.client.post(self.public, json={**other, **self.metadata}).status_code, 503)
        self.assertEqual(self.request().status_code, 201)
        self.assertEqual(self.sent_messages[0]["fid"], "rotated")

    def test_legacy_device_binding_migration_owns_only_still_active_login(self):
        self.register_alice_push()
        with get_connection(self.settings.app_db_path) as db, db:
            db.executescript("""
                DROP TRIGGER revoke_device_push;
                ALTER TABLE account_device_push RENAME TO saved;
                CREATE TABLE account_device_push AS
                    SELECT device_id, account_id, token, platform, capabilities_json, created_at, updated_at
                    FROM saved;
                DROP TABLE saved;
                INSERT INTO account_device_push VALUES (999, 998, 'expired','web','{}',1,1);
            """)
        init_app_db(self.settings.app_db_path)
        init_app_db(self.settings.app_db_path)
        with get_connection(self.settings.app_db_path) as db:
            [row] = db.execute("SELECT * FROM account_device_push").fetchall()
            self.assertEqual(row["token"], "fcm-alice")
            self.assertEqual(row["target_kind"], "token")
            self.assertIsNotNone(row["token_id"])
        self.assertTrue(self.targets()[0]["can_start_trip"])

    def test_invalid_response_cannot_orphan_an_account_that_bound_during_the_send(self):
        self.register()
        self.client.delete(self.account, headers=self.device(self.alice))

        def bind(*args):
            self.client.put(self.account, headers=self.device(self.alice), json={**self.install, **self.caps})
            return "UNREGISTERED", None

        with patch.object(fcm, "send_one", side_effect=bind):
            result = send_announcement_push(self.settings, {"id": "rebound"})
        self.assertEqual(result["invalidated"], 0)
        self.assertTrue(self.targets()[0]["can_receive_reminders"])
        self.client.request(
            "DELETE", self.public, json={"installation_key": self.install["installation_key"]}
        )
        self.assertFalse(self.targets()[0]["can_receive_reminders"])

    def test_discord_selects_ios_pending_open_start_idempotent_ack(self):
        self.register(enabled=False)
        tablet = self._login("discord", ALICE_DISCORD, "tablet")
        self.client.put(self.account, headers=self.device(tablet), json={"platform": "web", "token": "web"})
        targets = {d["push_platform"]: d for d in self.targets()}
        self.assertTrue(targets["ios"]["can_start_trip"])
        self.assertFalse(targets["web"]["can_start_trip"])
        self.assertNotIn("apple-fcm", json.dumps(targets))
        self.assertEqual(
            send_announcement_push(self.settings, {"id": "a", "targets": {"platforms": ["ios"]}})["sent"], 0
        )
        created = self.request().json()
        self.assertEqual(created["status"], "pending")
        self.assertTrue(self.request().json()["duplicate"])
        [message] = self.sent_messages
        self.assertEqual(message["fid"], "apple-fcm")
        self.assertNotIn("token", message)
        self.assertEqual(message["apns"]["payload"]["aps"]["category"], "yabus_trip_request")
        self.assertEqual(message["data"]["request_id"], created["request_id"])
        self.assertEqual(int(message["apns"]["headers"]["apns-expiration"]), created["expires_at"])
        self.assertEqual(lease_events(self.settings, client_id="discord-bot"), [])
        path = f"{self.trips}/{created['request_id']}/status"
        self.assertEqual(
            self.client.post(path, headers=self.device(tablet), json={"status": "opened"}).status_code, 404
        )
        for status in ("opened", "opened", "started", "started"):
            self.assertEqual(
                self.client.post(path, headers=self.device(self.alice), json={"status": status}).json()[
                    "status"
                ],
                status,
            )
        self.assertEqual(
            self.client.post(path, headers=self.device(self.alice), json={"status": "declined"}).status_code,
            409,
        )
        events = lease_events(self.settings, client_id="discord-bot")
        self.assertEqual([e["payload"]["status"] for e in events], ["opened", "started"])

    def test_arrival_broadcast_per_live_device_only_once(self):
        self.register()
        for platform in ("android", "web"):
            device = self._login("discord", ALICE_DISCORD, platform)
            self.client.put(
                self.account, headers=self.device(device), json={"platform": platform, "token": platform}
            )
        created = self.client.post(
            "/api/v1/account/reminders",
            headers=self.bot(ALICE_DISCORD),
            json={
                "routeid": "TPE307",
                "pathid": 0,
                "stopid": "1002",
                "threshold_minutes": 5,
                "schedule": {"once_minutes": 30},
                "channels": ["app", "discord"],
            },
        ).json()
        now = int(time.time())
        for _ in range(2):
            evaluate_reminders(self.settings, lambda _: fixtures.ReminderTests.snapshot(now, 120), now=now)
        self.assertCountEqual(
            [m.get("fid", m.get("token")) for m in self.sent_messages], ["android", "web", "apple-fcm"]
        )
        for message in self.sent_messages:
            self.assertEqual(message["data"]["reminder_id"], created["reminder_id"])
            self.assertEqual(message["data"]["type"], "arrival_reminder")
            self.assertIn("stopId=1002", message["data"]["link"])
            if "apns" in message:
                self.assertNotIn("category", message["apns"]["payload"]["aps"])
        self.assertEqual(len(lease_events(self.settings, client_id="discord-bot")), 1)

    def test_upgrade_legacy_android_and_web_to_fid_without_cross_device_cleanup(self):
        for platform in ("android", "web"):
            login = self._login("discord", ALICE_DISCORD, platform)
            legacy = {"token": f"{platform}-old", "platform": platform}
            self.assertEqual(self.client.post(self.public, json=legacy).status_code, 200)
            self.assertEqual(
                self.client.put(self.account, headers=self.device(login), json=legacy).status_code, 200
            )
            new = {
                "fid": f"{platform}-new",
                "platform": platform,
                "installation_key": ("a" if platform == "android" else "b") * 64,
            }
            self.assertEqual(self.client.post(self.public, json={**new, **legacy}).status_code, 422)
            self.assertEqual(self.client.post(self.public, json=new).status_code, 200)
            self.assertEqual(
                self.client.put(self.account, headers=self.device(login), json=new).status_code, 200
            )
            self.client.request(
                "DELETE",
                self.public,
                json={
                    "installation_key": new["installation_key"],
                    "fid": "obsolete",
                },
            )
        self.register()
        self.assertEqual(send_announcement_push(self.settings, {"id": "all"})["sent"], 3)
        self.assertCountEqual([m["fid"] for m in self.sent_messages], ["android-new", "web-new", "apple-fcm"])
        self.assertTrue(all("token" not in m for m in self.sent_messages))

    def test_ios_token_only_fcm_client_and_account_only_removal(self):
        self.install["token"] = self.install.pop("fid")
        self.register()
        self.assertEqual(self.request().status_code, 201)
        self.assertEqual(self.sent_messages[0]["token"], "apple-fcm")
        self.assertNotIn("fid", self.sent_messages[0])
        self.client.request(
            "DELETE",
            self.public,
            json={
                "installation_key": self.install["installation_key"],
                "account_only": True,
            },
        )
        self.assertFalse(self.targets()[0]["can_receive_reminders"])
        self.assertEqual(send_announcement_push(self.settings, {"id": "news"})["sent"], 1)

    def test_unregistered_purges_both_subscriptions_but_not_refreshed_copies(self):
        self.register()
        with patch.object(fcm, "send_one", return_value=("UNREGISTERED", None)):
            result = send_announcement_push(self.settings, {"id": "invalid"})
        self.assertEqual(result["invalidated"], 1)
        self.assertFalse(self.targets()[0]["can_receive_reminders"])
        self.register()

        def refresh(*args):
            self.register()
            return "UNREGISTERED", None

        with patch.object(fcm, "send_one", side_effect=refresh):
            result = send_announcement_push(self.settings, {"id": "renewed"})
        self.assertEqual(result["invalidated"], 0)
        self.assertTrue(self.targets()[0]["can_receive_reminders"])
