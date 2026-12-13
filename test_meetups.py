from __future__ import annotations

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient

from app import meetups
from app.auth_service import (
    AuthLoginResult, OAuthIdentity, _upsert_login, confirm_account_merge,
    link_oauth_identity, revoke_account_tokens,
)
from app.db import get_connection, init_app_db, init_db
from app.main import app
from app.rate_limit import check_rate_limit, reset_rate_limit_state
from app.request_analytics import should_record_analytics
from test_account_sync_api import _settings

BASE = "/api/v1/account/meetups"


class MeetupApiTests(unittest.TestCase):
    """Real ASGI handlers, bearer verifier and SQLite, with synthetic accounts and stops."""

    def setUp(self) -> None:
        reset_rate_limit_state()
        self.addCleanup(reset_rate_limit_state)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        settings = _settings(Path(directory.name) / "bus.db")
        self.assertFalse(settings.meetups_enabled)
        self.settings = replace(settings, meetups_enabled=True)
        init_db(settings.db_path)
        init_app_db(settings.app_db_path)
        with get_connection(settings.db_path) as db, db:
            db.executescript("""
                INSERT INTO routes(routeid, name) VALUES ('R1', 'One'), ('R2', 'Two');
                INSERT INTO paths(routeid, pathid, name) VALUES ('R1', 0, 'Outbound');
                INSERT INTO stops(routeid,pathid,seq,stopid,name,lat,lon)
                    VALUES ('R1',0,1,'S1','Park',0,0);
            """)
        self.now = 1_800_000_000
        clock = patch.object(meetups, "_now", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        state = patch.object(app.state, "settings", self.settings, create=True)
        state.start()
        self.addCleanup(state.stop)
        # No lifespan: the real scheduler, tunnel and transit feeds are not started.
        self.client = TestClient(app)
        self.addCleanup(self.client.close)
        self.a = self.login("alice")
        self.b = self.login("bob")
        self.c = self.login("charlie", provider="discord")

    @staticmethod
    def identity(name, provider="google"):
        return OAuthIdentity(provider, name, f"{name}@example.test", name, None)

    def login(self, name, provider="google"):
        return _upsert_login(
            self.settings,
            identity=self.identity(name, provider), device_key=str(uuid4()),
            redirect_uri="https://example.test/account",
        )

    def call(self, user: AuthLoginResult | None, action="", expected=200, **body):
        method = "GET" if not action else "PUT" if action == "share" else "POST"
        headers = {"Authorization": f"Bearer {user.token}"} if user else {}
        response = self.client.request(
            method, BASE + ("/" + action if action else ""), headers=headers, json=body or None
        )
        self.assertEqual(response.status_code, expected, response.text)
        self.assertIn("no-store", response.headers["cache-control"])
        return response.json() if response.content else None

    def code(self, user):
        return self.call(user, "code")["code"]

    def contacts(self, user):
        return self.call(user)["contacts"]

    def pair(self, first, second):
        left, right = self.code(first), self.code(second)
        self.assertFalse(self.call(first, "approve", code=right)["mutual"])
        self.assertTrue(self.call(second, "approve", code=left)["mutual"])
        return self.contacts(first)[-1], self.contacts(second)[-1]

    def publish(self, user, contact, **fields):
        return self.call(
            user, "share", link_id=contact["link_id"], revision=contact["revision"],
            **{"minutes": 5, "route_id": "R1", **fields},
        )

    def test_disabled_by_default_and_no_cookie_or_unauthenticated_access(self):
        app.state.settings = replace(self.settings, meetups_enabled=False)
        self.call(self.a, expected=404)
        self.call(self.a, "code", expected=404)
        app.state.settings = self.settings
        self.call(None, expected=401)
        self.client.cookies.set("yabus_auth_token", self.a.token)
        self.call(None, "code", expected=401)
        self.assertFalse(should_record_analytics(BASE + "/approve"))
        self.assertFalse(should_record_analytics(BASE))

    def test_codes_rotate_are_hashed_single_use_and_cannot_pair_with_self(self):
        first, current = self.code(self.a), self.code(self.a)
        self.assertNotEqual(first, current)
        self.assertEqual(len(current), 22)
        with get_connection(self.settings.app_db_path) as db:
            rows = db.execute("SELECT digest FROM meetup_codes").fetchall()
            self.assertEqual([row[0] for row in rows], [meetups._digest(current)])
        self.call(self.a, "approve", code=current, expected=404)
        self.call(self.b, "approve", code=first, expected=404)
        self.call(self.b, "approve", code=current)
        self.call(self.c, "approve", code=current, expected=404)
        self.assertEqual(self.contacts(self.a), [])

    def test_two_simultaneous_redemptions_only_grant_one_pending_contact(self):
        code = self.code(self.a)
        def redeem(user):
            response = self.client.post(
                BASE + "/approve", headers={"Authorization": f"Bearer {user.token}"}, json={"code": code}
            )
            return response.status_code

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(redeem, (self.b, self.c))), [200, 404])
        self.assertEqual(len(self.contacts(self.b)) + len(self.contacts(self.c)), 1)
        self.assertEqual(self.contacts(self.a), [])

    def test_expired_code_and_pending_consent_cannot_be_accepted(self):
        code = self.code(self.a)
        self.now += 300
        self.call(self.b, "approve", code=code, expected=404)
        self.call(self.a, "approve", code=self.code(self.b))
        self.now += 300
        self.assertEqual(self.contacts(self.a), [])
        self.assertFalse(self.call(self.b, "approve", code=self.code(self.a))["mutual"])

    def test_neither_pending_nor_another_account_can_see_or_change_a_share(self):
        self.call(self.a, "approve", code=self.code(self.b))
        pending, = self.contacts(self.a)
        self.assertFalse(pending["mutual"])
        self.publish(self.a, pending, expected=409)
        self.assertEqual(self.contacts(self.b), [])
        self.call(self.b, "approve", code=self.code(self.a))
        self.publish(self.a, pending, expected=409)  # queued before mutual consent
        contact, = self.contacts(self.a)
        self.assertIsNone(self.contacts(self.b)[0]["theirs"])
        self.publish(self.a, contact, stop_id="S1")
        self.assertEqual(self.contacts(self.c), [])
        self.publish(self.c, contact, expected=409)
        self.call(self.c, "stop", expected=204, link_id=contact["link_id"])
        self.call(self.c, "disconnect", expected=204, link_id=contact["link_id"])
        peer, = self.contacts(self.b)
        self.assertNotEqual(peer["link_id"], contact["link_id"])
        self.assertEqual(peer["fingerprint"], contact["fingerprint"])
        self.assertEqual(len(peer["fingerprint"]), 10)
        self.assertNotIn(str(self.a.account_id), str(peer))
        self.assertNotIn("alice", str(peer))
        self.assertEqual(peer["theirs"], {
            "route_id": "R1", "stop_id": "S1", "shared_at": self.now, "expires_at": self.now + 300,
            "route_name": "One", "stop_name": "Park",
        })
        self.assertIsNone(peer["mine"])

    def test_no_coordinates_text_or_unbounded_ttl(self):
        contact, _ = self.pair(self.a, self.b)
        for invalid in [
            {"minutes": 60}, {"minutes": 0}, {"minutes": "5"},
            {"latitude": 12.34}, {"longitude": 56.78}, {"note": "private"},
            {"account_id": self.b.account_id}, {"expires_at": 9999999999},
        ]:
            with self.subTest(invalid=invalid):
                result = self.publish(self.a, contact, expected=422, **invalid)
                self.assertEqual(set(result), {"detail"})
                self.assertNotIn("12.34", str(result))
        self.assertIsNone(self.contacts(self.b)[0]["theirs"])

    def test_only_known_public_transit_ids_and_valid_route_stop_pairs(self):
        contact, _ = self.pair(self.a, self.b)
        for invalid in [
            {"route_id": None}, {"route_id": "UNKNOWN"}, {"stop_id": "fake"},
            {"stop_id": "S1", "route_id": "R2"}, {"route_id": "25.12,121.34"},
        ]:
            with self.subTest(invalid=invalid):
                self.publish(self.a, contact, expected=422, **invalid)
        self.assertIsNone(self.contacts(self.b)[0]["theirs"])
        self.publish(self.a, contact, route_id=None, stop_id="S1", expected=422)
        self.publish(self.a, contact, route_id="R1", stop_id="S1", minutes=15)
        self.assertEqual(self.contacts(self.b)[0]["theirs"]["stop_id"], "S1")
        with get_connection(self.settings.db_path) as db, db:
            db.executescript("""
                INSERT INTO paths(routeid, pathid, name) VALUES ('R2', 0, 'Inbound');
                INSERT INTO stops(routeid,pathid,seq,stopid,name,lat,lon)
                    VALUES ('R2',0,1,'S1','Park',1,1);
            """)
        current, = self.contacts(self.a)
        self.assertEqual(current["mine"]["route_name"], "One")
        self.publish(self.a, current, route_id=None, stop_id="S1", expected=422)
        self.publish(self.a, current, route_id="R2", stop_id="S1")
        self.assertEqual(self.contacts(self.b)[0]["theirs"]["route_name"], "Two")

    def test_disabled_restart_drops_pending_data_without_resurrecting_a_share(self):
        a, _ = self.pair(self.a, self.b)
        self.publish(self.a, a)
        queued, = self.contacts(self.a)
        code = self.code(self.a)
        self.call(self.a, "approve", code=self.code(self.c))
        meetups.expire_meetups(replace(self.settings, meetups_enabled=False))
        self.assertIsNone(self.contacts(self.b)[0]["theirs"])
        self.assertEqual(len(self.contacts(self.a)), 1)
        self.call(self.c, "approve", code=code, expected=404)
        self.publish(self.a, queued, expected=409)

    def test_expiry_is_server_enforced_before_cleanup_then_removed_from_storage(self):
        contact, _ = self.pair(self.a, self.b)
        self.publish(self.a, contact, minutes=30)
        self.now += 1799
        self.assertEqual(self.contacts(self.b)[0]["theirs"]["route_id"], "R1")
        self.now += 1
        self.assertIsNone(self.contacts(self.b)[0]["theirs"])
        self.assertIsNone(self.contacts(self.a)[0]["mine"])
        meetups.expire_meetups(self.settings)
        with get_connection(self.settings.app_db_path) as db:
            count = db.execute(
                "SELECT count(*) FROM meetup_grants WHERE route_id IS NOT NULL OR shared_at IS NOT NULL"
            ).fetchone()[0]
            self.assertEqual(count, 0)
        self.assertTrue(self.contacts(self.a)[0]["mutual"])

    def test_stop_on_another_device_invalidates_queued_writes_but_not_reverse_share(self):
        a, b = self.pair(self.a, self.b)
        self.publish(self.a, a)
        self.publish(self.b, b, route_id="R2")
        phone = self.login("alice")
        self.assertEqual(phone.account_id, self.a.account_id)
        queued, = self.contacts(phone)
        started, resume = Event(), Event()
        validate = meetups._known_transit

        def wait_for_stop(*args):
            started.set()
            self.assertTrue(resume.wait(5))
            return validate(*args)

        with patch.object(meetups, "_known_transit", side_effect=wait_for_stop), ThreadPoolExecutor(1) as pool:
            inflight = pool.submit(self.publish, self.a, queued, expected=409)
            try:
                self.assertTrue(started.wait(5))
                self.call(phone, "stop", expected=204, link_id=a["link_id"])
            finally:
                resume.set()
            inflight.result()
        self.publish(self.a, queued, expected=409)
        self.publish(self.a, a, expected=409)
        self.assertIsNone(self.contacts(self.b)[0]["theirs"])
        self.assertEqual(self.contacts(self.a)[0]["theirs"]["route_id"], "R2")
        revoke_account_tokens(self.settings, account_id=self.a.account_id)
        self.call(phone, expected=401)
        self.call(self.a, expected=401)

    def test_either_side_can_disconnect_both_and_old_link_never_works_again(self):
        a, b = self.pair(self.a, self.b)
        self.publish(self.a, a)
        self.publish(self.b, b)
        queued, = self.contacts(self.a)
        self.call(self.b, "disconnect", expected=204, link_id=b["link_id"])
        self.assertEqual(self.contacts(self.a), [])
        self.assertEqual(self.contacts(self.b), [])
        new_a, _ = self.pair(self.a, self.b)
        self.assertNotEqual(a["link_id"], new_a["link_id"])
        self.publish(self.a, queued, expected=409)
        self.assertIsNone(self.contacts(self.b)[0]["theirs"])

    def test_merging_logins_forgets_preexisting_grants_and_both_codes(self):
        a, _ = self.pair(self.a, self.b)
        self.pair(self.c, self.b)
        self.publish(self.a, a)
        old_codes = [self.code(self.a), self.code(self.c)]
        pending = link_oauth_identity(
            self.settings, target_account_id=self.a.account_id,
            identity=self.identity("charlie", "discord"), redirect_uri="https://example.test/account",
        )
        confirm_account_merge(self.settings, target_account_id=self.a.account_id, merge_token=pending.merge_token)
        self.assertEqual(self.contacts(self.b), [])
        self.assertEqual(self.contacts(self.a), [])
        self.call(self.c, expected=401)
        for code in old_codes:
            self.call(self.b, "approve", code=code, expected=404)

    def test_pairing_budget_per_account_and_busy_polling_cannot_block_stop(self):
        a, _ = self.pair(self.a, self.b)
        self.publish(self.a, a)
        for _ in range(7):
            self.call(self.a, "approve", code="x" * 22, expected=404)
        self.call(self.a, "approve", code="x" * 22, expected=429)
        self.call(self.login("alice"), "approve", code="x" * 22, expected=429)
        self.call(self.c, "approve", code="x" * 22, expected=404)
        for _ in range(60):
            check_rate_limit(f"user:{self.a.account_id}", "global", requests=100)
        self.call(self.a, expected=429)
        self.call(self.a, "stop-all", expected=204)
        self.assertIsNone(self.contacts(self.b)[0]["theirs"])


if __name__ == "__main__":
    unittest.main()
