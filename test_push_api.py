from __future__ import annotations

import json
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi import HTTPException
from pydantic import ValidationError

from app import apns
from app.api.push import (
    ApnsTokenRegisterRequest,
    PushTokenRegisterRequest,
    public_push_config,
    register_apple_push_token,
    register_push_token,
)
from app.config import Settings
from app.db import get_connection, init_app_db, init_db
from app.fcm import send_announcement_push
from app.main import app


def _settings(db_path: Path, *, vapid_key: str = "") -> Settings:
    return Settings(
        project_dir=db_path.parent,
        db_path=db_path,
        download_db_path=db_path.parent / "downloads" / "bus.db",
        tdx_client_id=None,
        tdx_client_secret=None,
        tdx_base_url="https://example.test",
        tdx_token_url="https://example.test/token",
        tdx_cities=(),
        tdx_request_timeout=30,
        tdx_token_refresh_skew=300,
        tdx_retry_attempts=1,
        tdx_retry_backoff=1.0,
        tdx_min_request_interval=0.0,
        realtime_cache_ttl=5,
        realtime_track_ttl=30,
        cors_origins=(),
        auth_public_base_url="https://bus.example.test",
        auth_state_ttl_seconds=600,
        auth_snowflake_node_id=0,
        discord_oauth_client_id="discord-client",
        discord_oauth_client_secret="discord-secret",
        google_oauth_client_id="google-client",
        google_oauth_client_secret="google-secret",
        google_native_oauth_client_ids=("android-client", "ios-client"),
        fcm_web_vapid_key=vapid_key,
    )


class _FakeRequest:
    def __init__(self, settings: Settings, *, user_agent: str) -> None:
        self.app = SimpleNamespace(state=SimpleNamespace(settings=settings))
        self.headers = {"user-agent": user_agent}
        self.state = SimpleNamespace()


class PushApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "bus.db"
        init_db(self.db_path)
        self.app_db_path = self.db_path.parent / "app.db"
        init_app_db(self.app_db_path)
        self.settings = _settings(self.db_path)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _request(self, *, user_agent: str = "YABus/1.0.0-abcdef (web)") -> _FakeRequest:
        return _FakeRequest(self.settings, user_agent=user_agent)

    def test_main_app_registers_push_routes(self) -> None:
        self.assertEqual(
            str(app.url_path_for("public_push_config")), "/api/v1/push/public-config"
        )
        self.assertEqual(
            str(app.url_path_for("register_push_token")), "/api/v1/push/fcm-token"
        )
        self.assertEqual(
            str(app.url_path_for("register_apple_push_token")),
            "/api/v1/push/apns-token",
        )

    def test_register_push_token_upserts_existing_token(self) -> None:
        request = self._request()

        result = register_push_token(
            request,
            PushTokenRegisterRequest(token="abc", platform="web"),
        )
        self.assertEqual(result, {"ok": True})

        register_push_token(
            request,
            PushTokenRegisterRequest(token="abc", platform="android"),
        )

        with get_connection(self.app_db_path) as connection:
            rows = connection.execute(
                """
                SELECT token, platform, user_agent
                FROM announcement_push_tokens
                ORDER BY token
                """
            ).fetchall()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["token"], "abc")
        self.assertEqual(rows[0]["platform"], "android")
        self.assertEqual(rows[0]["user_agent"], "YABus/1.0.0-abcdef (web)")

    def test_public_push_config_reports_web_enabled_only_with_vapid_key(self) -> None:
        disabled = public_push_config(self._request())
        self.assertFalse(disabled["web_enabled"])
        self.assertEqual(disabled["web"]["projectId"], "yabus-111c1")

        self.settings = _settings(self.db_path, vapid_key="test-vapid")
        enabled = public_push_config(self._request())
        self.assertTrue(enabled["web_enabled"])
        self.assertEqual(enabled["web"]["vapidKey"], "test-vapid")

    def _enable_apns(self) -> None:
        self.key = ec.generate_private_key(ec.SECP256R1())
        self.settings = replace(
            self.settings,
            apple_team_id="TESTTEAM01",
            apple_sign_in_key_id="TESTKEY001",
            apple_sign_in_private_key=self.key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            ).decode(),
        )

    def _register_ios(self, token: str, environment: str = "production") -> None:
        self.assertEqual(
            register_apple_push_token(
                self._request(),
                ApnsTokenRegisterRequest(token=token, environment=environment),
            ),
            {"ok": True},
        )

    def test_apns_tokens_are_scoped_by_environment_and_separate_from_fcm(self) -> None:
        self._register_ios("AB" * 32)
        self._register_ios("ab" * 32)
        self._register_ios("ab" * 32, "sandbox")
        init_app_db(self.app_db_path)
        with get_connection(self.app_db_path) as connection:
            rows = connection.execute(
                "SELECT * FROM announcement_apns_tokens"
            ).fetchall()
        self.assertEqual(len(rows), 2)
        self.assertEqual({row["token"] for row in rows}, {"ab" * 32})
        self.assertEqual(
            {row["environment"] for row in rows}, {"sandbox", "production"}
        )
        for bad in ["", "xx", "abc", "ab/cd", "ab" * 513]:
            with self.assertRaises(ValidationError):
                ApnsTokenRegisterRequest(token=bad, environment="sandbox")
        with self.assertRaises(ValidationError):
            ApnsTokenRegisterRequest(token="ab" * 32, environment="staging")
        with self.assertRaises(HTTPException):
            register_push_token(
                self._request(),
                PushTokenRegisterRequest(token="cd" * 32, platform="ios"),
            )

    def test_apns_uses_signin_key_and_correct_hosts_without_firebase(self) -> None:
        self.assertFalse(public_push_config(self._request())["apns_enabled"])
        self._enable_apns()
        config = public_push_config(self._request())
        self.assertTrue(config["apns_enabled"])
        self.assertFalse(config["fcm_enabled"])
        self.assertNotIn("PRIVATE KEY", json.dumps(config))
        self.assertNotIn(self.settings.apple_sign_in_key_id, json.dumps(config))
        self._register_ios("ab" * 32, "sandbox")
        self._register_ios("cd" * 40)
        announcement = {
            "id": "a-1",
            "title": "臨時改道",
            "content": '站牌更新🚌\n"' * 2000,
            "targets": {"platforms": ["ios"]},
            "expire_at": int(time.time()) + 900,
        }
        with (
            patch.object(
                httpx.HTTPTransport,
                "handle_request",
                side_effect=[
                    httpx.Response(200),
                    httpx.Response(200),
                ],
            ) as post,
            patch("app.fcm._build_access_token") as fcm_auth,
        ):
            result = send_announcement_push(self.settings, announcement)
        fcm_auth.assert_not_called()
        self.assertEqual(result["sent"], 2)
        requests = [call.args[0] for call in post.call_args_list]
        self.assertEqual(
            {str(r.url) for r in requests},
            {
                "https://api.sandbox.push.apple.com/3/device/" + "ab" * 32,
                "https://api.push.apple.com/3/device/" + "cd" * 40,
            },
        )
        self.assertEqual(len({r.headers["authorization"] for r in requests}), 1)
        request = requests[0]
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.headers["apns-topic"], "tw.avianjay.taiwanbus.flutter")
        self.assertEqual(request.headers["apns-push-type"], "alert")
        self.assertEqual(
            request.headers["apns-expiration"], str(announcement["expire_at"])
        )
        self.assertLessEqual(len(request.content), 4096)
        payload = json.loads(request.content)
        self.assertEqual(payload["announcement_id"], "a-1")
        self.assertEqual(payload["aps"]["alert"]["title"], "臨時改道")
        self.assertTrue(payload["aps"]["alert"]["body"].startswith("站牌更新🚌"))
        scheme, token = request.headers["authorization"].split()
        self.assertEqual(scheme, "bearer")
        self.assertEqual(
            jwt.get_unverified_header(token)["kid"], self.settings.apple_sign_in_key_id
        )
        claims = jwt.decode(token, self.key.public_key(), algorithms=["ES256"])
        self.assertEqual(set(claims), {"iss", "iat"})
        self.assertEqual(claims["iss"], self.settings.apple_team_id)

    def test_apns_reuses_provider_token_then_refreshes(self) -> None:
        self._enable_apns()
        with patch("app.apns.time.time", side_effect=[1000, 1100, 3800]):
            first = apns._provider_token(self.settings)
            self.assertTrue(first == apns._provider_token(self.settings))
            self.assertTrue(first != apns._provider_token(self.settings))

    def test_apns_only_removes_invalid_devices_and_never_returns_tokens(self) -> None:
        self._enable_apns()
        for byte in ("aa", "bb", "cc", "dd", "ee", "ff"):
            self._register_ios(byte * 32)

        def respond(request):
            byte = request.url.path.split("/")[-1][:2]
            if byte == "aa":
                return httpx.Response(410, json={"reason": "Unregistered"})
            if byte == "bb":
                return httpx.Response(400, json={"reason": "BadDeviceToken"})
            if byte == "cc":
                return httpx.Response(
                    410, json={"reason": "Unregistered", "timestamp": 100}
                )
            if byte == "dd":
                return httpx.Response(403, json={"reason": "InvalidProviderToken"})
            if byte == "ee":
                raise httpx.ReadTimeout(str(request.url))
            return httpx.Response(503)

        with patch.object(httpx.HTTPTransport, "handle_request", side_effect=respond):
            result = send_announcement_push(self.settings, {"id": "a-1"})
        self.assertEqual(result["failed"], 6)
        self.assertEqual(result["invalidated"], 2)
        self.assertNotIn("ee" * 32, json.dumps(result))
        with get_connection(self.app_db_path) as connection:
            rows = connection.execute(
                "SELECT token FROM announcement_apns_tokens"
            ).fetchall()
        self.assertEqual({row["token"][:2] for row in rows}, {"cc", "dd", "ee", "ff"})

    def test_mixed_targets_combine_counts_and_isolate_provider_failures(self) -> None:
        self._enable_apns()
        self.settings = replace(self.settings, fcm_service_account_json="{}")
        self._register_ios("ab" * 32)
        register_push_token(
            self._request(),
            PushTokenRegisterRequest(token="android-test", platform="android"),
        )
        with (
            patch.object(
                httpx.HTTPTransport, "handle_request", return_value=httpx.Response(200)
            ) as apns_post,
            patch("app.fcm._build_access_token", return_value=("mock", None)) as auth,
            patch("app.fcm.requests.post") as fcm_post,
        ):
            fcm_post.return_value.ok = True
            android = {"id": "a", "targets": {"platforms": ["android"]}}
            self.assertEqual(send_announcement_push(self.settings, android)["sent"], 1)
            apns_post.assert_not_called()
            result = send_announcement_push(self.settings, {"id": "a"})
            self.assertEqual(result["sent"], 2)
            self.assertEqual(
                fcm_post.call_args.kwargs["json"]["message"]["token"], "android-test"
            )
            auth.return_value = (None, "mock error")
            partial = send_announcement_push(self.settings, {"id": "a"})
            self.assertEqual((partial["sent"], partial["failed"]), (1, 1))
            auth.return_value = ("mock", None)
            bad_key = replace(self.settings, apple_sign_in_private_key="invalid")
            partial = send_announcement_push(bad_key, {"id": "a"})
            self.assertEqual((partial["sent"], partial["failed"]), (1, 1))


if __name__ == "__main__":
    unittest.main()
