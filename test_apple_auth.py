from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from fastapi import BackgroundTasks, HTTPException

from app import apple_auth
from app.api import auth as auth_api
from app.auth_service import (
    AuthError,
    AuthPrincipal,
    OAuthIdentity,
    _upsert_login,
    account_payload,
    authenticate_token,
    complete_apple_native_login,
    delete_account,
    link_apple_identity,
    link_oauth_identity,
    process_apple_token_revocations,
)
from app.config import Settings
from app.db import APP_SCHEMA_SQL, get_connection, init_app_db, init_db


BUNDLE_ID = "tw.avianjay.taiwanbus.flutter"
RAW_NONCE = "raw-nonce-value"
RSA_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
EC_KEY_PEM = (
    ec.generate_private_key(ec.SECP256R1())
    .private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    .decode("ascii")
)


def _settings(db_path: Path, *, revocation: bool = False) -> Settings:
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
        apple_sign_in_client_ids=(BUNDLE_ID,),
        apple_team_id="TEAMID1234" if revocation else None,
        apple_sign_in_key_id="KEYID12345" if revocation else None,
        apple_sign_in_private_key=EC_KEY_PEM if revocation else None,
    )


def _identity_token(
    *,
    sub: str = "apple-user",
    aud: str = BUNDLE_ID,
    iss: str = apple_auth.APPLE_ISSUER,
    nonce: str | None = None,
    email: str | None = "relay@privaterelay.appleid.com",
    expires_in: int = 600,
    key: rsa.RSAPrivateKey = RSA_KEY,
) -> str:
    now = int(time.time())
    claims: dict[str, object] = {
        "iss": iss,
        "aud": aud,
        "sub": sub,
        "iat": now,
        "exp": now + expires_in,
        "nonce": apple_auth.hash_nonce(RAW_NONCE) if nonce is None else nonce,
    }
    if email is not None:
        claims["email"] = email
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": "test-kid"})


class _FakeJwksClient:
    def get_signing_key_from_jwt(self, token: str) -> SimpleNamespace:
        return SimpleNamespace(key=RSA_KEY.public_key())


class _AppleResponse:
    def __init__(self, status_code: int, body: dict[str, object]) -> None:
        self.status_code = status_code
        self._body = body

    def json(self) -> dict[str, object]:
        return self._body


class _FakeApple:
    """Stands in for appleid.apple.com's token and revoke endpoints."""

    def __init__(
        self,
        *,
        sub: str = "apple-user",
        revoke_status: int = 200,
        revoke_error: str = "server_error",
    ) -> None:
        self.sub = sub
        self.revoke_status = revoke_status
        self.revoke_error = revoke_error
        self.calls: list[tuple[str, dict[str, str]]] = []
        self.issued = 0

    def post(self, url: str, *, data: dict[str, str], **kwargs: object) -> _AppleResponse:
        self.calls.append((url, data))
        if url == apple_auth.APPLE_TOKEN_URL:
            self.issued += 1
            return _AppleResponse(
                200,
                {
                    "refresh_token": f"refresh-{self.issued}",
                    "id_token": jwt.encode({"sub": self.sub}, "unused-test-key-that-is-long-enough!!", algorithm="HS256"),
                },
            )
        if url == apple_auth.APPLE_REVOKE_URL:
            return _AppleResponse(self.revoke_status, {"error": self.revoke_error})
        raise AssertionError(f"unexpected Apple call to {url}")

    def revoked_tokens(self) -> list[str]:
        return [data["token"] for url, data in self.calls if url == apple_auth.APPLE_REVOKE_URL]


class _Case(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "bus.db"
        init_db(self.db_path)
        self.app_db_path = self.db_path.parent / "app.db"
        init_app_db(self.app_db_path)
        self.settings = _settings(self.db_path)
        jwks = mock.patch.object(apple_auth, "_get_jwks_client", return_value=_FakeJwksClient())
        jwks.start()
        self.addCleanup(jwks.stop)
        apple_auth._client_secret_cache.clear()

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _use_fake_apple(self, fake: _FakeApple) -> _FakeApple:
        patcher = mock.patch.object(apple_auth.requests, "post", side_effect=fake.post)
        patcher.start()
        self.addCleanup(patcher.stop)
        return fake

    def _apple_login(self, settings: Settings | None = None, **kwargs: object):
        arguments: dict[str, object] = {
            "identity_token": _identity_token(),
            "raw_nonce": RAW_NONCE,
            "authorization_code": "auth-code",
            "device_key": str(uuid4()),
        }
        arguments.update(kwargs)
        return complete_apple_native_login(settings or self.settings, **arguments)

    def _seed_account_data(self, account_id: int) -> None:
        now = int(time.time())
        with get_connection(self.app_db_path) as connection:
            connection.execute(
                """
                INSERT INTO account_sync_documents
                    (account_id, namespace, schema_version, payload_json, payload_size_bytes,
                     content_hash, revision, created_at, updated_at, last_synced_at)
                VALUES (?, 'favorites', 1, '{}', 2, 'hash', 1, ?, ?, ?)
                """,
                (account_id, now, now, now),
            )
            connection.execute(
                """
                INSERT INTO feedbacks (id, account_id, title, content, created_at, client_family, user_agent)
                VALUES (?, ?, 'title', 'content', ?, 'app', 'ua')
                """,
                (account_id + 1, account_id, now),
            )
            connection.commit()

    def _count(self, sql: str, *params: object) -> int:
        with get_connection(self.app_db_path) as connection:
            return int(connection.execute(sql, params).fetchone()[0])


class AppleIdentityTokenTests(_Case):
    def test_valid_token_returns_subject_audience_and_email(self) -> None:
        identity = apple_auth.verify_identity_token(
            self.settings, identity_token=_identity_token(), raw_nonce=RAW_NONCE
        )
        self.assertEqual(identity.subject, "apple-user")
        self.assertEqual(identity.client_id, BUNDLE_ID)
        self.assertEqual(identity.email, "relay@privaterelay.appleid.com")

    def test_rejects_tokens_that_do_not_belong_to_this_sign_in(self) -> None:
        other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        cases = {
            "nonce": _identity_token(nonce=apple_auth.hash_nonce("another nonce")),
            "audience": _identity_token(aud="com.example.other"),
            "issuer": _identity_token(iss="https://example.test"),
            "expired": _identity_token(expires_in=-3600),
            "signature": _identity_token(key=other_key),
        }
        for name, token in cases.items():
            with self.subTest(name), self.assertRaises(apple_auth.AppleAuthError) as caught:
                apple_auth.verify_identity_token(
                    self.settings, identity_token=token, raw_nonce=RAW_NONCE
                )
            self.assertEqual(caught.exception.status_code, 401)

    def test_missing_nonce_is_rejected_before_any_network_call(self) -> None:
        with self.assertRaises(apple_auth.AppleAuthError) as caught:
            apple_auth.verify_identity_token(
                self.settings, identity_token=_identity_token(), raw_nonce=" "
            )
        self.assertEqual(caught.exception.status_code, 400)


class AppleSignInTests(_Case):
    def test_first_sign_in_creates_an_account_and_later_ones_keep_the_name(self) -> None:
        device_key = str(uuid4())
        first = self._apple_login(device_key=device_key, display_name="王小明")
        self.assertEqual(first.provider, "apple")
        self.assertEqual(first.display_name, "王小明")

        # Apple sends neither the name nor (sometimes) the email again.
        second = self._apple_login(
            device_key=device_key,
            identity_token=_identity_token(email=None),
        )
        self.assertEqual(second.account_id, first.account_id)
        self.assertEqual(second.display_name, "王小明")

        principal = authenticate_token(self.settings, second.token)
        assert principal is not None
        identities = account_payload(self.settings, principal)["identities"]
        self.assertEqual(
            [(row["provider"], row["display_name"], row["email"]) for row in identities],
            [("apple", "王小明", "relay@privaterelay.appleid.com")],
        )

    def test_without_apple_keys_sign_in_works_but_no_token_is_kept(self) -> None:
        fake = self._use_fake_apple(_FakeApple())
        self._apple_login()
        self.assertEqual(fake.calls, [])
        self.assertEqual(self._count("SELECT COUNT(*) FROM account_apple_tokens"), 0)

    def test_refresh_token_is_stored_and_replaced_on_the_next_sign_in(self) -> None:
        settings = _settings(self.db_path, revocation=True)
        fake = self._use_fake_apple(_FakeApple())
        self._apple_login(settings)
        self._apple_login(settings)

        with get_connection(self.app_db_path) as connection:
            rows = connection.execute(
                "SELECT provider_user_id, client_id, refresh_token FROM account_apple_tokens"
            ).fetchall()
        self.assertEqual([tuple(row) for row in rows], [("apple-user", BUNDLE_ID, "refresh-2")])
        # A new sign-in must not revoke the old token: that ends the whole
        # authorization for the app.
        self.assertEqual(fake.revoked_tokens(), [])
        exchange = fake.calls[0][1]
        self.assertEqual(exchange["grant_type"], "authorization_code")
        self.assertEqual(exchange["code"], "auth-code")
        secret = jwt.decode(
            exchange["client_secret"],
            serialization.load_pem_private_key(EC_KEY_PEM.encode(), password=None).public_key(),
            algorithms=["ES256"],
            audience=apple_auth.APPLE_ISSUER,
        )
        self.assertEqual((secret["iss"], secret["sub"]), ("TEAMID1234", BUNDLE_ID))
        self.assertEqual(jwt.get_unverified_header(exchange["client_secret"])["kid"], "KEYID12345")

    def test_a_code_issued_to_someone_else_is_not_stored(self) -> None:
        settings = _settings(self.db_path, revocation=True)
        self._use_fake_apple(_FakeApple(sub="someone-else"))
        result = self._apple_login(settings)
        self.assertIsNotNone(authenticate_token(settings, result.token))
        self.assertEqual(self._count("SELECT COUNT(*) FROM account_apple_tokens"), 0)

    def test_invalid_identity_token_fails_with_the_status_from_verification(self) -> None:
        with self.assertRaises(AuthError) as caught:
            self._apple_login(raw_nonce="not the nonce")
        self.assertEqual(caught.exception.status_code, 401)
        self.assertEqual(self._count("SELECT COUNT(*) FROM accounts"), 0)

    def test_linking_apple_to_a_google_account(self) -> None:
        google = _upsert_login(
            self.settings,
            identity=OAuthIdentity("google", "google-user", "g@example.test", "G", None),
            device_key=str(uuid4()),
            redirect_uri="yabus://auth-callback",
        )
        result = link_apple_identity(
            self.settings,
            target_account_id=google.account_id,
            identity_token=_identity_token(),
            raw_nonce=RAW_NONCE,
            authorization_code="",
        )
        self.assertEqual(result.status, "linked")
        principal = authenticate_token(self.settings, google.token)
        assert principal is not None
        providers = {row["provider"] for row in account_payload(self.settings, principal)["identities"]}
        self.assertEqual(providers, {"google", "apple"})


class AccountDeletionTests(_Case):
    def test_deleting_removes_every_row_and_revokes_the_apple_token(self) -> None:
        settings = _settings(self.db_path, revocation=True)
        fake = self._use_fake_apple(_FakeApple())
        login = self._apple_login(settings, display_name="Apple User")
        self._seed_account_data(login.account_id)
        principal = authenticate_token(settings, login.token)
        assert principal is not None

        delete_account(settings, principal)
        # Deletion only queues the token; revoking is a separate step.
        self.assertEqual(fake.revoked_tokens(), [])
        self.assertEqual(process_apple_token_revocations(settings), 1)

        self.assertEqual(fake.revoked_tokens(), ["refresh-1"])
        for table in (
            "accounts",
            "account_oauth_identities",
            "account_devices",
            "account_device_tokens",
            "account_apple_tokens",
            "account_sync_documents",
            "feedbacks",
            "apple_token_revocations",
        ):
            with self.subTest(table):
                self.assertEqual(self._count(f"SELECT COUNT(*) FROM {table}"), 0)
        self.assertIsNone(authenticate_token(settings, login.token))

        # The same Apple ID can sign up again afterwards.
        again = self._apple_login(settings)
        self.assertNotEqual(again.account_id, login.account_id)

    def test_failed_revocation_stays_queued_for_the_next_attempt(self) -> None:
        settings = _settings(self.db_path, revocation=True)
        fake = self._use_fake_apple(_FakeApple(revoke_status=503))
        login = self._apple_login(settings)
        principal = authenticate_token(settings, login.token)
        assert principal is not None

        delete_account(settings, principal)
        self.assertEqual(self._count("SELECT COUNT(*) FROM accounts"), 0)
        self.assertEqual(process_apple_token_revocations(settings), 0)
        self.assertEqual(
            self._count("SELECT attempts FROM apple_token_revocations WHERE refresh_token = 'refresh-1'"),
            1,
        )

        fake.revoke_status = 200
        self.assertEqual(process_apple_token_revocations(settings), 1)
        self.assertEqual(self._count("SELECT COUNT(*) FROM apple_token_revocations"), 0)

    def test_already_revoked_tokens_count_as_done(self) -> None:
        settings = _settings(self.db_path, revocation=True)
        fake = self._use_fake_apple(_FakeApple(revoke_status=400, revoke_error="invalid_grant"))
        login = self._apple_login(settings)
        principal = authenticate_token(settings, login.token)
        assert principal is not None
        delete_account(settings, principal)
        self.assertEqual(process_apple_token_revocations(settings), 1)
        self.assertEqual(fake.revoked_tokens(), ["refresh-1"])
        self.assertEqual(self._count("SELECT COUNT(*) FROM apple_token_revocations"), 0)

    def test_merging_away_an_account_revokes_its_remaining_apple_sign_in(self) -> None:
        settings = _settings(self.db_path, revocation=True)
        fake = self._use_fake_apple(_FakeApple())
        target = _upsert_login(
            settings,
            identity=OAuthIdentity("google", "google-user", None, None, None),
            device_key=str(uuid4()),
            redirect_uri="yabus://auth-callback",
        )
        source = self._apple_login(settings)
        _upsert_login(
            settings,
            identity=OAuthIdentity("discord", "discord-user", None, None, None),
            device_key=str(uuid4()),
            redirect_uri="yabus://auth-callback",
        )
        # Put the Discord identity on the Apple account, then link Discord
        # to the Google account: the Apple account is merged away.
        with get_connection(self.app_db_path) as connection:
            connection.execute(
                "UPDATE account_oauth_identities SET account_id = ? WHERE provider = 'discord'",
                (source.account_id,),
            )
            connection.commit()
        pending = link_oauth_identity(
            settings,
            target_account_id=target.account_id,
            identity=OAuthIdentity("discord", "discord-user", None, None, None),
            redirect_uri="",
        )
        assert pending.merge_token is not None
        request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=settings)))
        principal = authenticate_token(settings, target.token)
        tasks = BackgroundTasks()
        with mock.patch.object(auth_api, "get_request_principal", return_value=principal):
            auth_api.auth_link_confirm(
                request,
                auth_api.AccountMergeConfirmRequest(merge_token=pending.merge_token),
                tasks,
            )
        self.assertEqual(fake.revoked_tokens(), [])
        for task in tasks.tasks:
            task.func(*task.args, **task.kwargs)
        self.assertEqual(fake.revoked_tokens(), ["refresh-1"])
        self.assertEqual(self._count("SELECT COUNT(*) FROM account_apple_tokens"), 0)

    def test_delete_endpoint_requires_a_signed_in_user(self) -> None:
        request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(settings=self.settings)),
            headers={},
            state=SimpleNamespace(),
        )
        with mock.patch.object(auth_api, "get_request_principal", return_value=None):
            with self.assertRaises(HTTPException) as caught:
                auth_api.auth_delete_account(request, BackgroundTasks())
        self.assertEqual(caught.exception.status_code, 401)

        login = self._apple_login()
        principal = authenticate_token(self.settings, login.token)
        tasks = BackgroundTasks()
        with mock.patch.object(auth_api, "get_request_principal", return_value=principal):
            self.assertEqual(auth_api.auth_delete_account(request, tasks), {"ok": True})
            with self.assertRaises(HTTPException) as caught:
                auth_api.auth_delete_account(request, BackgroundTasks())
        self.assertEqual(caught.exception.status_code, 401)
        # Apple revocation runs after the response is sent.
        self.assertEqual(
            [task.func for task in tasks.tasks], [auth_api.process_apple_token_revocations]
        )


def _notification(
    events: object,
    *,
    aud: str = BUNDLE_ID,
    iss: str = apple_auth.APPLE_ISSUER + "/",
    key: rsa.RSAPrivateKey = RSA_KEY,
) -> str:
    claims: dict[str, object] = {"iss": iss, "aud": aud, "iat": int(time.time()), "jti": "jti"}
    if events is not None:
        # Apple sends the events claim as a JSON string.
        claims["events"] = events if isinstance(events, dict) else json.dumps(events)
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": "test-kid"})


def _event(event_type: str, sub: str = "apple-user") -> dict[str, object]:
    return {"type": event_type, "sub": sub, "event_time": int(time.time())}


class AppleNotificationTests(_Case):
    def _notify(self, payload: str, settings: Settings | None = None) -> dict[str, object]:
        request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(settings=settings or self.settings))
        )
        return auth_api.apple_notifications(
            request, auth_api.AppleNotificationRequest(payload=payload)
        )

    def test_consent_revoked_signs_out_and_keeps_the_account(self) -> None:
        settings = _settings(self.db_path, revocation=True)
        fake = self._use_fake_apple(_FakeApple())
        login = self._apple_login(settings)
        self.assertEqual(self._count("SELECT COUNT(*) FROM account_apple_tokens"), 1)

        self.assertEqual(self._notify(_notification(_event("consent-revoked")), settings), {"ok": True})

        self.assertIsNone(authenticate_token(settings, login.token))
        self.assertEqual(self._count("SELECT COUNT(*) FROM accounts"), 1)
        # Apple already ended the authorization: drop the token, revoke nothing.
        self.assertEqual(self._count("SELECT COUNT(*) FROM account_apple_tokens"), 0)
        self.assertEqual(self._count("SELECT COUNT(*) FROM apple_token_revocations"), 0)
        self.assertEqual(fake.revoked_tokens(), [])
        # Signing in with Apple again returns to the same account.
        self.assertEqual(self._apple_login(settings).account_id, login.account_id)

    def test_deleted_apple_id_deletes_an_account_it_was_the_only_sign_in_for(self) -> None:
        settings = _settings(self.db_path, revocation=True)
        fake = self._use_fake_apple(_FakeApple())
        login = self._apple_login(settings)
        self._seed_account_data(login.account_id)

        # Apple has been seen sending "account-deleted" and redelivering it.
        for _ in range(2):
            self.assertEqual(self._notify(_notification(_event("account-deleted")), settings), {"ok": True})

        for table in (
            "accounts",
            "account_oauth_identities",
            "account_device_tokens",
            "account_apple_tokens",
            "account_sync_documents",
            "feedbacks",
            "apple_token_revocations",
        ):
            with self.subTest(table):
                self.assertEqual(self._count(f"SELECT COUNT(*) FROM {table}"), 0)
        self.assertEqual(fake.revoked_tokens(), [])

    def test_deleted_apple_id_keeps_an_account_that_still_has_google(self) -> None:
        google = _upsert_login(
            self.settings,
            identity=OAuthIdentity("google", "google-user", None, None, None),
            device_key=str(uuid4()),
            redirect_uri="yabus://auth-callback",
        )
        link_apple_identity(
            self.settings,
            target_account_id=google.account_id,
            identity_token=_identity_token(),
            raw_nonce=RAW_NONCE,
            authorization_code="",
        )

        self._notify(_notification(_event("account-delete")))

        principal = authenticate_token(self.settings, google.token)
        assert principal is not None
        identities = account_payload(self.settings, principal)["identities"]
        self.assertEqual([row["provider"] for row in identities], ["google"])

    def test_email_relay_events_and_both_issuer_spellings_are_accepted(self) -> None:
        login = self._apple_login()
        for iss in (apple_auth.APPLE_ISSUER, apple_auth.APPLE_ISSUER + "/"):
            with self.subTest(iss):
                # The events claim may also arrive as an object.
                self._notify(_notification({"type": "email-disabled", "sub": "apple-user"}, iss=iss))
        self.assertIsNotNone(authenticate_token(self.settings, login.token))

    def test_rejects_notifications_not_from_apple_for_this_app(self) -> None:
        login = self._apple_login()
        other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        cases = {
            "audience": (_notification([_event("account-delete")], aud="com.example.other"), 401),
            "issuer": (_notification([_event("account-delete")], iss="https://example.test"), 401),
            "signature": (_notification([_event("account-delete")], key=other_key), 401),
            "no events": (_notification(None), 401),
            "event without subject": (_notification({"type": "account-delete"}), 400),
            "not a JWT": ("not-a-jwt", 401),
        }
        for name, (payload, status) in cases.items():
            with self.subTest(name), self.assertRaises(HTTPException) as caught:
                self._notify(payload)
            self.assertEqual(caught.exception.status_code, status)
        self.assertIsNotNone(authenticate_token(self.settings, login.token))


class ProviderCheckMigrationTests(unittest.TestCase):
    def test_tables_from_before_apple_are_rebuilt_with_their_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            app_db = Path(temp) / "app.db"
            legacy_schema = APP_SCHEMA_SQL.replace(
                "CHECK (provider IN ('discord', 'google', 'apple'))",
                "CHECK (provider IN ('discord', 'google'))",
            )
            self.assertNotEqual(legacy_schema, APP_SCHEMA_SQL)
            with get_connection(app_db) as connection:
                connection.executescript(legacy_schema)
                connection.execute(
                    "INSERT INTO accounts (id, role, created_at, updated_at) VALUES (1, 'user', 0, 0)"
                )
                connection.execute(
                    """
                    INSERT INTO account_oauth_identities
                        (provider, provider_user_id, account_id, created_at, updated_at)
                    VALUES ('google', 'g', 1, 0, 0)
                    """
                )
                connection.execute(
                    "INSERT INTO auth_oauth_states VALUES ('s','google','web','/account','d',0,100,NULL)"
                )
                connection.execute("INSERT INTO auth_link_state_contexts VALUES ('s',1,0,100)")
                connection.commit()

            init_app_db(app_db)
            init_app_db(app_db)  # a second start is a no-op

            with get_connection(app_db) as connection:
                connection.execute(
                    """
                    INSERT INTO account_oauth_identities
                        (provider, provider_user_id, account_id, created_at, updated_at)
                    VALUES ('apple', 'a', 1, 0, 0)
                    """
                )
                connection.execute(
                    """
                    INSERT INTO auth_pending_account_merges
                        (token_hash, target_account_id, source_account_id, provider,
                         provider_user_id, created_at, expires_at)
                    VALUES ('h', 1, 1, 'apple', 'a', 0, 0)
                    """
                )
                indexes = {
                    row["name"]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'index'"
                    ).fetchall()
                }
                self.assertIn("idx_account_oauth_identities_account", indexes)
                self.assertIn("idx_auth_pending_account_merges_target", indexes)
                self.assertIn("idx_auth_oauth_states_expires_at", indexes)
                self.assertEqual(connection.execute(
                    "SELECT target_account_id FROM auth_link_state_contexts WHERE state_hash='s'"
                ).fetchone()[0], 1)
                connection.execute(
                    "INSERT INTO auth_oauth_states VALUES ('a','apple','web','/auth','d',0,100,NULL)"
                )
                connection.execute("DELETE FROM auth_oauth_states WHERE state_hash='s'")
                self.assertEqual(connection.execute(
                    "SELECT count(*) FROM auth_link_state_contexts"
                ).fetchone()[0], 0)
                self.assertEqual(connection.execute("PRAGMA foreign_key_check").fetchall(), [])
                # Foreign keys still cascade from accounts.
                connection.execute("DELETE FROM accounts WHERE id = 1")
                remaining = connection.execute(
                    "SELECT COUNT(*) FROM account_oauth_identities"
                ).fetchone()[0]
                leftovers = connection.execute(
                    "SELECT name FROM sqlite_master WHERE name LIKE '%provider_rebuild%'"
                ).fetchall()
            self.assertEqual(remaining, 0)
            self.assertEqual(leftovers, [])


if __name__ == "__main__":
    unittest.main()
