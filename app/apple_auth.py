"""Sign in with Apple: identity tokens, token revocation and Apple's
server-to-server notifications.

Native sign-in only needs Apple's public keys. Web sign-in requires a Services
ID and the team/key configuration for the server-side authorization code exchange.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import json
import logging
import threading
import time
from typing import Any

import jwt
import requests

from app.config import Settings


APPLE_ISSUER = "https://appleid.apple.com"
# Apple's examples for server-to-server notifications show the issuer with a
# trailing slash; accept both spellings there.
APPLE_NOTIFICATION_ISSUERS = (APPLE_ISSUER, APPLE_ISSUER + "/")
APPLE_KEYS_URL = "https://appleid.apple.com/auth/keys"
APPLE_AUTHORIZE_URL = "https://appleid.apple.com/auth/authorize"
APPLE_TOKEN_URL = "https://appleid.apple.com/auth/token"
APPLE_REVOKE_URL = "https://appleid.apple.com/auth/revoke"
APPLE_REQUEST_TIMEOUT_SECONDS = 10
# Apple accepts client secrets valid for up to six months; one hour keeps a
# leaked secret short-lived and is cached, so it costs one signature an hour.
CLIENT_SECRET_TTL_SECONDS = 3600
CLIENT_SECRET_REFRESH_MARGIN_SECONDS = 300

logger = logging.getLogger(__name__)


class AppleAuthError(Exception):
    def __init__(self, message: str, *, status_code: int = 401) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


@dataclass(frozen=True)
class AppleIdentity:
    subject: str
    client_id: str
    email: str | None


@dataclass(frozen=True)
class AppleNotificationEvent:
    type: str
    subject: str


_jwks_client_lock = threading.Lock()
_jwks_client: jwt.PyJWKClient | None = None
_client_secret_lock = threading.Lock()
_client_secret_cache: dict[tuple[str, str, str], tuple[str, int]] = {}


def _get_jwks_client() -> jwt.PyJWKClient:
    global _jwks_client
    with _jwks_client_lock:
        if _jwks_client is None:
            _jwks_client = jwt.PyJWKClient(
                APPLE_KEYS_URL,
                cache_jwk_set=True,
                lifespan=3600,
                timeout=APPLE_REQUEST_TIMEOUT_SECONDS,
            )
        return _jwks_client


def hash_nonce(raw_nonce: str) -> str:
    """The app sends Apple the SHA-256 of the nonce and the server the raw one."""
    return hashlib.sha256(raw_nonce.encode("utf-8")).hexdigest()


def allowed_client_ids(settings: Settings) -> tuple[str, ...]:
    return tuple(
        client_id.strip()
        for client_id in settings.apple_sign_in_client_ids
        if client_id.strip()
    )


def verify_identity_token(
    settings: Settings,
    *,
    identity_token: str,
    raw_nonce: str,
) -> AppleIdentity:
    return _verify_identity_token(identity_token, raw_nonce, allowed_client_ids(settings))


def _verify_identity_token(
    identity_token: str, raw_nonce: str, client_ids: tuple[str, ...]
) -> AppleIdentity:
    if not client_ids:
        raise AppleAuthError("Sign in with Apple is not configured.", status_code=500)
    token = identity_token.strip()
    if not token:
        raise AppleAuthError("Missing Apple identity token.", status_code=400)
    if not raw_nonce.strip():
        raise AppleAuthError("Missing Sign in with Apple nonce.", status_code=400)

    signing_key = _signing_key(token, failure="Apple identity token verification failed.")
    try:
        claims = jwt.decode(
            token,
            signing_key,
            algorithms=["RS256"],
            audience=list(client_ids),
            issuer=APPLE_ISSUER,
            leeway=60,
            options={"require": ["iss", "aud", "exp", "iat", "sub", "nonce"]},
        )
    except jwt.InvalidTokenError as exc:
        raise AppleAuthError("Apple identity token verification failed.") from exc

    if claims["aud"] not in client_ids:
        raise AppleAuthError("Apple identity token audience did not match.")
    if not hmac.compare_digest(str(claims["nonce"]).encode(), hash_nonce(raw_nonce).encode()):
        raise AppleAuthError("Apple identity token nonce did not match.")
    subject = str(claims["sub"]).strip()
    if not subject:
        raise AppleAuthError("Apple identity token subject was missing.")
    email = str(claims.get("email") or "").strip() or None
    return AppleIdentity(subject=subject, client_id=str(claims["aud"]), email=email)


def _signing_key(token: str, *, failure: str) -> Any:
    try:
        return _get_jwks_client().get_signing_key_from_jwt(token).key
    except jwt.PyJWKClientConnectionError as exc:
        raise AppleAuthError("Could not reach Apple's signing keys.", status_code=502) from exc
    except (jwt.PyJWKClientError, jwt.InvalidTokenError) as exc:
        raise AppleAuthError(failure) from exc


def verify_notification(settings: Settings, *, payload: str) -> list[AppleNotificationEvent]:
    """Verify a server-to-server notification and return its events.

    Apple signs the notification with the same keys as identity tokens. The
    ``events`` claim usually arrives as a JSON string holding one event, but
    Apple's examples also show an object or a list, so all three are read.
    """
    client_ids = allowed_client_ids(settings)
    if settings.apple_sign_in_services_id:
        client_ids += (settings.apple_sign_in_services_id,)
    if not client_ids:
        raise AppleAuthError("Sign in with Apple is not configured.", status_code=500)
    token = payload.strip()
    if not token:
        raise AppleAuthError("Missing Apple notification payload.", status_code=400)

    signing_key = _signing_key(token, failure="Apple notification verification failed.")
    try:
        claims = jwt.decode(
            token,
            signing_key,
            algorithms=["RS256"],
            audience=list(client_ids),
            issuer=APPLE_NOTIFICATION_ISSUERS,
            leeway=60,
            options={"require": ["iss", "aud", "iat", "events"]},
        )
    except jwt.InvalidTokenError as exc:
        raise AppleAuthError("Apple notification verification failed.") from exc

    raw_events = claims["events"]
    if isinstance(raw_events, str):
        try:
            raw_events = json.loads(raw_events)
        except ValueError as exc:
            raise AppleAuthError("Apple notification events were not JSON.", status_code=400) from exc
    if isinstance(raw_events, dict):
        raw_events = [raw_events]
    if not isinstance(raw_events, list):
        raise AppleAuthError("Apple notification had no events.", status_code=400)

    events = []
    for raw_event in raw_events:
        if not isinstance(raw_event, dict):
            continue
        event_type = str(raw_event.get("type") or "").strip()
        subject = str(raw_event.get("sub") or "").strip()
        if event_type and subject:
            events.append(AppleNotificationEvent(type=event_type, subject=subject))
    if not events:
        raise AppleAuthError("Apple notification had no events.", status_code=400)
    return events


def revocation_configured(settings: Settings) -> bool:
    return bool(
        settings.apple_team_id
        and settings.apple_sign_in_key_id
        and settings.apple_sign_in_private_key
    )


def web_configured(settings: Settings) -> bool:
    return bool(
        settings.apple_sign_in_services_id
        and settings.apple_sign_in_services_id not in allowed_client_ids(settings)
        and settings.auth_public_base_url.startswith("https://")
        and revocation_configured(settings)
    )


def _client_secret(settings: Settings, client_id: str) -> str:
    assert settings.apple_team_id and settings.apple_sign_in_key_id
    assert settings.apple_sign_in_private_key
    cache_key = (settings.apple_team_id, settings.apple_sign_in_key_id, client_id)
    now = int(time.time())
    with _client_secret_lock:
        cached = _client_secret_cache.get(cache_key)
        if cached is not None and cached[1] - CLIENT_SECRET_REFRESH_MARGIN_SECONDS > now:
            return cached[0]
        expires_at = now + CLIENT_SECRET_TTL_SECONDS
        secret = jwt.encode(
            {
                "iss": settings.apple_team_id,
                "iat": now,
                "exp": expires_at,
                "aud": APPLE_ISSUER,
                "sub": client_id,
            },
            settings.apple_sign_in_private_key,
            algorithm="ES256",
            headers={"kid": settings.apple_sign_in_key_id},
        )
        _client_secret_cache[cache_key] = (secret, expires_at)
        return secret


def _json_body(response: requests.Response) -> dict[str, Any]:
    try:
        body = response.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _request_tokens(
    settings: Settings,
    *,
    client_id: str,
    code: str,
    redirect_uri: str | None = None,
) -> tuple[str, str]:
    try:
        secret = _client_secret(settings, client_id)
    except (jwt.PyJWTError, ValueError, TypeError) as exc:
        raise AppleAuthError("Could not sign the Apple client secret.", status_code=500) from exc
    try:
        response = requests.post(
            APPLE_TOKEN_URL,
            data={
                "client_id": client_id,
                "client_secret": secret,
                "code": code,
                "grant_type": "authorization_code",
                **({"redirect_uri": redirect_uri} if redirect_uri else {}),
            },
            headers={"Accept": "application/json"},
            timeout=APPLE_REQUEST_TIMEOUT_SECONDS,
            allow_redirects=False,
        )
    except requests.RequestException as exc:
        raise AppleAuthError(
            "Could not reach Apple to exchange the authorization code.", status_code=502
        ) from exc
    body = _json_body(response)
    if response.status_code != 200:
        raise AppleAuthError(
            f"Apple authorization code exchange failed ({response.status_code}).",
            status_code=502,
        )
    refresh_token = body.get("refresh_token")
    if not isinstance(refresh_token, str) or not refresh_token.strip():
        raise AppleAuthError("Apple token response had no refresh token.", status_code=502)
    return str(body.get("id_token") or ""), refresh_token.strip()


def exchange_web_code(
    settings: Settings, *, code: str, redirect_uri: str, raw_nonce: str
) -> tuple[AppleIdentity, str]:
    """Only the back-channel ID token, never posted profile data, identifies the user."""
    client_id = settings.apple_sign_in_services_id
    if not client_id or not web_configured(settings):
        raise AppleAuthError("Apple web sign-in is not configured.", status_code=503)
    token, refresh_token = _request_tokens(
        settings, client_id=client_id, code=code, redirect_uri=redirect_uri
    )
    return _verify_identity_token(token, raw_nonce, (client_id,)), refresh_token


def exchange_authorization_code(
    settings: Settings,
    *,
    identity: AppleIdentity,
    authorization_code: str,
) -> str | None:
    """Native sign-in can skip the exchange when no key or code is available."""
    code = authorization_code.strip()
    if not code or not revocation_configured(settings):
        return None
    token, refresh_token = _request_tokens(settings, client_id=identity.client_id, code=code)

    # The response came straight from Apple over TLS, so only the subject is
    # checked: a code issued to someone else must not be stored on this
    # identity, or deleting this account would revoke their sign-in.
    try:
        issued_claims = jwt.decode(
            token,
            options={"verify_signature": False},
        )
    except jwt.InvalidTokenError as exc:
        raise AppleAuthError("Apple token response had an invalid ID token.", status_code=502) from exc
    if str(issued_claims.get("sub") or "") != identity.subject:
        raise AppleAuthError("Apple authorization code belongs to another user.")
    return refresh_token


def revoke_refresh_token(settings: Settings, *, client_id: str, refresh_token: str) -> bool:
    """Ask Apple to revoke a refresh token. Returns True once it is gone."""
    if not revocation_configured(settings):
        return False
    try:
        response = requests.post(
            APPLE_REVOKE_URL,
            data={
                "client_id": client_id,
                "client_secret": _client_secret(settings, client_id),
                "token": refresh_token,
                "token_type_hint": "refresh_token",
            },
            headers={"Accept": "application/json"},
            timeout=APPLE_REQUEST_TIMEOUT_SECONDS,
        )
    except requests.RequestException:
        logger.warning("Apple token revocation request failed.", exc_info=True)
        return False
    if 200 <= response.status_code < 300:
        return True
    error = _json_body(response).get("error")
    if response.status_code == 400 and error == "invalid_grant":
        # Already revoked, expired, or revoked by the user in Settings.
        return True
    logger.warning(
        "Apple token revocation failed: status=%s error=%s",
        response.status_code,
        error,
    )
    return False
