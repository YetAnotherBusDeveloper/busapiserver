"""Send iOS announcement alerts directly to APNs, independently of FCM."""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import jwt
from cryptography.exceptions import UnsupportedAlgorithm

from app.config import Settings
from app.db import get_connection

_HOSTS = {
    "sandbox": "https://api.sandbox.push.apple.com",
    "production": "https://api.push.apple.com",
}
_MAX_PAYLOAD_BYTES = 4096
_token_lock = threading.Lock()
_cached_provider_token: tuple[Settings, int, str] | None = None


def register_apns_token(db_path: str | Path, *, token: str, environment: str) -> None:
    with get_connection(db_path) as connection:
        connection.execute(
            """
            INSERT INTO announcement_apns_tokens (token, environment, last_seen_ms)
            VALUES (?, ?, ?)
            ON CONFLICT(token, environment) DO UPDATE SET last_seen_ms = excluded.last_seen_ms
            """,
            (token, environment, time.time_ns() // 1_000_000),
        )
        connection.commit()


def apns_configured(settings: Settings) -> bool:
    return bool(
        settings.apns_topic
        and settings.apns_topic.isascii()
        and settings.apns_topic.isprintable()
        and settings.apple_team_id
        and settings.apple_sign_in_key_id
        and settings.apple_sign_in_private_key
    )


def _provider_token(settings: Settings) -> str:
    # Same key as Sign in with Apple, but NOT its OAuth client secret.
    global _cached_provider_token
    with _token_lock:
        now = int(time.time())
        cached = _cached_provider_token
        if cached and cached[0] is settings and 0 <= now - cached[1] < 45 * 60:
            return cached[2]
        token = jwt.encode(
            {"iss": settings.apple_team_id, "iat": now},
            settings.apple_sign_in_private_key,
            algorithm="ES256",
            headers={"kid": settings.apple_sign_in_key_id},
        )
        _cached_provider_token = (settings, now, token)
        return token


def _alert_payload(announcement: dict[str, Any]) -> bytes:
    alert = {
        "title": str(announcement.get("title") or "YABus"),
        "body": str(announcement.get("content") or ""),
    }
    payload = {
        "aps": {"alert": alert, "sound": "default"},
        "announcement_id": str(announcement["id"]),
    }
    # Count the actual JSON bytes, including escapes. Never truncate the ID
    # used to open the full announcement, or split a UTF-8 character.
    for field in ("body", "title"):
        while True:
            data = json.dumps(
                payload, ensure_ascii=False, separators=(",", ":")
            ).encode()
            if len(data) <= _MAX_PAYLOAD_BYTES:
                return data
            if not alert[field]:
                break
            length = len(alert[field]) // 2
            alert[field] = alert[field][:length] + "…" if length > 1 else ""
    raise ValueError("Announcement ID is too large for APNs.")


def send_apns_announcement(
    settings: Settings, announcement: dict[str, Any]
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "attempted": True,
        "sent": 0,
        "failed": 0,
        "invalidated": 0,
        "skipped": True,
    }
    if not apns_configured(settings):
        return {**result, "reason": "APNs credentials or topic are not configured."}
    with get_connection(settings.app_db_path) as connection:
        devices = connection.execute(
            "SELECT token, environment, last_seen_ms FROM announcement_apns_tokens"
        ).fetchall()
    if not devices:
        return {**result, "reason": "No registered iOS devices."}

    result["skipped"] = False
    try:
        data = _alert_payload(announcement)
        authorization = "bearer " + _provider_token(settings)
    except (ValueError, TypeError, jwt.PyJWTError, UnsupportedAlgorithm):
        return {
            **result,
            "failed": len(devices),
            "reason": "Cannot sign or encode APNs alert.",
        }

    headers = {
        "authorization": authorization,
        "apns-topic": settings.apns_topic,
        "apns-push-type": "alert",
        "apns-priority": "10",
        "content-type": "application/json",
    }
    if announcement.get("expire_at"):
        headers["apns-expiration"] = str(announcement["expire_at"])
    invalid = []
    errors = []
    # Reuse the HTTP/2 connections for the batch. Use the transport directly:
    # the high-level client's INFO log includes the device token in the URL.
    try:
        transport = httpx.HTTPTransport(http1=False, http2=True)
    except (ImportError, OSError):
        return {
            **result,
            "failed": len(devices),
            "reason": "APNs HTTP/2 transport unavailable.",
        }
    with transport:
        for device in devices:
            host = _HOSTS[device["environment"]]
            request = httpx.Request(
                "POST",
                f"{host}/3/device/{device['token']}",
                headers=headers,
                content=data,
                extensions={"timeout": httpx.Timeout(15).as_dict()},
            )
            try:
                response = transport.handle_request(request)
                response.read()
            except httpx.HTTPError:
                # Exception text may contain the device URL.
                code = "TransportError"
            else:
                if response.status_code == 200:
                    result["sent"] += 1
                    continue
                try:
                    error = response.json()
                except ValueError:
                    error = None
                if not isinstance(error, dict):
                    error = {}
                code = error.get("reason")
                if (
                    not isinstance(code, str)
                    or not code.isascii()
                    or not code.isalpha()
                ):
                    code = f"HTTP {response.status_code}"
                timestamp = error.get("timestamp")
                if (response.status_code == 400 and code == "BadDeviceToken") or (
                    response.status_code == 410
                    and (
                        not isinstance(timestamp, int)
                        or timestamp >= device["last_seen_ms"]
                    )
                ):
                    invalid.append(
                        (device["token"], device["environment"], device["last_seen_ms"])
                    )
            result["failed"] += 1
            if len(errors) < 10:
                errors.append({"platform": "ios", "code": code})

    if invalid:
        with get_connection(settings.app_db_path) as connection:
            # A concurrent registration supersedes the invalidation.
            result["invalidated"] = connection.executemany(
                """DELETE FROM announcement_apns_tokens
                   WHERE token = ? AND environment = ? AND last_seen_ms = ?""",
                invalid,
            ).rowcount
            connection.commit()
    if errors:
        result["errors"] = errors
        result["reason"] = "APNs: " + ", ".join(
            dict.fromkeys(e["code"] for e in errors)
        )
    return result
