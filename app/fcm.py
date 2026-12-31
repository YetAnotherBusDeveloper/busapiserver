"""Shared HTTP v1 transport. Never return provider text, tokens or exception details."""

from __future__ import annotations

import json
import random
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import requests

from app.apns import apns_configured
from app.config import Settings
from app.push_registry import invalidate

_FCM_SCOPE = "https://www.googleapis.com/auth/firebase.messaging"
_lock = threading.Lock()
_http = threading.local()
_cached: tuple[Settings, str, float] | None = None
_CODES = {
    "UNREGISTERED",
    "NOT_FOUND",
    "PERMISSION_DENIED",
    "INVALID_ARGUMENT",
    "UNAUTHENTICATED",
    "RESOURCE_EXHAUSTED",
    "SENDER_ID_MISMATCH",
    "QUOTA_EXCEEDED",
    "THIRD_PARTY_AUTH_ERROR",
    "APNS_AUTH_ERROR",
    "INTERNAL",
    "UNAVAILABLE",
    "UNSPECIFIED_ERROR",
}


def _refresh(settings: Settings) -> tuple[str, float] | None:
    info = _load_service_account_info(settings)
    if not info:
        return None
    from google.auth.transport.requests import Request
    from google.oauth2 import service_account

    credentials = service_account.Credentials.from_service_account_info(info, scopes=[_FCM_SCOPE])
    transport = Request()

    def bounded_request(*args, **kwargs):
        kwargs["timeout"] = 10
        return transport(*args, **kwargs)

    credentials.refresh(bounded_request)
    if not credentials.token or not credentials.expiry:
        return None
    expiry = credentials.expiry.replace(tzinfo=timezone.utc).timestamp()
    return credentials.token, expiry


def access_token(settings: Settings, *, rejected: str | None = None) -> str | None:
    """Single-flight refresh, including simultaneous 401s for the same old token."""
    global _cached
    with _lock:
        if _cached and _cached[0] is settings and _cached[1] != rejected and time.time() < _cached[2] - 120:
            return _cached[1]
        _cached = None
        try:
            pair = _refresh(settings)
        except Exception:  # noqa: BLE001 - OAuth exceptions can contain credentials.
            # Includes file, parsing and OAuth errors. No raw exception logging.
            return None
        if not pair:
            return None
        _cached = (settings, *pair)
        return pair[0]


def error_code(response: requests.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        payload = None
    error = payload.get("error") if isinstance(payload, dict) else None
    if isinstance(error, dict):
        details = error.get("details")
        for detail in details if isinstance(details, list) else []:
            if (
                isinstance(detail, dict)
                and detail.get("@type") == "type.googleapis.com/google.firebase.fcm.v1.FcmError"
            ):
                code = detail.get("errorCode")
                if isinstance(code, str) and code in _CODES:
                    return code
        status = error.get("status")
        if isinstance(status, str) and status in _CODES:
            return status
    return f"HTTP_{response.status_code}"


def _retry_after(response: requests.Response) -> float:
    value = response.headers.get("Retry-After")
    if not isinstance(value, str):
        return 0
    try:
        if value.isdigit():
            return float(value)
        return max(0, parsedate_to_datetime(value).timestamp() - time.time())
    except (ValueError, TypeError, OverflowError):
        return 0


def send_one(settings: Settings, bearer: str, message: dict) -> tuple[str | None, float | None]:
    """Return (safe error code, retry delay). An accepted message isn't a device ACK."""
    try:
        # One session per worker, never shared concurrently. Reuse TLS
        # connections for broadcasts without putting tokens in URLs.
        response = getattr(_http, "session", requests).post(
            f"https://fcm.googleapis.com/v1/projects/{settings.fcm_project_id}/messages:send",
            headers={"Authorization": f"Bearer {bearer}"},
            json={"message": message},
            timeout=(4, 10),
            allow_redirects=False,
        )
    except requests.ConnectTimeout:
        return "CONNECT_TIMEOUT", 10
    except requests.RequestException:
        # Ambiguous (including read timeout): a retry could show two alerts.
        return "TRANSPORT_ERROR", None
    if 200 <= response.status_code < 300:
        return None, None
    code = error_code(response)
    if code == "UNREGISTERED" and response.status_code != 404:
        # Inconsistent upstream or proxy error: never destroy a registration.
        code = f"HTTP_{response.status_code}"
    if response.status_code == 401 and code in {"UNAUTHENTICATED", "HTTP_401"}:
        return "UNAUTHENTICATED", None
    if response.status_code in {429, 500, 502, 503, 504}:
        delay = 60 if response.status_code == 429 else 10
        return code, max(delay, _retry_after(response))
    return code, None


def deliver(
    settings: Settings,
    entries: list[dict],
    build: Callable[[dict, int], dict | None],
    *,
    expires_at: int,
    authorize: Callable | None = None,
    send: Callable | None = None,
) -> dict[str, Any]:
    """Background fan-out. Retry only known rejections, with a fresh TTL and registration check."""
    result: dict[str, Any] = {"attempted": True, "sent": 0, "failed": 0, "invalidated": 0, "skipped": True}
    if not entries:
        return {**result, "reason": "No matching FCM devices."}
    if expires_at <= time.time():
        return {**result, "reason": "Expired."}
    authorize = authorize or access_token
    send = send or send_one
    initial = authorize(settings)
    if initial is None:
        return {**result, "failed": len(entries), "reason": "FCM authorization unavailable."}

    def attempt(entry: dict) -> tuple[str | None, bool]:
        nonlocal initial
        try:
            bearer = initial
            for index in range(2):
                ttl = min(2419200, expires_at - int(time.time()))
                if ttl <= 0:
                    return "EXPIRED", False
                message = build(entry, ttl)
                if not message:
                    return "SUPERSEDED", False
                code, delay = send(settings, bearer, message)
                if code == "UNREGISTERED":
                    return code, invalidate(settings.app_db_path, entry)
                if index or not code:
                    return code, False
                if code == "UNAUTHENTICATED":
                    bearer = authorize(settings, rejected=bearer)
                    if not bearer:
                        return code, False
                    initial = bearer
                elif delay is not None and delay <= 60 and time.time() + delay < expires_at:
                    time.sleep(delay + random.uniform(0, 1))
                else:
                    return code, False
        except Exception:  # noqa: BLE001 - isolate provider failures without exposing secrets.
            # One bad payload, transport or concurrent write must not abort a broadcast.
            return "DELIVERY_ERROR", False
        return "DELIVERY_ERROR", False

    result["skipped"] = False
    errors = []
    with ExitStack() as resources:
        start_lock = threading.Lock()

        def start_worker() -> None:
            with start_lock:
                _http.session = resources.enter_context(requests.Session())

        pool = ThreadPoolExecutor(
            max_workers=min(8, len(entries)), thread_name_prefix="fcm", initializer=start_worker
        )
        # Close worker sessions only after the executor has joined every task.
        with pool:
            for start in range(0, len(entries), 128):
                batch = entries[start : start + 128]
                for entry, (code, invalid) in zip(batch, pool.map(attempt, batch)):
                    result["failed" if code else "sent"] += 1
                    result["invalidated"] += int(invalid)
                    if code and len(errors) < 10:
                        errors.append({"platform": entry["platform"], "code": code})
    if errors:
        result["errors"] = errors
    return result


def announcement_push_public_config(settings: Settings) -> dict[str, Any]:
    web = {
        "apiKey": settings.fcm_web_api_key,
        "authDomain": settings.fcm_web_auth_domain,
        "projectId": settings.fcm_project_id,
        "storageBucket": settings.fcm_web_storage_bucket,
        "messagingSenderId": settings.fcm_web_messaging_sender_id,
        "appId": settings.fcm_web_app_id,
        "measurementId": settings.fcm_web_measurement_id,
        "vapidKey": settings.fcm_web_vapid_key,
    }
    fcm_enabled = has_credentials(settings)
    apns_enabled = apns_configured(settings)
    return {
        "enabled": fcm_enabled or apns_enabled,
        "fcm_enabled": fcm_enabled,
        "apns_enabled": apns_enabled,
        "ios_fcm_enrollment": fcm_enabled and settings.fcm_ios_enrollment_enabled,
        "app_base_url": settings.app_public_base_url,
        "project_id": settings.fcm_project_id,
        "web_enabled": _web_push_is_configured(settings),
        "web": web,
    }


def _load_service_account_info(settings: Settings) -> dict[str, Any] | None:
    raw_json = settings.fcm_service_account_json
    if raw_json and raw_json.strip():
        try:
            info = json.loads(raw_json)
        except json.JSONDecodeError:
            return None
        return _normalize_service_account_info(info)

    raw_path = (settings.fcm_service_account_json_path or "").strip()
    if not raw_path:
        return None
    path = Path(raw_path)
    if not path.exists():
        return None
    try:
        info = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return _normalize_service_account_info(info)


def _normalize_service_account_info(info: Any) -> dict[str, Any] | None:
    if not isinstance(info, dict):
        return None
    normalized = dict(info)
    private_key = normalized.get("private_key")
    if isinstance(private_key, str):
        normalized["private_key"] = private_key.replace("\\n", "\n")
    return normalized


def has_credentials(settings: Settings) -> bool:
    if settings.fcm_service_account_json and settings.fcm_service_account_json.strip():
        return True
    raw_path = (settings.fcm_service_account_json_path or "").strip()
    return bool(raw_path and Path(raw_path).exists())


def _web_push_is_configured(settings: Settings) -> bool:
    return all(
        (
            settings.fcm_web_api_key,
            settings.fcm_web_auth_domain,
            settings.fcm_project_id,
            settings.fcm_web_storage_bucket,
            settings.fcm_web_messaging_sender_id,
            settings.fcm_web_app_id,
            settings.fcm_web_vapid_key,
        )
    )
