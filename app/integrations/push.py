"""FCM to one account's own devices (``account_device_push``).

Reuses the service-account handling of :mod:`app.fcm` (announcements). Every
message carries both a ``notification`` (so Android shows it while the app is
in the background, and tapping it is a user interaction -- the one thing that
may start a location foreground service from the background on Android 14+)
and ``data`` with ``type`` / ``link`` for the app to route the tap.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

import requests

from app import fcm
from app.config import Settings
from app.db import get_connection
from app.logging_utils import get_logger

LOGGER = get_logger("integrations.push")

PUSH_PLATFORMS = ("android", "web")


@dataclass(frozen=True)
class PushResult:
    sent: int
    failed: int
    skipped_reason: str | None = None

    @property
    def status(self) -> str:
        if self.sent:
            return "sent"
        if self.skipped_reason:
            return f"skipped:{self.skipped_reason}"
        return "failed"


def _http_send(settings: Settings, access_token: str, message: dict[str, Any]) -> tuple[bool, str, str]:
    endpoint = f"https://fcm.googleapis.com/v1/projects/{settings.fcm_project_id}/messages:send"
    try:
        response = requests.post(
            endpoint,
            headers={
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/json; charset=utf-8",
            },
            json={"message": message},
            timeout=15,
        )
    except requests.RequestException as exc:
        return False, "", str(exc)
    if response.ok:
        return True, "", ""
    code, text = fcm._extract_fcm_error(response)
    return False, code, text


def _default_access_token(settings: Settings) -> tuple[str | None, str | None]:
    if not fcm._has_service_account_credentials(settings):
        return None, "not_configured"
    return fcm._build_access_token(settings)


# Replaceable in tests: (settings) -> (token|None, error|None) and
# (settings, access_token, message) -> (ok, error_code, error_message).
ACCESS_TOKEN_PROVIDER: Callable[[Settings], tuple[str | None, str | None]] = _default_access_token
SENDER: Callable[[Settings, str, dict[str, Any]], tuple[bool, str, str]] = _http_send


def build_message(
    settings: Settings,
    *,
    token: str,
    platform: str,
    kind: str,
    title: str,
    body: str,
    link_path: str,
    data: dict[str, str],
    collapse_key: str,
    ttl_seconds: int,
) -> dict[str, Any]:
    link = f"{settings.app_public_base_url}/{link_path.lstrip('/')}"
    payload = {"type": kind, "title": title, "body": body, "link": link_path, **data}
    message: dict[str, Any] = {"token": token, "data": {k: f"{v}" for k, v in payload.items()}}
    if platform == "android":
        message["notification"] = {"title": title, "body": body}
        message["android"] = {
            "priority": "high",
            "ttl": f"{max(1, ttl_seconds)}s",
            "collapse_key": collapse_key[:100],
            "notification": {
                "click_action": "FLUTTER_NOTIFICATION_CLICK",
                "tag": collapse_key[:100],
                "channel_id": "yabus_remote",
            },
        }
    else:
        message["webpush"] = {
            "headers": {"Urgency": "high", "TTL": str(max(1, ttl_seconds))},
            "fcm_options": {"link": link},
            "notification": {
                "title": title,
                "body": body,
                "tag": collapse_key[:100],
                "icon": f"{settings.app_public_base_url}/icons/Icon-192.png",
                "data": {"link": link, "type": kind},
            },
        }
    return message


def device_push_entries(
    settings: Settings, *, account_id: int, device_ids: list[int] | None = None
) -> list[dict[str, Any]]:
    query = """
        SELECT p.device_id, p.token, p.platform
        FROM account_device_push p
        JOIN account_devices d ON d.id = p.device_id AND d.account_id = p.account_id
        JOIN account_device_tokens t ON t.device_id = d.id AND t.revoked_at IS NULL
        WHERE p.account_id = ?
    """
    params: list[Any] = [account_id]
    if device_ids:
        query += f" AND p.device_id IN ({','.join('?' for _ in device_ids)})"
        params.extend(device_ids)
    with get_connection(settings.app_db_path) as connection:
        rows = connection.execute(query, params).fetchall()
    return [
        {"device_id": int(row["device_id"]), "token": row["token"], "platform": row["platform"]}
        for row in rows
        if row["platform"] in PUSH_PLATFORMS
    ]


def send_to_devices(
    settings: Settings,
    *,
    account_id: int,
    device_ids: list[int] | None,
    kind: str,
    title: str,
    body: str,
    link_path: str,
    data: dict[str, str],
    collapse_key: str,
    ttl_seconds: int,
) -> PushResult:
    entries = device_push_entries(settings, account_id=account_id, device_ids=device_ids)
    if not entries:
        return PushResult(sent=0, failed=0, skipped_reason="no_push_device")
    access_token, _ = ACCESS_TOKEN_PROVIDER(settings)
    if access_token is None:
        LOGGER.warning("account push skipped: FCM access token unavailable")
        return PushResult(sent=0, failed=0, skipped_reason="push_not_configured")

    sent = failed = 0
    invalid: list[tuple[int, int, str]] = []
    for entry in entries:
        message = build_message(
            settings,
            token=entry["token"],
            platform=entry["platform"],
            kind=kind,
            title=title,
            body=body,
            link_path=link_path,
            data=data,
            collapse_key=collapse_key,
            ttl_seconds=ttl_seconds,
        )
        try:
            ok, code, _ = SENDER(settings, access_token, message)
        except Exception as exc:
            # Do not expose raw transport errors or stop delivery to other devices.
            LOGGER.warning("account push failed device=%s error=%s", entry["device_id"], type(exc).__name__)
            failed += 1
            continue
        if ok:
            sent += 1
            continue
        failed += 1
        LOGGER.warning("account push failed device=%s code=%s", entry["device_id"], code or "unknown")
        if code in {"UNREGISTERED", "NOT_FOUND"}:
            invalid.append((account_id, entry["device_id"], entry["token"]))
    if invalid:
        # The app may have rotated the token while the FCM request was in flight.
        with get_connection(settings.app_db_path) as connection:
            connection.executemany(
                "DELETE FROM account_device_push WHERE account_id = ? AND device_id = ? AND token = ?",
                invalid,
            )
            connection.commit()
    return PushResult(sent=sent, failed=failed)
