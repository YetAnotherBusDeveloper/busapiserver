"""Resolve recipients from live account sessions; use the same FCM transport as broadcasts."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from app import fcm
from app.config import Settings
from app.db import get_connection
from app.push_payloads import build_message
from app.push_registry import PLATFORMS

from .common import loads_object
from .links import DISCORD_CLIENT_ID, SCOPE_TRIPS_WRITE, authorized_link
from .mcp_access import MCP_SOURCE, authorized_grant
from .scopes import SCOPE_NOTIFICATIONS_WRITE

# A route share opens a route screen; only an app that declared it can do so
# (older apps show the alert but a tap does nothing).
ROUTE_SHARE_KIND = "route_share"

# Existing in-process consumers (including yabus-discord-bot's ASGI contract
# suite) can inject a synchronous sender. Production always uses app.fcm.
ACCESS_TOKEN_PROVIDER: Callable | None = None
SENDER: Callable | None = None


@dataclass(frozen=True)
class PushResult:
    sent: int
    failed: int
    skipped_reason: str | None = None

    @property
    def status(self) -> str:
        if self.sent:
            return "sent"  # Provider acceptance only, never a device result.
        if self.skipped_reason:
            return f"skipped:{self.skipped_reason}"
        return "failed"


def device_push_entries(
    settings: Settings, *, account_id: int, device_ids: list[int] | None = None
) -> list[dict[str, Any]]:
    if device_ids == []:
        return []  # Only None means all devices.
    query = """
        SELECT p.device_id, p.token, p.platform, p.capabilities_json, p.token_id, p.target_kind,
               p.revision AS account_revision, a.revision AS announcement_revision
        FROM account_device_push p
        JOIN account_devices d ON d.id = p.device_id AND d.account_id = p.account_id
        JOIN account_device_tokens t ON t.device_id = d.id AND t.account_id=d.account_id
            AND t.id=p.token_id AND t.revoked_at IS NULL
        LEFT JOIN announcement_push_tokens a ON a.token=p.token
        WHERE p.account_id = ?
    """
    params = [account_id]
    if device_ids:
        query += f" AND p.device_id IN ({','.join('?' for _ in device_ids)})"
        params.extend(device_ids)
    with get_connection(settings.app_db_path) as connection:
        rows = connection.execute(query, params).fetchall()
    return [
        dict(row)
        for row in rows
        if row["platform"] in PLATFORMS
        and loads_object(row["capabilities_json"]).get("notifications") is not False
    ]


def _source_in_force(db, row, account_id: int, scope: str) -> bool:
    """The Discord link or MCP grant a queued item came through, rechecked
    right before each send: a revocation after queuing wins."""
    if row["source_client"] == DISCORD_CLIENT_ID:
        return bool(authorized_link(
            db, link_id=row["source_link_id"], client_id=DISCORD_CLIENT_ID, account_id=account_id, scope=scope,
        ))
    if row["source_client"] == MCP_SOURCE:
        return authorized_grant(db, grant_id=row["source_grant_id"], account_id=account_id, scope=scope) is not None
    return True


def _active(settings: Settings, entry: dict, account_id: int, kind: str, data: dict) -> bool:
    """Recheck cancellation, logout and rotation after queuing or backoff."""
    with get_connection(settings.app_db_path) as db:
        if not db.execute(
            """SELECT 1 FROM account_device_push p JOIN account_device_tokens t ON t.id=p.token_id
               JOIN account_devices d ON d.id=p.device_id AND d.account_id=p.account_id
               WHERE p.account_id=? AND p.device_id=? AND p.token=? AND p.revision=?
                 AND t.revoked_at IS NULL AND t.device_id=d.id AND t.account_id=d.account_id""",
            (account_id, entry["device_id"], entry["token"], entry["account_revision"]),
        ).fetchone():
            return False
        if kind == "trip_request":
            row = db.execute(
                """SELECT source_client, source_link_id, source_grant_id FROM trip_requests
                   WHERE id=? AND account_id=? AND target_device_id=? AND target_token_id=?
                     AND status IN ('pending','delivered') AND expires_at>?""",
                (data["request_id"], account_id, entry["device_id"], entry["token_id"], int(time.time())),
            ).fetchone()
            return bool(row and _source_in_force(db, row, account_id, SCOPE_TRIPS_WRITE))
        if kind == ROUTE_SHARE_KIND:
            row = db.execute(
                """SELECT source_client, source_grant_id FROM route_shares
                   WHERE id=? AND account_id=? AND target_device_id=? AND target_token_id=?
                     AND status='pending' AND push_status='sending' AND expires_at>?""",
                (data["share_id"], account_id, entry["device_id"], entry["token_id"], int(time.time())),
            ).fetchone()
            return bool(row and _source_in_force(db, row, account_id, SCOPE_NOTIFICATIONS_WRITE))
        reminder = db.execute(
            "SELECT channels, last_fired_at FROM arrival_reminders WHERE id=? AND account_id=?",
            (data["reminder_id"], account_id),
        ).fetchone()
        return bool(
            reminder
            and "app" in reminder["channels"].split(",")
            and str(reminder["last_fired_at"]) == data["fired_at"]
        )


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
    expires_at: int | None = None,
    english: tuple[str, str] | None = None,
) -> PushResult:
    entries = device_push_entries(settings, account_id=account_id, device_ids=device_ids)
    if kind == "trip_request":
        entries = [
            entry
            for entry in entries
            if entry["platform"] in ("android", "ios")
            and loads_object(entry["capabilities_json"]).get("trip_tracking") == "confirm"
        ]
    elif kind == ROUTE_SHARE_KIND:
        entries = [
            entry for entry in entries if loads_object(entry["capabilities_json"]).get("route_share") is True
        ]
    if not entries:
        return PushResult(sent=0, failed=0, skipped_reason="no_push_device")
    deadline = expires_at or int(time.time()) + ttl_seconds
    if deadline <= time.time():
        return PushResult(sent=0, failed=0, skipped_reason="expired")

    def build(entry: dict, ttl: int) -> dict | None:
        if not _active(settings, entry, account_id, kind, data):
            return None
        text = (title, body)
        if english and loads_object(entry["capabilities_json"]).get("language") == "en":
            text = english
        return build_message(
            settings,
            token=entry["token"],
            platform=entry["platform"],
            kind=kind,
            target_kind=entry["target_kind"],
            title=text[0],
            body=text[1],
            link_path=link_path,
            data=data,
            collapse_key=collapse_key,
            ttl_seconds=ttl,
            expires_at=deadline,
        )

    def custom_authorize(config: Settings, **_) -> str | None:
        return ACCESS_TOKEN_PROVIDER(config)[0]

    def custom_send(config: Settings, bearer: str, message: dict) -> tuple[str | None, None]:
        ok, code, _ = SENDER(config, bearer, message)
        return (None if ok else code or "DELIVERY_ERROR"), None

    result = fcm.deliver(
        settings,
        entries,
        build,
        expires_at=deadline,
        authorize=custom_authorize if ACCESS_TOKEN_PROVIDER else None,
        send=custom_send if SENDER else None,
    )
    return PushResult(result["sent"], result["failed"], "push_not_configured" if result["skipped"] else None)
