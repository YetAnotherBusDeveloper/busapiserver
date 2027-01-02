"""Remote trip-tracking requests ("start tracking this trip on my phone").

A client (the Discord bot, an MCP client with ``trips:write``, or any other
signed-in client) asks for one of the account's devices to track a trip: route
direction, boarding stop and destination. A request from a Discord link or an
MCP grant stays bound to it (``source_link_id`` / ``source_grant_id``) and is
cancelled, or skipped at send and fetch time, once that is no longer in force. The server validates it, then pushes a notification to that
device. Tapping it opens the route screen with both stops chosen; the existing
trip monitor starts from there (Android foreground service / iOS Live
Activity), which is the only path Android 14+ allows for a location foreground
service started while the app is in the background. The device reports what
happened; every change is relayed to the requester.

Status machine::

    pending --(device fetched/received)--> delivered --(tapped)--> opened
       \\___________________________ any of the above ___________________/
              -> started | declined | failed      (reported by the device)
              -> cancelled                         (by the requester)
              -> expired                           (TTL, swept by the engine)
              -> superseded                        (a newer request for that device)

Only ids travel: nothing here stores or relays the device's location.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from typing import Any

from app.config import Settings
from app.db import get_connection

from . import push as push_service
from .actors import AccountActor, assert_still_authorized
from .common import IntegrationError, check_source_quota, dumps, loads_object, new_public_id, now_seconds
from .devices import get_device_target
from .events import enqueue_event, notify_new_events
from .links import DISCORD_CLIENT_ID, SCOPE_TRIPS_WRITE, authorized_link
from .mcp_access import MCP_SOURCE, authorized_grant
from .transit import app_route_path, describe_stops

OPEN_STATUSES = ("pending", "delivered", "opened")
DEVICE_REPORTABLE = {"delivered", "opened", "started", "declined", "failed"}
TERMINAL_STATUSES = {"started", "declined", "failed", "cancelled", "expired", "superseded"}
FAILURE_REASONS = {
    "permission_required",  # location / notification permission missing
    "monitor_disabled",  # background trip monitor turned off in settings
    "route_unavailable",  # route data could not be loaded on the device
    "unsupported",  # platform cannot track trips
    "other",
}
DECLINE_REASONS = {"user_declined", "active_trip", "other"}
_MAX_TTL_SECONDS = 1800
_EVENT_TTL_SECONDS = 3600


def _payload(row: sqlite3.Row, *, device_name: str | None = None) -> dict[str, Any]:
    details = loads_object(row["details_json"])
    status = row["status"]
    if status in OPEN_STATUSES and int(row["expires_at"]) <= now_seconds():
        status = "expired"
    return {
        "request_id": row["id"],
        "status": status,
        "status_reason": row["status_reason"],
        "device_id": str(row["target_device_id"]),
        "device_name": device_name or details.get("device_name"),
        "routeid": row["routeid"],
        "pathid": int(row["pathid"]),
        "route_name": details.get("route_name"),
        "path_name": details.get("path_name"),
        "board_stop": {"stopid": row["board_stopid"], "name": details.get("board_stop_name")},
        "dest_stop": {"stopid": row["dest_stopid"], "name": details.get("dest_stop_name")},
        "app_link": details.get("app_link"),
        "push_status": row["push_status"],
        "source": row["source_client"] or "app",
        "source_name": details.get("source_name"),
        "created_at": int(row["created_at"]),
        "updated_at": int(row["updated_at"]),
        "expires_at": int(row["expires_at"]),
    }


def _enqueue_status_event(connection: sqlite3.Connection, row: sqlite3.Row, status: str) -> bool:
    """Relay a status change to the requester, only through the link the
    request came in by and only while it is in force (an unlinked Discord
    account hears nothing more; the phone side carries on)."""
    if row["source_client"] != DISCORD_CLIENT_ID or row["source_link_id"] is None:
        return False
    payload = _payload(row)
    payload["status"] = status
    event_id = enqueue_event(
        connection,
        client_id=DISCORD_CLIENT_ID,
        link_id=int(row["source_link_id"]),
        account_id=int(row["account_id"]),
        kind="trip_request_status",
        payload=payload,
        ttl_seconds=_EVENT_TTL_SECONDS,
        dedupe_key=f"trip:{row['id']}:{status}",
    )
    return event_id is not None


def preview_trip_request(
    settings: Settings,
    *,
    actor: AccountActor,
    device_id: int,
    routeid: str,
    pathid: int,
    board_stopid: str,
    dest_stopid: str,
    ttl_seconds: int | None = None,
) -> dict[str, Any]:
    """Validate a trip request without writing anything (device, capability,
    route, direction and stop order) and describe it with server-side names."""
    target = get_device_target(settings, account_id=actor.account_id, device_id=device_id)
    if not target["can_start_trip"]:
        raise IntegrationError(409, "device_unavailable", "Trip confirmation is not enabled on this device.")
    described = describe_stops(
        settings, routeid=routeid, pathid=pathid, stopids=[board_stopid, dest_stopid]
    )
    board, dest = described["stops"]
    if board["stopid"] == dest["stopid"] or int(board["seq"]) >= int(dest["seq"]):
        raise IntegrationError(
            422, "invalid_trip", "The destination must come after the boarding stop on this direction."
        )
    return {
        "target": target,
        "described": described,
        "board": board,
        "dest": dest,
        "ttl_seconds": max(60, min(ttl_seconds or settings.trip_request_ttl_seconds, _MAX_TTL_SECONDS)),
    }


def create_trip_request(
    settings: Settings,
    *,
    actor: AccountActor,
    device_id: int,
    routeid: str,
    pathid: int,
    board_stopid: str,
    dest_stopid: str,
    ttl_seconds: int | None = None,
    enqueue: Callable | None = None,
    quota: tuple[int, int] | None = None,
) -> dict[str, Any]:
    checked = preview_trip_request(
        settings, actor=actor, device_id=device_id, routeid=routeid, pathid=pathid,
        board_stopid=board_stopid, dest_stopid=dest_stopid, ttl_seconds=ttl_seconds,
    )
    target, described, board, dest = checked["target"], checked["described"], checked["board"], checked["dest"]
    ttl = checked["ttl_seconds"]
    request_id = new_public_id("trip")
    app_link = app_route_path(
        described["routeid"],
        pathid=pathid,
        stopid=board["stopid"],
        dest_stopid=dest["stopid"],
    )
    details = {
        "route_name": described["route_name"],
        "path_name": described["path_name"],
        "board_stop_name": board["name"],
        "dest_stop_name": dest["name"],
        "device_name": target["device_name"],
        "app_link": app_link,
    }
    if actor.kind == "mcp":
        details["source_name"] = actor.client_name
    source_link_id = actor.link.id if actor.kind == "service" and actor.link is not None else None
    source_grant_id = actor.grant_id if actor.kind == "mcp" else None

    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            now = now_seconds()
            assert_still_authorized(connection, actor, SCOPE_TRIPS_WRITE)
            login = connection.execute(
                """SELECT t.id FROM account_device_tokens t JOIN account_devices d
                   ON d.id=t.device_id AND d.account_id=t.account_id
                   WHERE t.device_id=? AND t.account_id=? AND t.revoked_at IS NULL""",
                (device_id, actor.account_id),
            ).fetchone()
            if not login:
                raise IntegrationError(404, "device_not_found", "Device is no longer signed in.")
            duplicate = connection.execute(
                f"""
                SELECT * FROM trip_requests
                WHERE account_id = ? AND target_device_id = ? AND routeid = ? AND pathid = ?
                  AND board_stopid = ? AND dest_stopid = ?
                  AND status IN ({','.join('?' for _ in OPEN_STATUSES)})
                  AND expires_at > ? AND target_token_id=?
                ORDER BY created_at DESC LIMIT 1
                """,
                (
                    actor.account_id,
                    device_id,
                    described["routeid"],
                    pathid,
                    board["stopid"],
                    dest["stopid"],
                    *OPEN_STATUSES,
                    now,
                    login["id"],
                ),
            ).fetchone()
            if duplicate is not None:
                connection.commit()
                result = _payload(duplicate)
                result["duplicate"] = True
                return result
            check_source_quota(
                connection, "trip_requests", account_id=actor.account_id,
                source_client=actor.source_client, quota=quota, now=now,
            )

            previous = connection.execute(
                f"""
                SELECT * FROM trip_requests
                WHERE account_id = ? AND target_device_id = ?
                  AND status IN ({','.join('?' for _ in OPEN_STATUSES)})
                """,
                (actor.account_id, device_id, *OPEN_STATUSES),
            ).fetchall()
            for old in previous:
                # The expiry sweep may not have run since the TTL elapsed.
                status = "expired" if int(old["expires_at"]) <= now else "superseded"
                connection.execute(
                    "UPDATE trip_requests SET status = ?, updated_at = ? WHERE id = ?",
                    (status, now, old["id"]),
                )
                _enqueue_status_event(connection, old, status)

            connection.execute(
                """
                INSERT INTO trip_requests
                    (id, account_id, target_device_id, routeid, pathid, board_stopid, dest_stopid,
                     details_json, status, source_client, source_link_id, source_grant_id,
                     created_at, updated_at, expires_at, target_token_id, push_status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    request_id,
                    actor.account_id,
                    device_id,
                    described["routeid"],
                    pathid,
                    board["stopid"],
                    dest["stopid"],
                    dumps(details),
                    actor.source_client,
                    source_link_id,
                    source_grant_id,
                    now,
                    now,
                    now + ttl,
                    login["id"],
                    "queued" if target["push_platform"] else "skipped:no_push_device",
                ),
            )
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    if previous:
        notify_new_events()

    if target["push_platform"]:
        if enqueue and push_service.SENDER is None:
            enqueue(_push_trip, settings, request_id)
        else:
            _push_trip(settings, request_id)
    result = get_trip_request(settings, account_id=actor.account_id, request_id=request_id)
    result["duplicate"] = False
    return result


def _push_trip(settings: Settings, request_id: str) -> None:
    # A best-effort alert after the HTTP response. The durable request remains
    # available through pending even on worker interruption.
    with get_connection(settings.app_db_path) as connection, connection:
        if not connection.execute(
            "UPDATE trip_requests SET push_status='sending' WHERE id=? AND push_status='queued'",
            (request_id,),
        ).rowcount:
            return
        row = connection.execute("SELECT * FROM trip_requests WHERE id=?", (request_id,)).fetchone()
    details = loads_object(row["details_json"])
    device_id = row["target_device_id"]
    # Fixed wording only: a client's self-chosen name never reaches a notification.
    via_ai = row["source_client"] == MCP_SOURCE
    push = push_service.send_to_devices(
        settings,
        account_id=row["account_id"],
        device_ids=[device_id],
        kind="trip_request",
        title=f"開始追蹤 {details['route_name']}？",
        body=f"{details['board_stop_name']} → {details['dest_stop_name']}　"
        + ("AI 助理傳來的乘車要求，點一下檢視" if via_ai else "點一下檢視乘車要求"),
        english=(f"Track {details['route_name']}?",
                 f"{details['board_stop_name']} → {details['dest_stop_name']} · "
                 + ("From your AI assistant · Tap to review" if via_ai else "Tap to review")),
        link_path=app_route_path(
            row["routeid"],
            pathid=row["pathid"],
            stopid=row["board_stopid"],
            dest_stopid=row["dest_stopid"],
            extra={"tripRequest": request_id},
        ),
        data={"request_id": request_id},
        collapse_key=f"trip-request-{device_id}",
        ttl_seconds=row["expires_at"] - now_seconds(),
        expires_at=row["expires_at"],
    )
    with get_connection(settings.app_db_path) as connection:
        connection.execute(
            "UPDATE trip_requests SET push_status = ? WHERE id = ?", (push.status, request_id)
        )
        connection.commit()


def get_trip_request(settings: Settings, *, account_id: int, request_id: str) -> dict[str, Any]:
    with get_connection(settings.app_db_path) as connection:
        row = connection.execute(
            "SELECT * FROM trip_requests WHERE id = ? AND account_id = ?", (request_id, account_id)
        ).fetchone()
    if row is None:
        raise IntegrationError(404, "trip_request_not_found", "Trip request not found.")
    return _payload(row)


def list_trip_requests(settings: Settings, *, account_id: int, limit: int = 10) -> list[dict[str, Any]]:
    with get_connection(settings.app_db_path) as connection:
        rows = connection.execute(
            "SELECT * FROM trip_requests WHERE account_id = ? ORDER BY created_at DESC LIMIT ?",
            (account_id, max(1, min(limit, 50))),
        ).fetchall()
    return [_payload(row) for row in rows]


def pending_for_device(settings: Settings, *, account_id: int, device_id: int) -> list[dict[str, Any]]:
    """What this device has been asked to do. Fetching counts as delivery."""
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                f"""
                SELECT * FROM trip_requests
                WHERE account_id = ? AND target_device_id = ?
                  AND status IN ({','.join('?' for _ in OPEN_STATUSES)}) AND expires_at > ?
                  AND target_token_id IN (
                      SELECT id FROM account_device_tokens WHERE device_id=? AND account_id=? AND revoked_at IS NULL
                  )
                ORDER BY created_at DESC
                """,
                (account_id, device_id, *OPEN_STATUSES, now, device_id, account_id),
            ).fetchall()
            rows = [row for row in rows if _still_authorized(connection, row)]
            delivered_any = False
            for row in rows:
                if row["status"] == "pending":
                    connection.execute(
                        "UPDATE trip_requests SET status = 'delivered', updated_at = ? WHERE id = ?",
                        (now, row["id"]),
                    )
                    delivered_any = _enqueue_status_event(connection, row, "delivered") or delivered_any
            rows = [
                connection.execute("SELECT * FROM trip_requests WHERE id = ?", (row["id"],)).fetchone()
                for row in rows
            ]
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    if delivered_any:
        notify_new_events()
    return [_payload(row) for row in rows]


def source_authorized(connection: sqlite3.Connection, row: sqlite3.Row, scope: str = SCOPE_TRIPS_WRITE) -> bool:
    """Whether the link or MCP grant a row came through is still in force.
    Rows from the app itself carry no delegation and always pass."""
    if row["source_client"] == DISCORD_CLIENT_ID:
        return bool(authorized_link(
            connection, link_id=row["source_link_id"], client_id=DISCORD_CLIENT_ID,
            account_id=row["account_id"], scope=scope,
        ))
    if row["source_client"] == MCP_SOURCE:
        return authorized_grant(
            connection, grant_id=row["source_grant_id"], account_id=row["account_id"], scope=scope
        ) is not None
    return True


def _still_authorized(connection: sqlite3.Connection, row: sqlite3.Row) -> bool:
    return source_authorized(connection, row, SCOPE_TRIPS_WRITE)


def _transition(
    settings: Settings,
    *,
    account_id: int,
    request_id: str,
    new_status: str,
    reason: str | None,
    device_id: int | None,
    token_id: int | None = None,
    actor: AccountActor | None = None,
) -> dict[str, Any]:
    now = now_seconds()
    notify = False
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            if actor is not None:
                assert_still_authorized(connection, actor, SCOPE_TRIPS_WRITE)
            row = connection.execute(
                "SELECT * FROM trip_requests WHERE id = ? AND account_id = ?", (request_id, account_id)
            ).fetchone()
            if row is None or (device_id is not None and (
                int(row["target_device_id"]) != device_id or row["target_token_id"] != token_id
            )):
                raise IntegrationError(404, "trip_request_not_found", "Trip request not found.")
            current = row["status"]
            if current in OPEN_STATUSES and not _still_authorized(connection, row):
                current = "cancelled"
            if current in OPEN_STATUSES and int(row["expires_at"]) <= now:
                current = "expired"
            if current in TERMINAL_STATUSES:
                if current == new_status:
                    connection.commit()
                    return _payload(row)
                raise IntegrationError(
                    409, "trip_request_closed", f"This request is already {current}.", status=current
                )
            order = {"pending": 0, "delivered": 1, "opened": 2}
            if new_status in order and order[new_status] <= order[current]:
                connection.commit()  # stale progress report; nothing to change
                return _payload(row)
            connection.execute(
                """
                UPDATE trip_requests SET status = ?, status_reason = ?, updated_at = ?
                WHERE id = ?
                """,
                (new_status, reason, now, request_id),
            )
            updated = connection.execute("SELECT * FROM trip_requests WHERE id = ?", (request_id,)).fetchone()
            notify = _enqueue_status_event(connection, updated, new_status)
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    if notify:
        notify_new_events()
    return _payload(updated)


def report_device_status(
    settings: Settings,
    *,
    actor: AccountActor,
    request_id: str,
    status: str,
    reason: str | None,
) -> dict[str, Any]:
    normalized = (status or "").strip().lower()
    if normalized == "received":
        normalized = "delivered"
    if normalized not in DEVICE_REPORTABLE:
        raise IntegrationError(422, "invalid_status", "Unsupported status.")
    cleaned_reason = (reason or "").strip().lower() or None
    if normalized == "failed":
        cleaned_reason = cleaned_reason if cleaned_reason in FAILURE_REASONS else "other"
    elif normalized == "declined":
        cleaned_reason = cleaned_reason if cleaned_reason in DECLINE_REASONS else "user_declined"
    else:
        cleaned_reason = None
    return _transition(
        settings,
        account_id=actor.account_id,
        request_id=request_id,
        new_status=normalized,
        reason=cleaned_reason,
        device_id=actor.device_id,
        token_id=actor.device_token_id,
    )


def cancel_trip_request(settings: Settings, *, actor: AccountActor, request_id: str) -> dict[str, Any]:
    return _transition(
        settings,
        account_id=actor.account_id,
        request_id=request_id,
        new_status="cancelled",
        reason=None,
        device_id=None,
        actor=actor,
    )


def expire_trip_requests(settings: Settings) -> int:
    """Close requests nobody acted on in time and tell the requester."""
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                f"""
                SELECT * FROM trip_requests
                WHERE status IN ({','.join('?' for _ in OPEN_STATUSES)}) AND expires_at <= ?
                """,
                (*OPEN_STATUSES, now),
            ).fetchall()
            for row in rows:
                connection.execute(
                    "UPDATE trip_requests SET status = 'expired', updated_at = ? WHERE id = ?",
                    (now, row["id"]),
                )
                _enqueue_status_event(connection, row, "expired")
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    if rows:
        notify_new_events()
    return len(rows)
