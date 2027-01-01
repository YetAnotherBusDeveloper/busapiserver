"""Route shares: "open route 307, towards X, at stop Y on my phone".

A client (an MCP client with ``notifications:write``, or a signed-in device)
sends a route -- optionally a direction and a stop -- to one of the account's
own devices. The server validates every identifier against its static data,
builds the notification text and the app link itself, and pushes it with the
same FCM pipeline as trip requests and reminders. Tapping the notification
opens that route in YABus **view only**: a share never starts trip tracking,
location or the background monitor. Nothing the requester types reaches the
notification; there is no free text, URL or raw payload to pass through.

Status
------
``push_status`` is the hand-off to FCM only (``queued`` -> ``sending`` ->
``sent`` | ``failed`` | ``skipped:...`` | ``cancelled``); ``sent`` means FCM
accepted it, not that the device showed it. ``status`` is what the device
reported or how the share ended: ``pending`` -> ``opened`` (the app reported
the tap), or ``cancelled`` (authorization revoked, target signed out) /
``expired`` (not opened in time).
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
from .mcp_access import MCP_SOURCE
from .scopes import SCOPE_NOTIFICATIONS_WRITE
from .transit import app_route_path, describe_route, describe_stops

SHARE_TTL_SECONDS = 1800
# The same route sent to the same device again this soon is the same share
# (a retried call, a double tap): no second notification.
DEDUPE_SECONDS = 120


def _payload(row: sqlite3.Row) -> dict[str, Any]:
    details = loads_object(row["details_json"])
    status = row["status"]
    if status == "pending" and int(row["expires_at"]) <= now_seconds():
        status = "expired"
    return {
        "share_id": row["id"],
        "status": status,
        "push_status": row["push_status"],
        "device_id": str(row["target_device_id"]),
        "device_name": details.get("device_name"),
        "routeid": row["routeid"],
        "pathid": int(row["pathid"]) if row["pathid"] is not None else None,
        "stopid": row["stopid"],
        "route_name": details.get("route_name"),
        "path_name": details.get("path_name"),
        "stop_name": details.get("stop_name"),
        "app_link": details.get("app_link"),
        "source": row["source_client"],
        "source_name": details.get("source_name"),
        "created_at": int(row["created_at"]),
        "updated_at": int(row["updated_at"]),
        "expires_at": int(row["expires_at"]),
        "opened_at": int(row["opened_at"]) if row["opened_at"] is not None else None,
    }


def preview_route_share(
    settings: Settings,
    *,
    actor: AccountActor,
    device_id: int,
    routeid: str,
    pathid: int | None = None,
    stopid: str | None = None,
) -> dict[str, Any]:
    """Validate a share without writing anything; names come from static data."""
    target = get_device_target(settings, account_id=actor.account_id, device_id=device_id)
    if not target["push_platform"]:
        raise IntegrationError(
            409, "device_unavailable", "This device has no YABus notifications registered for this account."
        )
    if not target["can_receive_route_share"]:
        raise IntegrationError(
            409, "device_needs_update", "Update YABus on this device before sending routes to it."
        )
    stop_text = f"{stopid or ''}".strip() or None
    if stop_text is not None and pathid is None:
        raise IntegrationError(422, "invalid_route", "A stop needs its direction (pathid).")
    if pathid is None:
        route = describe_route(settings, routeid=routeid)
        return {"target": target, **route, "pathid": None, "path_name": None, "stopid": None, "stop_name": None}
    described = describe_stops(
        settings, routeid=routeid, pathid=pathid, stopids=[stop_text] if stop_text else []
    )
    stop = described["stops"][0] if described["stops"] else None
    return {
        "target": target,
        "routeid": described["routeid"],
        "route_name": described["route_name"],
        "pathid": pathid,
        "path_name": described["path_name"],
        "stopid": stop["stopid"] if stop else None,
        "stop_name": stop["name"] if stop else None,
    }


def create_route_share(
    settings: Settings,
    *,
    actor: AccountActor,
    device_id: int,
    routeid: str,
    pathid: int | None = None,
    stopid: str | None = None,
    enqueue: Callable | None = None,
    quota: tuple[int, int] | None = None,
) -> dict[str, Any]:
    checked = preview_route_share(
        settings, actor=actor, device_id=device_id, routeid=routeid, pathid=pathid, stopid=stopid
    )
    details = {
        "route_name": checked["route_name"],
        "path_name": checked["path_name"],
        "stop_name": checked["stop_name"],
        "device_name": checked["target"]["device_name"],
        "app_link": app_route_path(checked["routeid"], pathid=checked["pathid"], stopid=checked["stopid"]),
    }
    if actor.kind == "mcp":
        details["source_name"] = actor.client_name
    share_id = new_public_id("share")
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            now = now_seconds()
            assert_still_authorized(connection, actor, SCOPE_NOTIFICATIONS_WRITE)
            login = connection.execute(
                """SELECT t.id FROM account_device_tokens t JOIN account_devices d
                   ON d.id=t.device_id AND d.account_id=t.account_id
                   WHERE t.device_id=? AND t.account_id=? AND t.revoked_at IS NULL""",
                (device_id, actor.account_id),
            ).fetchone()
            if not login:
                raise IntegrationError(404, "device_not_found", "Device is no longer signed in.")
            duplicate = connection.execute(
                """
                SELECT * FROM route_shares
                WHERE account_id = ? AND target_device_id = ? AND target_token_id = ? AND routeid = ?
                  AND pathid IS ? AND stopid IS ? AND status = 'pending'
                  AND push_status IN ('queued', 'sending', 'sent') AND created_at > ? AND expires_at > ?
                ORDER BY created_at DESC LIMIT 1
                """,
                (
                    actor.account_id, device_id, login["id"], checked["routeid"],
                    checked["pathid"], checked["stopid"], now - DEDUPE_SECONDS, now,
                ),
            ).fetchone()
            if duplicate is not None:
                connection.commit()
                return {**_payload(duplicate), "duplicate": True}
            check_source_quota(
                connection, "route_shares", account_id=actor.account_id,
                source_client=actor.source_client, quota=quota, now=now,
            )
            connection.execute(
                """
                INSERT INTO route_shares
                    (id, account_id, target_device_id, target_token_id, routeid, pathid, stopid, details_json,
                     status, push_status, source_client, source_grant_id, created_at, updated_at, expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', 'queued', ?, ?, ?, ?, ?)
                """,
                (
                    share_id, actor.account_id, device_id, login["id"], checked["routeid"], checked["pathid"],
                    checked["stopid"], dumps(details), actor.source_client,
                    actor.grant_id if actor.kind == "mcp" else None, now, now, now + SHARE_TTL_SECONDS,
                ),
            )
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    if enqueue and push_service.SENDER is None:
        enqueue(_push_share, settings, share_id)
    else:
        _push_share(settings, share_id)
    return {**get_route_share(settings, account_id=actor.account_id, share_id=share_id), "duplicate": False}


def _push_share(settings: Settings, share_id: str) -> None:
    with get_connection(settings.app_db_path) as connection, connection:
        if not connection.execute(
            "UPDATE route_shares SET push_status='sending' WHERE id=? AND push_status='queued' AND status='pending'",
            (share_id,),
        ).rowcount:
            return
        row = connection.execute("SELECT * FROM route_shares WHERE id=?", (share_id,)).fetchone()
    details = loads_object(row["details_json"])
    where = " · ".join(part for part in (details.get("path_name"), details.get("stop_name")) if part)
    via_ai = row["source_client"] == MCP_SOURCE
    # Every word here is fixed or comes from the static route data.
    body = (where + "　" if where else "") + ("AI 助理傳來的路線，點一下開啟" if via_ai else "點一下在 YABus 開啟")
    english = (where + " · " if where else "") + (
        "Shared by your AI assistant · Tap to open" if via_ai else "Tap to open in YABus"
    )
    device_id = int(row["target_device_id"])
    try:
        push = push_service.send_to_devices(
            settings,
            account_id=int(row["account_id"]),
            device_ids=[device_id],
            kind=push_service.ROUTE_SHARE_KIND,
            title=f"{details.get('route_name') or row['routeid']} 路線資訊",
            body=body,
            english=(f"Route {details.get('route_name') or row['routeid']}", english),
            link_path=details.get("app_link") or app_route_path(row["routeid"]),
            data={"share_id": share_id},
            collapse_key=f"route-share-{device_id}",
            ttl_seconds=int(row["expires_at"]) - now_seconds(),
            expires_at=int(row["expires_at"]),
        )
        result = push.status
    except Exception:
        result = "failed"
    with get_connection(settings.app_db_path) as connection:
        # A revocation while sending already marked it cancelled; keep that,
        # unless FCM accepted the message anyway (then say so honestly).
        connection.execute(
            """UPDATE route_shares SET push_status = ?, updated_at = ?
               WHERE id = ? AND (push_status = 'sending' OR (push_status = 'cancelled' AND ? = 'sent'))""",
            (result, now_seconds(), share_id, result),
        )
        connection.commit()


def get_route_share(settings: Settings, *, account_id: int, share_id: str) -> dict[str, Any]:
    with get_connection(settings.app_db_path) as connection:
        row = connection.execute(
            "SELECT * FROM route_shares WHERE id = ? AND account_id = ?", (share_id, account_id)
        ).fetchone()
    if row is None:
        raise IntegrationError(404, "route_share_not_found", "Route share not found.")
    return _payload(row)


def report_share_opened(settings: Settings, *, actor: AccountActor, share_id: str) -> dict[str, Any]:
    """The target device says the user tapped the share. Only that login can."""
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                """SELECT * FROM route_shares WHERE id = ? AND account_id = ?
                   AND target_device_id = ? AND target_token_id = ?""",
                (share_id, actor.account_id, actor.device_id, actor.device_token_id),
            ).fetchone()
            if row is None:
                raise IntegrationError(404, "route_share_not_found", "Route share not found.")
            if row["status"] == "pending" and int(row["expires_at"]) > now:
                connection.execute(
                    "UPDATE route_shares SET status = 'opened', opened_at = ?, updated_at = ? WHERE id = ?",
                    (now, now, share_id),
                )
                row = connection.execute("SELECT * FROM route_shares WHERE id = ?", (share_id,)).fetchone()
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    return _payload(row)
