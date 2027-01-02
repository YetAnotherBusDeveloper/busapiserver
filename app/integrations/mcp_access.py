"""MCP authorizations as seen by the shared account service layer.

An MCP client (an AI app the user connected through OAuth) acts for an account
only through a **grant** the account approved at ``/oauth/consent``: which
client, which scopes, until when. The OAuth side lives in :mod:`app.mcp_auth`;
this module is what trips, reminders, route shares and push delivery ask
while they work, so it imports nothing from the MCP SDK.

Rules
-----
* Work that an MCP grant starts and that is still waiting for the phone (an
  open trip request, a route share not yet handed to FCM) is bound to the
  grant by id (``source_grant_id``). It is checked when it is written, when the
  push is built and when the phone fetches it, so a revocation in between wins.
  Revoking the grant cancels it in the same transaction
  (:func:`release_grants`).
* Reminders the user confirmed through an MCP client are the user's reminders:
  they keep running after the grant is revoked or expires, and stay visible
  and manageable in the app, on Discord and in ``/account``. They remember the
  grant only to show where they came from and so the connection page can
  offer to pause them together with the revocation
  (:func:`pause_grant_reminders`).
* A re-authorization by the same client for the same account replaces the
  previous grant; still-open work moves to the new grant when it was granted
  the same scope, and is cancelled otherwise (:func:`transfer_grants`).

The ``mcp_grants`` table is created by :class:`app.mcp_auth.MCPAuthorizationProvider`;
nothing here queries it for rows that do not come from an MCP grant.
"""

from __future__ import annotations

import json
import re
import sqlite3
import time
import unicodedata
from dataclasses import dataclass

from .scopes import LEGACY_MCP_SCOPE, SCOPE_NOTIFICATIONS_WRITE, SCOPE_TRIPS_WRITE, normalize_scopes

MCP_SOURCE = "mcp"
DEFAULT_CLIENT_NAME = "AI 用戶端"
_OPEN_TRIP_STATUSES = ("pending", "delivered", "opened")
_OPEN_SHARE_PUSH = ("queued", "sending")


@dataclass(frozen=True)
class McpGrant:
    id: str
    account_id: int
    client_id: str
    scopes: frozenset[str]
    expires_at: int


def parse_grant_scopes(raw: str | None) -> frozenset[str]:
    """``mcp_grants.scopes`` is a JSON list; rows from before granular scopes
    default to the one scope they were approved for."""
    if not raw:
        return frozenset({LEGACY_MCP_SCOPE})
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return frozenset()
    if not isinstance(value, list):
        return frozenset()
    return frozenset(normalize_scopes(value))


def clean_client_name(value: object) -> str:
    """A registered client name is chosen by whoever registered the client.
    Keep it as a short, single-line label and never put it in a notification."""
    text = "".join(
        " " if unicodedata.category(char) in {"Cc", "Cf", "Zl", "Zp"} else char for char in f"{value or ''}"
    )
    text = re.sub(r"\s+", " ", text).strip()
    return text[:60] or DEFAULT_CLIENT_NAME


def authorized_grant(
    connection: sqlite3.Connection,
    *,
    grant_id: str | None,
    account_id: int,
    scope: str | None = None,
    now: int | None = None,
) -> McpGrant | None:
    """The grant, if it still lets its client act for ``account_id`` (and for
    ``scope``): not revoked, not expired, the account still exists."""
    if not grant_id:
        return None
    current = int(time.time()) if now is None else now
    row = connection.execute(
        """
        SELECT g.id, g.account_id, g.client_id, g.scopes, g.expires_at
        FROM mcp_grants g JOIN accounts a ON a.id = g.account_id
        WHERE g.id = ? AND g.account_id = ? AND g.revoked_at IS NULL AND g.expires_at > ?
        """,
        (str(grant_id), int(account_id), current),
    ).fetchone()
    if row is None:
        return None
    grant = McpGrant(
        id=row["id"],
        account_id=int(row["account_id"]),
        client_id=row["client_id"],
        scopes=parse_grant_scopes(row["scopes"]),
        expires_at=int(row["expires_at"]),
    )
    if scope is not None and scope not in grant.scopes:
        return None
    return grant


def _placeholders(values: list) -> str:
    return ",".join("?" for _ in values)


def release_grants(connection: sqlite3.Connection, grant_ids: list[str], *, now: int) -> None:
    """End the phone-bound work of these grants, inside the caller's transaction.

    Open trip requests are cancelled (an old notification can no longer start
    tracking; tracking already started stays local and is never stopped
    remotely). Route shares not yet handed to FCM are cancelled. A push
    already accepted by FCM cannot be recalled; the app's own checks and the
    share's expiry still apply. Reminders are not touched here.
    """
    ids = sorted({str(grant_id) for grant_id in grant_ids if grant_id})
    if not ids:
        return
    connection.execute(
        f"""
        UPDATE trip_requests SET status = 'cancelled', updated_at = ?
        WHERE source_client = ? AND source_grant_id IN ({_placeholders(ids)})
          AND status IN ({_placeholders(list(_OPEN_TRIP_STATUSES))})
        """,
        (now, MCP_SOURCE, *ids, *_OPEN_TRIP_STATUSES),
    )
    connection.execute(
        f"""
        UPDATE route_shares SET status = 'cancelled', push_status = 'cancelled', updated_at = ?
        WHERE source_client = ? AND source_grant_id IN ({_placeholders(ids)})
          AND status = 'pending' AND push_status IN ({_placeholders(list(_OPEN_SHARE_PUSH))})
        """,
        (now, MCP_SOURCE, *ids, *_OPEN_SHARE_PUSH),
    )


def transfer_grants(
    connection: sqlite3.Connection, old_ids: list[str], new_grant: McpGrant, *, now: int
) -> None:
    """Move what ``old_ids`` started to ``new_grant`` (same client and account,
    just re-approved), within the scopes the user granted this time."""
    ids = sorted({str(grant_id) for grant_id in old_ids if grant_id and grant_id != new_grant.id})
    if not ids:
        return
    if SCOPE_TRIPS_WRITE in new_grant.scopes:
        connection.execute(
            f"""
            UPDATE trip_requests SET source_grant_id = ?
            WHERE source_client = ? AND account_id = ? AND source_grant_id IN ({_placeholders(ids)})
              AND status IN ({_placeholders(list(_OPEN_TRIP_STATUSES))})
            """,
            (new_grant.id, MCP_SOURCE, new_grant.account_id, *ids, *_OPEN_TRIP_STATUSES),
        )
    if SCOPE_NOTIFICATIONS_WRITE in new_grant.scopes:
        connection.execute(
            f"""
            UPDATE route_shares SET source_grant_id = ?
            WHERE source_client = ? AND account_id = ? AND source_grant_id IN ({_placeholders(ids)})
              AND status = 'pending'
            """,
            (new_grant.id, MCP_SOURCE, new_grant.account_id, *ids),
        )
    connection.execute(
        f"""
        UPDATE arrival_reminders SET source_grant_id = ?
        WHERE source_client = ? AND account_id = ? AND source_grant_id IN ({_placeholders(ids)})
        """,
        (new_grant.id, MCP_SOURCE, new_grant.account_id, *ids),
    )
    release_grants(connection, ids, now=now)


def grant_reminder_counts(connection: sqlite3.Connection, grant_ids: list[str]) -> dict[str, int]:
    """Enabled reminders each grant created (for the connection page)."""
    ids = sorted({str(grant_id) for grant_id in grant_ids if grant_id})
    if not ids:
        return {}
    rows = connection.execute(
        f"""
        SELECT source_grant_id, COUNT(*) AS c FROM arrival_reminders
        WHERE source_client = ? AND enabled = 1 AND source_grant_id IN ({_placeholders(ids)})
        GROUP BY source_grant_id
        """,
        (MCP_SOURCE, *ids),
    ).fetchall()
    return {row["source_grant_id"]: int(row["c"]) for row in rows}


def pause_grant_reminders(
    connection: sqlite3.Connection, grant_ids: list[str], *, account_id: int, now: int
) -> int:
    """Pause (not delete) the enabled reminders these grants created. The user
    asked for this explicitly on the connection page; they can resume them in
    the app or on Discord."""
    ids = sorted({str(grant_id) for grant_id in grant_ids if grant_id})
    if not ids:
        return 0
    cursor = connection.execute(
        f"""
        UPDATE arrival_reminders SET enabled = 0, updated_at = ?
        WHERE account_id = ? AND source_client = ? AND enabled = 1
          AND source_grant_id IN ({_placeholders(ids)})
        """,
        (now, int(account_id), MCP_SOURCE, *ids),
    )
    return cursor.rowcount


ROUTE_SHARE_RETENTION_SECONDS = 30 * 86400
CONFIRMATION_RETENTION_SECONDS = 86400


def purge_stale_records(connection: sqlite3.Connection, *, now: int) -> None:
    """Drop route shares older than 30 days and confirmation records a day past
    their expiry. Runs from the primary's integration engine; the
    confirmation table only exists once the MCP provider initialised app.db."""
    connection.execute(
        "DELETE FROM route_shares WHERE created_at < ?", (now - ROUTE_SHARE_RETENTION_SECONDS,)
    )
    try:
        connection.execute(
            "DELETE FROM mcp_confirmations WHERE expires_at <= ?",
            (now - CONFIRMATION_RETENTION_SECONDS,),
        )
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc):
            raise
