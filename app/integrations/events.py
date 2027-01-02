"""Outbox of events a service client delivers (the Discord bot DMs users).

The bot long-polls :func:`lease_events`; every returned event is leased for
``LEASE_SECONDS`` and comes back if it is neither acked nor failed by then,
up to ``MAX_ATTEMPTS``. A failure is specific to a lease attempt, whereas a
successful delivery completes the event. Events carry an expiry:
an arrival reminder that could not be delivered within minutes is worthless
and is dropped rather than delivered late.

The bot needs only outbound connectivity (no public webhook endpoint), and on
a multi-server deployment the poll is forwarded to the primary like any other
app-data request.

Every event is bound to the integration link it was queued under and goes out
only while that link is in force for the event's account and purpose
(:func:`app.integrations.links.authorized_link`), checked when it is queued
and again when it is leased. An event whose link was revoked, or whose account
was merged away or no longer holds the identity, is dropped -- not re-routed
to a later link of the same external user.
"""

from __future__ import annotations

import sqlite3
import threading
from typing import Any

from app.config import Settings
from app.db import get_connection

from .common import dumps, loads_object, now_seconds
from .links import SCOPE_REMINDERS_WRITE, SCOPE_TRIPS_WRITE, authorized_link

LEASE_SECONDS = 60
MAX_ATTEMPTS = 5
MAX_WAIT_SECONDS = 20  # stays below the replica->primary forwarding timeout (30 s)
_RETRY_BACKOFF_SECONDS = 15
# last_error of an event dropped at lease time because its link is not in force.
LINK_INACTIVE_ERROR = "link_inactive"

# The scope each kind of event belongs to: the link must still grant it.
EVENT_SCOPES = {
    "arrival_reminder": SCOPE_REMINDERS_WRITE,
    "arrival_reminder_expired": SCOPE_REMINDERS_WRITE,
    "trip_request_status": SCOPE_TRIPS_WRITE,
}

_new_event = threading.Condition()


def enqueue_event(
    connection: sqlite3.Connection,
    *,
    client_id: str,
    link_id: int,
    account_id: int,
    kind: str,
    payload: dict[str, Any],
    ttl_seconds: int,
    dedupe_key: str | None = None,
) -> int | None:
    """Insert inside the caller's transaction; returns the id.

    None if deduped, or if ``link_id`` is not in force for ``account_id`` and
    this kind of event (nothing is queued then). The recipient is the link's
    external user, never a copy stored elsewhere.
    """
    scope = EVENT_SCOPES.get(kind)
    if scope is None:
        raise ValueError(f"unknown integration event kind {kind!r}")
    link = authorized_link(
        connection, link_id=link_id, client_id=client_id, account_id=account_id, scope=scope
    )
    if link is None:
        return None
    now = now_seconds()
    cursor = connection.execute(
        """
        INSERT OR IGNORE INTO integration_events
            (client_id, external_user_id, account_id, link_id, kind, payload_json, dedupe_key,
             created_at, expires_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            client_id,
            link.external_user_id,
            account_id,
            link.id,
            kind,
            dumps(payload),
            dedupe_key,
            now,
            now + max(30, ttl_seconds),
        ),
    )
    return cursor.lastrowid if cursor.rowcount else None


def _still_authorized(connection: sqlite3.Connection, row: sqlite3.Row) -> bool:
    scope = EVENT_SCOPES.get(row["kind"])
    if scope is None or row["account_id"] is None:
        return False
    link = authorized_link(
        connection,
        link_id=row["link_id"],
        client_id=row["client_id"],
        account_id=int(row["account_id"]),
        scope=scope,
    )
    return link is not None and link.external_user_id == row["external_user_id"]


def notify_new_events() -> None:
    with _new_event:
        _new_event.notify_all()


def _lease(settings: Settings, *, client_id: str, limit: int) -> list[dict[str, Any]]:
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            now = now_seconds()
            # Housekeeping: undeliverable or finished rows older than a day go.
            connection.execute(
                """
                DELETE FROM integration_events
                WHERE (delivered_at IS NOT NULL OR failed_at IS NOT NULL OR expires_at < ?)
                  AND created_at < ?
                """,
                (now, now - 86400),
            )
            rows: list[sqlite3.Row] = []
            dropped: list[int] = []
            after_id = 0
            while len(rows) < limit:
                batch = connection.execute(
                    """
                    SELECT * FROM integration_events
                    WHERE client_id = ? AND id > ?
                      AND delivered_at IS NULL AND failed_at IS NULL
                      AND expires_at >= ?
                      AND (lease_until IS NULL OR lease_until < ?)
                    ORDER BY id
                    LIMIT ?
                    """,
                    (client_id, after_id, now, now, limit - len(rows)),
                ).fetchall()
                if not batch:
                    break
                for row in batch:
                    after_id = int(row["id"])
                    if not _still_authorized(connection, row):
                        dropped.append(after_id)
                        _mark_reminder_discord(connection, row, "skipped:link_inactive", now)
                    elif int(row["attempts"]) >= MAX_ATTEMPTS:
                        # A lost or ambiguous ACK must not cause unbounded redelivery.
                        _record_permanent_failure(connection, row, "ack_timeout", now)
                    else:
                        rows.append(row)
            if dropped:
                connection.execute(
                    f"""
                    UPDATE integration_events
                    SET failed_at = ?, last_error = ?, lease_until = NULL
                    WHERE id IN ({",".join("?" for _ in dropped)})
                    """,
                    (now, LINK_INACTIVE_ERROR, *dropped),
                )
            ids = [int(row["id"]) for row in rows]
            if ids:
                placeholders = ",".join("?" for _ in ids)
                connection.execute(
                    f"""
                    UPDATE integration_events
                    SET lease_until = ?, attempts = attempts + 1, last_error = NULL
                    WHERE id IN ({placeholders})
                    """,
                    (now + LEASE_SECONDS, *ids),
                )
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    return [
        {
            "id": int(row["id"]),
            "kind": row["kind"],
            "discord_user_id": row["external_user_id"],
            "payload": loads_object(row["payload_json"]),
            "created_at": int(row["created_at"]),
            "expires_at": int(row["expires_at"]),
            "attempt": int(row["attempts"]) + 1,
        }
        for row in rows
    ]


def lease_events(
    settings: Settings, *, client_id: str, limit: int = 50, wait_seconds: float = 0
) -> list[dict[str, Any]]:
    """Lease pending events, waiting up to ``wait_seconds`` for one to appear."""
    import time

    deadline = time.monotonic() + max(0.0, min(float(wait_seconds), MAX_WAIT_SECONDS))
    while True:
        events = _lease(settings, client_id=client_id, limit=limit)
        remaining = deadline - time.monotonic()
        if events or remaining <= 0:
            return events
        with _new_event:
            # Woken by an enqueue in this process; the 2 s cap also covers
            # events written by another worker process.
            _new_event.wait(timeout=min(2.0, remaining))


def ack_events(
    settings: Settings,
    *,
    client_id: str,
    delivered: list[int],
    failed: list[dict[str, Any]],
) -> dict[str, int]:
    counts = {"delivered": 0, "failed": 0, "retrying": 0}
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            now = now_seconds()
            for event_id in delivered:
                cursor = connection.execute(
                    """
                    UPDATE integration_events SET delivered_at = ?, lease_until = NULL
                    WHERE id = ? AND client_id = ? AND attempts > 0
                      AND delivered_at IS NULL AND failed_at IS NULL
                    """,
                    (now, int(event_id), client_id),
                )
                counts["delivered"] += cursor.rowcount
                if cursor.rowcount:
                    row = connection.execute(
                        "SELECT * FROM integration_events WHERE id = ?", (int(event_id),)
                    ).fetchone()
                    # Discord accepted the DM; whether it was read is unknown.
                    _mark_reminder_discord(connection, row, "delivered", now)
            for item in failed:
                event_id = int(item["id"])
                error = f"{item.get('error') or 'delivery failed'}"[:300]
                # A retry delay also uses lease_until. A non-null last_error
                # means this lease already had a failure ACK; the next lease
                # clears it and increments attempts in the same transaction.
                row = connection.execute(
                    """
                    SELECT * FROM integration_events
                    WHERE id = ? AND client_id = ? AND lease_until >= ?
                      AND delivered_at IS NULL AND failed_at IS NULL AND last_error IS NULL
                    """,
                    (event_id, client_id, now),
                ).fetchone()
                if row is None or item.get("attempt", 1) != row["attempts"]:
                    continue
                permanent = bool(item.get("permanent")) or int(row["attempts"]) >= MAX_ATTEMPTS
                if permanent:
                    counts["failed"] += 1
                    _record_permanent_failure(connection, row, error, now)
                else:
                    connection.execute(
                        "UPDATE integration_events SET last_error = ?, lease_until = ? WHERE id = ?",
                        (error, now + _RETRY_BACKOFF_SECONDS * int(row["attempts"]), event_id),
                    )
                    counts["retrying"] += 1
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    return counts


def _record_permanent_failure(
    connection: sqlite3.Connection, row: sqlite3.Row, error: str, now: int
) -> None:
    """Keep the user-visible state honest: a reminder whose Discord delivery
    failed says so in /reminders and in the app."""
    connection.execute(
        "UPDATE integration_events SET failed_at = ?, last_error = ?, lease_until = NULL WHERE id = ?",
        (now, error, row["id"]),
    )
    payload = loads_object(row["payload_json"])
    if row["kind"] == "arrival_reminder" and payload.get("reminder_id"):
        connection.execute(
            """
            UPDATE arrival_reminders SET last_delivery_error = ?, updated_at = ?
            WHERE id = ? AND account_id = ?
            """,
            (f"discord: {error}", now, payload["reminder_id"], row["account_id"]),
        )
        _mark_reminder_discord(connection, row, "failed", now)


def _mark_reminder_discord(connection: sqlite3.Connection, row: sqlite3.Row | None, status: str, now: int) -> None:
    """Record the Discord hand-off of the reminder occurrence this event is for."""
    if row is None or row["kind"] != "arrival_reminder" or row["account_id"] is None:
        return
    payload = loads_object(row["payload_json"])
    if not payload.get("reminder_id") or payload.get("fired_at") is None:
        return
    connection.execute(
        """
        UPDATE arrival_reminders SET last_discord_status = ?, last_discord_status_at = ?
        WHERE id = ? AND account_id = ? AND last_fired_at = ?
        """,
        (status, now, payload["reminder_id"], row["account_id"], payload["fired_at"]),
    )
