"""Outbox of events a service client delivers (the Discord bot DMs users).

The bot long-polls :func:`lease_events`; every returned event is leased for
``LEASE_SECONDS`` and comes back if it is neither acked nor failed by then, so
delivery is at-least-once and survives a bot restart. Events carry an expiry:
an arrival reminder that could not be delivered within minutes is worthless
and is dropped rather than delivered late.

The bot needs only outbound connectivity (no public webhook endpoint), and on
a multi-server deployment the poll is forwarded to the primary like any other
app-data request.
"""

from __future__ import annotations

import sqlite3
import threading
from typing import Any

from app.config import Settings
from app.db import get_connection

from .common import dumps, loads_object, now_seconds

LEASE_SECONDS = 60
MAX_ATTEMPTS = 5
MAX_WAIT_SECONDS = 20  # stays below the replica->primary forwarding timeout (30 s)
_RETRY_BACKOFF_SECONDS = 15

_new_event = threading.Condition()


def enqueue_event(
    connection: sqlite3.Connection,
    *,
    client_id: str,
    external_user_id: str,
    account_id: int | None,
    kind: str,
    payload: dict[str, Any],
    ttl_seconds: int,
    dedupe_key: str | None = None,
) -> int | None:
    """Insert inside the caller's transaction; returns the id (None if deduped)."""
    now = now_seconds()
    cursor = connection.execute(
        """
        INSERT OR IGNORE INTO integration_events
            (client_id, external_user_id, account_id, kind, payload_json, dedupe_key,
             created_at, expires_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            client_id,
            external_user_id,
            account_id,
            kind,
            dumps(payload),
            dedupe_key,
            now,
            now + max(30, ttl_seconds),
        ),
    )
    return cursor.lastrowid if cursor.rowcount else None


def notify_new_events() -> None:
    with _new_event:
        _new_event.notify_all()


def _lease(settings: Settings, *, client_id: str, limit: int) -> list[dict[str, Any]]:
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            # Housekeeping: undeliverable or finished rows older than a day go.
            connection.execute(
                """
                DELETE FROM integration_events
                WHERE (delivered_at IS NOT NULL OR failed_at IS NOT NULL OR expires_at < ?)
                  AND created_at < ?
                """,
                (now, now - 86400),
            )
            rows = connection.execute(
                """
                SELECT * FROM integration_events
                WHERE client_id = ?
                  AND delivered_at IS NULL AND failed_at IS NULL
                  AND expires_at >= ?
                  AND (lease_until IS NULL OR lease_until < ?)
                ORDER BY id
                LIMIT ?
                """,
                (client_id, now, now, limit),
            ).fetchall()
            ids = [int(row["id"]) for row in rows]
            if ids:
                placeholders = ",".join("?" for _ in ids)
                connection.execute(
                    f"""
                    UPDATE integration_events
                    SET lease_until = ?, attempts = attempts + 1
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
    now = now_seconds()
    counts = {"delivered": 0, "failed": 0, "retrying": 0}
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            for event_id in delivered:
                cursor = connection.execute(
                    """
                    UPDATE integration_events SET delivered_at = ?, lease_until = NULL
                    WHERE id = ? AND client_id = ? AND delivered_at IS NULL
                    """,
                    (now, int(event_id), client_id),
                )
                counts["delivered"] += cursor.rowcount
            for item in failed:
                event_id = int(item["id"])
                error = f"{item.get('error') or 'delivery failed'}"[:300]
                row = connection.execute(
                    "SELECT * FROM integration_events WHERE id = ? AND client_id = ?",
                    (event_id, client_id),
                ).fetchone()
                if row is None or row["delivered_at"] is not None:
                    continue
                permanent = bool(item.get("permanent")) or int(row["attempts"]) >= MAX_ATTEMPTS
                if permanent:
                    connection.execute(
                        """
                        UPDATE integration_events
                        SET failed_at = ?, last_error = ?, lease_until = NULL
                        WHERE id = ?
                        """,
                        (now, error, event_id),
                    )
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
    payload = loads_object(row["payload_json"])
    if row["kind"] == "arrival_reminder" and payload.get("reminder_id"):
        connection.execute(
            """
            UPDATE arrival_reminders SET last_delivery_error = ?, updated_at = ?
            WHERE id = ? AND account_id = ?
            """,
            (f"discord: {error}", now, payload["reminder_id"], row["account_id"]),
        )
