"""Linking an external identity (a Discord user) to a YABus account.

Flow
----
1. The bot, authenticated as a service client, asks for a link code for the
   Discord user who ran ``/link``. The code is random, single-use, expires in
   ``integration_link_ttl_seconds`` and is stored only as a hash.
2. The user opens ``{AUTH_PUBLIC_BASE_URL}/account#discord_link=<code>`` (a
   fragment, so the code never reaches server or proxy logs), signs in to
   YABus and approves.
3. Approval requires the signed-in account to own the *same* Discord identity
   (``account_oauth_identities``). Someone forwarding their code to a victim
   therefore cannot get access to the victim's account: the victim's account
   does not hold the forwarder's Discord identity.

The result is a row in ``integration_links``; the bot can act for that Discord
user only while the link is active, and only within its scopes. Users revoke
links from the web account page or with ``/unlink``.

Outbound delivery (reminders and trip status DMed by the bot) is bound to the
link it was set up under, by id, and checked with :func:`authorized_link` both
when an event is queued and when the bot leases it. Revoking a link releases
everything riding on it (:func:`release_links`); linking again later creates a
new link, so nothing queued or configured under the old one comes back.
"""

from __future__ import annotations

import hashlib
import secrets
import sqlite3
from dataclasses import dataclass
from typing import Any

from app.auth_service import generate_snowflake
from app.config import Settings
from app.db import get_connection

from .common import IntegrationError, now_seconds
from .scopes import (
    SCOPE_DEVICES_READ,
    SCOPE_FAVORITES_READ,
    SCOPE_REMINDERS_WRITE,
    SCOPE_TRIPS_WRITE,
)

DISCORD_CLIENT_ID = "discord-bot"

# A Discord link is granted exactly these, as before: new scopes (trips:read,
# reminders:read, notifications:write) exist for MCP grants and never widen an
# existing link. The link's write scopes keep covering the list endpoints.
DEFAULT_SCOPES: tuple[str, ...] = (
    SCOPE_FAVORITES_READ,
    SCOPE_DEVICES_READ,
    SCOPE_TRIPS_WRITE,
    SCOPE_REMINDERS_WRITE,
)
SCOPE_DESCRIPTIONS = {
    SCOPE_FAVORITES_READ: "讀取雲端同步的收藏",
    SCOPE_DEVICES_READ: "列出已登入的裝置名稱，用於選擇要傳送行程的手機",
    SCOPE_TRIPS_WRITE: "請你的手機開始乘車追蹤（手機上仍需確認）",
    SCOPE_REMINDERS_WRITE: "建立與管理到站提醒",
}

# Recorded on events dropped and on reminders switched off by a revocation.
LINK_REVOKED_ERROR = "link_revoked"

# A Discord snowflake: 17-20 digits today; allow a little headroom.
_SNOWFLAKE_MAX_LEN = 21
# last_used_at is bookkeeping, not security; avoid a write on every request.
_LAST_USED_WRITE_INTERVAL = 300


@dataclass(frozen=True)
class IntegrationLink:
    id: int
    account_id: int
    client_id: str
    external_user_id: str
    external_name: str | None
    scopes: frozenset[str]
    created_at: int
    last_used_at: int | None


def normalize_discord_user_id(value: Any) -> str:
    text = f"{value or ''}".strip()
    if not text.isdigit() or len(text) > _SNOWFLAKE_MAX_LEN or text.startswith("0"):
        raise IntegrationError(400, "invalid_discord_user", "A Discord user ID must be a snowflake.")
    return text


def _hash_code(code: str) -> str:
    return hashlib.sha256(code.encode("utf-8")).hexdigest()


def _clean_name(value: Any) -> str | None:
    text = f"{value or ''}".strip()
    return text[:100] or None


def create_link_request(
    settings: Settings,
    *,
    client_id: str,
    external_user_id: str,
    external_name: str | None,
) -> dict[str, Any]:
    now = now_seconds()
    code = secrets.token_urlsafe(24)
    expires_at = now + max(60, settings.integration_link_ttl_seconds)
    with get_connection(settings.app_db_path) as connection:
        connection.execute("DELETE FROM integration_link_requests WHERE expires_at < ?", (now - 86400,))
        # One live code per external user: asking again replaces the old one.
        connection.execute(
            """
            UPDATE integration_link_requests
            SET used_at = ?
            WHERE client_id = ? AND external_user_id = ? AND used_at IS NULL
            """,
            (now, client_id, external_user_id),
        )
        connection.execute(
            """
            INSERT INTO integration_link_requests
                (code_hash, client_id, external_user_id, external_name, created_at, expires_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (_hash_code(code), client_id, external_user_id, _clean_name(external_name), now, expires_at),
        )
        connection.commit()
    return {
        "code": code,
        "url": f"{settings.auth_public_base_url}/account#discord_link={code}",
        "expires_at": expires_at,
        "scopes": list(DEFAULT_SCOPES),
    }


def _load_link_request(connection: sqlite3.Connection, code: str) -> sqlite3.Row:
    cleaned = (code or "").strip()
    if not cleaned or len(cleaned) > 200:
        raise IntegrationError(404, "link_code_invalid", "This link code is not valid.")
    row = connection.execute(
        "SELECT * FROM integration_link_requests WHERE code_hash = ?",
        (_hash_code(cleaned),),
    ).fetchone()
    if row is None or row["used_at"] is not None:
        raise IntegrationError(404, "link_code_invalid", "This link code is not valid or was already used.")
    if int(row["expires_at"]) < now_seconds():
        raise IntegrationError(410, "link_code_expired", "This link code has expired. Run /link again.")
    return row


def _account_owns_identity(
    connection: sqlite3.Connection, *, account_id: int, provider: str, provider_user_id: str
) -> bool:
    row = connection.execute(
        """
        SELECT 1 FROM account_oauth_identities
        WHERE provider = ? AND provider_user_id = ? AND account_id = ?
        """,
        (provider, provider_user_id, account_id),
    ).fetchone()
    return row is not None


def preview_link_request(settings: Settings, *, account_id: int, code: str) -> dict[str, Any]:
    with get_connection(settings.app_db_path) as connection:
        row = _load_link_request(connection, code)
        identity_matches = _account_owns_identity(
            connection,
            account_id=account_id,
            provider="discord",
            provider_user_id=row["external_user_id"],
        )
        existing = connection.execute(
            """
            SELECT account_id FROM integration_links
            WHERE client_id = ? AND external_user_id = ? AND revoked_at IS NULL
            """,
            (row["client_id"], row["external_user_id"]),
        ).fetchone()
    return {
        "client_id": row["client_id"],
        "client_name": "YABus Discord Bot",
        "discord_user_id": row["external_user_id"],
        "discord_name": row["external_name"],
        "expires_at": int(row["expires_at"]),
        "identity_matches": identity_matches,
        "already_linked_here": existing is not None and int(existing["account_id"]) == account_id,
        "linked_elsewhere": existing is not None and int(existing["account_id"]) != account_id,
        "scopes": [
            {"scope": scope, "description": SCOPE_DESCRIPTIONS[scope]} for scope in DEFAULT_SCOPES
        ],
    }


def approve_link_request(settings: Settings, *, account_id: int, code: str) -> IntegrationLink:
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            row = _load_link_request(connection, code)
            if not _account_owns_identity(
                connection,
                account_id=account_id,
                provider="discord",
                provider_user_id=row["external_user_id"],
            ):
                raise IntegrationError(
                    403,
                    "discord_identity_mismatch",
                    "Link this Discord account to your YABus account first (sign in with the same "
                    "Discord account that ran /link).",
                )
            connection.execute(
                "UPDATE integration_link_requests SET used_at = ? WHERE code_hash = ?",
                (now, row["code_hash"]),
            )
            existing = connection.execute(
                """
                SELECT * FROM integration_links
                WHERE client_id = ? AND external_user_id = ? AND revoked_at IS NULL
                """,
                (row["client_id"], row["external_user_id"]),
            ).fetchone()
            if existing is not None and int(existing["account_id"]) == account_id:
                # Approving again while this account's link is in force revokes
                # nothing: keep the link, and with it the reminders, trip
                # status and queued events bound to it.
                link_id = int(existing["id"])
                connection.execute(
                    """
                    UPDATE integration_links
                    SET external_name = COALESCE(?, external_name), scopes = ?
                    WHERE id = ?
                    """,
                    (row["external_name"], " ".join(DEFAULT_SCOPES), link_id),
                )
            else:
                if existing is not None:
                    # Held by another YABus account, which no longer owns this
                    # identity (this one does, checked above): that link ends
                    # here, together with everything that was riding on it.
                    _revoke_links(connection, [int(existing["id"])], now=now)
                link_id = generate_snowflake(settings)
                connection.execute(
                    """
                    INSERT INTO integration_links
                        (id, account_id, client_id, external_user_id, external_name, scopes, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        link_id,
                        account_id,
                        row["client_id"],
                        row["external_user_id"],
                        row["external_name"],
                        " ".join(DEFAULT_SCOPES),
                        now,
                    ),
                )
            link = _row_to_link(
                connection.execute("SELECT * FROM integration_links WHERE id = ?", (link_id,)).fetchone()
            )
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    return link


def _row_to_link(row: sqlite3.Row) -> IntegrationLink:
    return IntegrationLink(
        id=int(row["id"]),
        account_id=int(row["account_id"]),
        client_id=row["client_id"],
        external_user_id=row["external_user_id"],
        external_name=row["external_name"],
        scopes=frozenset((row["scopes"] or "").split()),
        created_at=int(row["created_at"]),
        last_used_at=int(row["last_used_at"]) if row["last_used_at"] is not None else None,
    )


def find_active_link(
    settings: Settings, *, client_id: str, external_user_id: str, touch: bool = True
) -> IntegrationLink | None:
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection:
        row = connection.execute(
            """
            SELECT l.* FROM integration_links l
            JOIN accounts a ON a.id = l.account_id
            WHERE l.client_id = ? AND l.external_user_id = ? AND l.revoked_at IS NULL
            """,
            (client_id, external_user_id),
        ).fetchone()
        if row is None:
            return None
        link = _row_to_link(row)
        # The link is only as good as the identity it was approved for: if the
        # Discord identity left this account (unlinked or merged away), stop.
        if not _account_owns_identity(
            connection, account_id=link.account_id, provider="discord", provider_user_id=external_user_id
        ):
            return None
        if touch and (link.last_used_at is None or now - link.last_used_at >= _LAST_USED_WRITE_INTERVAL):
            connection.execute(
                "UPDATE integration_links SET last_used_at = ? WHERE id = ?", (now, link.id)
            )
            connection.commit()
    return link


def list_links_for_account(settings: Settings, *, account_id: int) -> list[dict[str, Any]]:
    with get_connection(settings.app_db_path) as connection:
        rows = connection.execute(
            """
            SELECT * FROM integration_links
            WHERE account_id = ? AND revoked_at IS NULL
            ORDER BY created_at DESC
            """,
            (account_id,),
        ).fetchall()
        return [
            {**link_payload(_row_to_link(row)), "active": _account_owns_identity(
                connection, account_id=account_id, provider="discord", provider_user_id=row["external_user_id"]
            )}
            for row in rows
        ]


def link_payload(link: IntegrationLink) -> dict[str, Any]:
    return {
        "link_id": str(link.id),
        "client_id": link.client_id,
        "client_name": "YABus Discord Bot" if link.client_id == DISCORD_CLIENT_ID else link.client_id,
        "external_user_id": link.external_user_id,
        "external_name": link.external_name,
        "scopes": sorted(link.scopes),
        "created_at": link.created_at,
        "last_used_at": link.last_used_at,
    }


def _placeholders(values: list[Any]) -> str:
    return ",".join("?" for _ in values)


def _revoke_links(connection: sqlite3.Connection, link_ids: list[int], *, now: int) -> None:
    """Revoke and release, inside the caller's transaction."""
    if not link_ids:
        return
    connection.execute(
        f"""
        UPDATE integration_links SET revoked_at = ?
        WHERE id IN ({_placeholders(link_ids)}) AND revoked_at IS NULL
        """,
        (now, *link_ids),
    )
    release_links(connection, link_ids, now=now)


def _revoke_where(settings: Settings, where_sql: str, params: tuple[Any, ...]) -> bool:
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            link_ids = [
                int(row["id"])
                for row in connection.execute(
                    f"SELECT id FROM integration_links WHERE {where_sql} AND revoked_at IS NULL", params
                ).fetchall()
            ]
            _revoke_links(connection, link_ids, now=now)
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    return bool(link_ids)


def revoke_link(settings: Settings, *, account_id: int, link_id: int) -> bool:
    return _revoke_where(settings, "id = ? AND account_id = ?", (link_id, account_id))


def revoke_external_link(settings: Settings, *, client_id: str, external_user_id: str) -> bool:
    """Unlink requested from the external side (``/unlink``). Removing access is
    always safe to honour on the service's word; granting it never is."""
    return _revoke_where(
        settings, "client_id = ? AND external_user_id = ?", (client_id, external_user_id)
    )


def authorized_link(
    connection: sqlite3.Connection,
    *,
    link_id: int | None,
    client_id: str,
    account_id: int,
    scope: str,
) -> IntegrationLink | None:
    """The link, if it still lets ``client_id`` reach its external user on
    behalf of ``account_id`` for ``scope``: not revoked, the account still
    exists and still owns that external identity, and the scope was granted.

    Outbound delivery asks this when work is queued and again when the service
    leases it, so a revocation, merge or identity change in between wins.
    """
    if link_id is None:
        return None
    row = connection.execute(
        """
        SELECT l.* FROM integration_links l
        JOIN accounts a ON a.id = l.account_id
        WHERE l.id = ? AND l.client_id = ? AND l.account_id = ? AND l.revoked_at IS NULL
        """,
        (int(link_id), client_id, int(account_id)),
    ).fetchone()
    if row is None:
        return None
    link = _row_to_link(row)
    if scope not in link.scopes:
        return None
    if not _account_owns_identity(
        connection, account_id=link.account_id, provider="discord", provider_user_id=link.external_user_id
    ):
        return None
    return link


def active_discord_link(
    connection: sqlite3.Connection, *, account_id: int, scope: str
) -> IntegrationLink | None:
    """The account's Discord link in force for ``scope`` (for a channel the
    account chose from the app rather than through the bot)."""
    rows = connection.execute(
        """
        SELECT id FROM integration_links
        WHERE account_id = ? AND client_id = ? AND revoked_at IS NULL
        ORDER BY created_at DESC
        """,
        (account_id, DISCORD_CLIENT_ID),
    ).fetchall()
    for row in rows:
        link = authorized_link(
            connection, link_id=int(row["id"]), client_id=DISCORD_CLIENT_ID, account_id=account_id, scope=scope
        )
        if link is not None:
            return link
    return None


def release_links(connection: sqlite3.Connection, link_ids: list[int], *, now: int) -> None:
    """End everything riding on these links, inside the caller's transaction.

    * Undelivered events queued under them are dropped -- including one the
      service has leased right now: if that delivery fails it is not retried.
      (A message already being sent cannot be recalled.)
    * Reminders lose their Discord channel; one that had only Discord is
      switched off and says why. Their app push channel is untouched.
    * Unfinished requests cannot be opened from old notifications. Tracking
      already started stays local and is never remotely stopped.
    """
    ids = sorted({int(link_id) for link_id in link_ids})
    if not ids:
        return
    connection.execute(
        f"""UPDATE trip_requests SET status='cancelled', updated_at=?
            WHERE source_link_id IN ({_placeholders(ids)}) AND status IN ('pending','delivered','opened')""",
        (now, *ids),
    )
    connection.execute(
        f"""
        UPDATE integration_events
        SET failed_at = ?, last_error = ?, lease_until = NULL
        WHERE link_id IN ({_placeholders(ids)}) AND delivered_at IS NULL AND failed_at IS NULL
        """,
        (now, LINK_REVOKED_ERROR, *ids),
    )
    reminder_ids = [
        row["id"]
        for row in connection.execute(
            f"SELECT id FROM arrival_reminders WHERE discord_link_id IN ({_placeholders(ids)})", ids
        ).fetchall()
    ]
    detach_discord_reminders(connection, reminder_ids, now=now)


def detach_discord_reminders(connection: sqlite3.Connection, reminder_ids: list[str], *, now: int) -> None:
    """Remove the Discord channel from these reminders (their link is gone).

    A reminder that also pushes to the app keeps doing so. One that only had
    Discord keeps the channel on record but is switched off, with the reason in
    ``last_delivery_error``; turning it back on needs a link in force again.
    """
    for reminder_id in reminder_ids:
        row = connection.execute(
            "SELECT channels FROM arrival_reminders WHERE id = ?", (reminder_id,)
        ).fetchone()
        if row is None:
            continue
        remaining = [channel for channel in (row["channels"] or "").split(",") if channel and channel != "discord"]
        if remaining:
            connection.execute(
                """
                UPDATE arrival_reminders SET channels = ?, discord_link_id = NULL, updated_at = ?
                WHERE id = ?
                """,
                (",".join(remaining), now, reminder_id),
            )
        else:
            connection.execute(
                """
                UPDATE arrival_reminders
                SET enabled = 0, discord_link_id = NULL, last_delivery_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (f"discord: {LINK_REVOKED_ERROR}", now, reminder_id),
            )
