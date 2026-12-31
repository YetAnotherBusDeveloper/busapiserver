"""FCM installation ownership, opt-out, rotation and the temporary APNs handoff."""

from __future__ import annotations

import hashlib
import sqlite3
import time
from pathlib import Path
from uuid import uuid4

from app.db import get_connection

PLATFORMS = ("android", "ios", "web")


class RegistrationConflict(ValueError):
    """The token is already reserved; don't disclose the owner."""


class EnrollmentPaused(ValueError):
    """The primary has not admitted new iOS installations yet."""


def installation_hash(key: str | None) -> str | None:
    return hashlib.sha256(key.encode()).hexdigest() if key else None


def _apns_hash(digest: str, environment: str) -> str:
    return f"{environment}:{digest}"


def _forget(connection: sqlite3.Connection, token: str) -> None:
    connection.execute("DELETE FROM account_device_push WHERE token = ?", (token,))
    connection.execute("DELETE FROM announcement_push_tokens WHERE token = ?", (token,))


def register_apns_token(db_path: str | Path, *, token: str, environment: str) -> None:
    """An old TestFlight binary launched again: switch this exact pair back."""
    digest = hashlib.sha256(token.lower().encode()).hexdigest()
    with get_connection(db_path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            "SELECT token FROM announcement_push_tokens WHERE apns_hash = ?",
            (_apns_hash(digest, environment),),
        ).fetchone()
        if row:
            _forget(db, row["token"])
        db.execute(
            """INSERT INTO announcement_apns_tokens (token, environment, last_seen_ms, token_digest)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(token, environment) DO UPDATE SET last_seen_ms = excluded.last_seen_ms,
               token_digest = excluded.token_digest""",
            (token.lower(), environment, time.time_ns() // 1_000_000, digest),
        )


def register_announcement_push_token(
    db_path: str | Path,
    *,
    token: str,
    platform: str,
    user_agent: str | None,
    target_kind: str = "token",
    installation_key: str | None = None,
    apns_digest: str | None = None,
    environment: str | None = None,
    enabled: bool = True,
    login_id: int | None = None,
    admit_ios: bool = True,
) -> None:
    """One registration per installation. No account is ever assigned here.

    Older Android/Web clients have no installation key. They may refresh
    unclaimed tokens but can't overwrite or opt out a keyed installation.
    """
    token, platform = token.strip(), platform.strip().lower()
    if not token or platform not in PLATFORMS:
        raise ValueError("Invalid push registration.")
    owner = installation_hash(installation_key)
    apple = None
    if platform == "ios":
        if not owner or not apns_digest or not environment:
            raise ValueError("iOS requires an FCM target, installation key and APNs fingerprint.")
        apple = _apns_hash(apns_digest, environment)
    elif apns_digest or environment:
        raise ValueError("APNs metadata is iOS only.")
    if not enabled and not owner:
        raise ValueError("An installation key is required to opt out.")

    now = int(time.time())
    with get_connection(db_path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        if (
            apple
            and not admit_ios
            and not db.execute(
                "SELECT 1 FROM announcement_push_tokens WHERE installation_hash=? AND platform='ios'",
                (owner,),
            ).fetchone()
        ):
            raise EnrollmentPaused()
        current = db.execute(
            "SELECT installation_hash, platform, target_kind FROM announcement_push_tokens WHERE token = ?",
            (token,),
        ).fetchone()
        if current and current["target_kind"] != target_kind:
            raise RegistrationConflict()
        if current and current["installation_hash"]:
            if current["installation_hash"] != owner or current["platform"] != platform:
                raise RegistrationConflict()
        else:
            # Upgrading a pre-key registration must not let a different
            # login claim an already bound Android/Web token.
            bound = db.execute(
                "SELECT token_id, platform FROM account_device_push WHERE token = ?", (token,)
            ).fetchone()
            if bound and (bound["platform"] != platform or (owner and bound["token_id"] != login_id)):
                raise RegistrationConflict()

        if owner:
            for row in db.execute(
                """SELECT token, platform FROM announcement_push_tokens
                   WHERE (installation_hash = ? OR apns_hash = ?) AND token != ?""",
                (owner, apple, token),
            ).fetchall():
                if row["platform"] != platform:
                    raise RegistrationConflict()
                _forget(db, row["token"])
        if apple:
            # Delete only the matched legacy row. No raw APNs token arrives
            # on this endpoint, including on subsequent FID refreshes.
            db.execute(
                "DELETE FROM announcement_apns_tokens WHERE token_digest = ? AND environment = ?",
                (apns_digest, environment),
            )
        db.execute(
            """INSERT INTO announcement_push_tokens
               (token, platform, user_agent, created_at, last_seen_at, installation_hash, apns_hash, enabled, revision,
                target_kind)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(token) DO UPDATE SET platform=excluded.platform, user_agent=excluded.user_agent,
                   last_seen_at=excluded.last_seen_at, installation_hash=excluded.installation_hash,
                   apns_hash=excluded.apns_hash, enabled=excluded.enabled, revision=excluded.revision""",
            (
                token,
                platform,
                (user_agent or "").strip()[:512],
                now,
                now,
                owner,
                apple,
                enabled,
                uuid4().hex,
                target_kind,
            ),
        )


def unregister_installation(
    db_path: str | Path, key: str, *, account_only: bool = False, expected_fid: str | None = None
) -> None:
    """Works after permission loss even when the SDK cannot return an identifier."""
    with get_connection(db_path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            """SELECT token FROM announcement_push_tokens WHERE installation_hash = ?
               AND (? IS NULL OR (target_kind='fid' AND token=?))""",
            (installation_hash(key), expected_fid, expected_fid),
        ).fetchone()
        if row and account_only:
            db.execute("DELETE FROM account_device_push WHERE token=?", (row["token"],))
        elif row:
            _forget(db, row["token"])


def invalidate(db_path: str | Path, entry: dict) -> bool:
    """Only UNREGISTERED; guard both copies against concurrent re-registration."""
    with get_connection(db_path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        # Do not split ownership from a freshly rebound account. Either
        # revision changing (including a new binding since the snapshot)
        # supersedes the invalidation for the whole installation.
        found = False
        for table, key in (
            ("account_device_push", "account_revision"),
            ("announcement_push_tokens", "announcement_revision"),
        ):
            row = db.execute(f"SELECT revision FROM {table} WHERE token=?", (entry["token"],)).fetchone()
            if row is not None:
                if row["revision"] != entry.get(key):
                    return False
                found = True
        if found:
            _forget(db, entry["token"])
        return found
