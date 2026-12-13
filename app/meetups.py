"""Explicit two-way pairing and one current, coarse transit snapshot per direction."""

from __future__ import annotations

import hashlib
import secrets
import sqlite3
import time
from contextlib import contextmanager
from typing import Iterator

from app.config import Settings
from app.db import get_connection, get_readonly_connection

PAIR_TTL = 300
MAX_FRIENDS = 50
VALID_MINUTES = (5, 15, 30)
_CLEAR_SNAPSHOT = "route_id=NULL, stop_id=NULL, shared_at=NULL, expires_at=NULL"


class MeetupError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


def _now() -> int:
    return int(time.time())


@contextmanager
def _write(settings: Settings) -> Iterator[tuple[sqlite3.Connection, int]]:
    # Check consent, time and revision *after* taking the writer lock. A queued
    # request must not race a stop, a disconnect or a second code redemption.
    with get_connection(settings.app_db_path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        yield db, _now()


def expire_meetups(settings: Settings) -> None:
    """Storage cleanup only. Authorization never relies on the sweeper running."""
    with _write(settings) as (db, now):
        if not settings.meetups_enabled:
            # A short disable/re-enable must not resurrect an active snapshot
            # or a pairing code. Keep only the mutually accepted relationships.
            db.execute("DELETE FROM meetup_codes")
            db.execute("DELETE FROM meetup_grants WHERE pending_until IS NOT NULL")
            db.execute(f"UPDATE meetup_grants SET {_CLEAR_SNAPSHOT}, revision=revision+1")
            return
        db.execute("DELETE FROM meetup_codes WHERE expires_at <= ?", (now,))
        db.execute("DELETE FROM meetup_grants WHERE pending_until <= ?", (now,))
        db.execute(f"UPDATE meetup_grants SET {_CLEAR_SNAPSHOT} WHERE expires_at <= ?", (now,))


def forget_account(db: sqlite3.Connection, account_id: int) -> None:
    # A merged login must not inherit someone else's previous consent.
    db.execute("DELETE FROM meetup_codes WHERE account_id=?", (account_id,))
    db.execute("DELETE FROM meetup_grants WHERE owner_id=? OR peer_id=?", (account_id, account_id))


def _digest(code: str) -> bytes:
    return hashlib.sha256(code.encode("utf-8")).digest()


def issue_code(settings: Settings, account_id: int) -> dict:
    # 128 random bits. This code can offer pairing, never read a location.
    code = secrets.token_urlsafe(16)
    with _write(settings) as (db, now):
        expires = now + PAIR_TTL
        db.execute(
            """INSERT INTO meetup_codes(account_id,digest,expires_at) VALUES (?,?,?)
               ON CONFLICT(account_id) DO UPDATE SET digest=excluded.digest, expires_at=excluded.expires_at""",
            (account_id, _digest(code), expires),
        )
    return {"code": code, "server_time": now, "expires_at": expires}


def approve(settings: Settings, account_id: int, code: str) -> dict:
    with _write(settings) as (db, now):
        row = db.execute(
            "SELECT account_id FROM meetup_codes WHERE digest=? AND expires_at>? AND account_id<>?",
            (_digest(code), now, account_id),
        ).fetchone()
        if row is None:
            raise MeetupError(404, "Pairing code unavailable.")
        peer = row["account_id"]
        db.execute("DELETE FROM meetup_codes WHERE account_id=?", (peer,))
        db.execute("DELETE FROM meetup_grants WHERE pending_until <= ?", (now,))
        if db.execute(
            "SELECT 1 FROM meetup_grants WHERE owner_id=? AND peer_id=?", (account_id, peer)
        ).fetchone():
            raise MeetupError(409, "Already approved.")
        count = db.execute(
            "SELECT count(*) FROM meetup_grants WHERE owner_id=?", (account_id,)
        ).fetchone()[0]
        if count >= MAX_FRIENDS:
            raise MeetupError(409, "Remove a contact before adding another.")

        # Each person must redeem the other's code. No discoverable inbox,
        # public identifier or unrequested connection on the other side.
        mutual = db.execute(
            """UPDATE meetup_grants SET pending_until=NULL, revision=revision+1
               WHERE owner_id=? AND peer_id=? AND pending_until>?""",
            (peer, account_id, now),
        ).rowcount == 1
        link_id = secrets.token_urlsafe(16)
        pending_until = None if mutual else now + PAIR_TTL
        db.execute(
            "INSERT INTO meetup_grants(owner_id,peer_id,link_id,pending_until) VALUES (?,?,?,?)",
            (account_id, peer, link_id, pending_until),
        )
    return {"link_id": link_id, "mutual": mutual, "pending_until": pending_until}


def contacts(settings: Settings, account_id: int) -> dict:
    with get_connection(settings.app_db_path) as db:
        rows = db.execute(
            """SELECT a.link_id, a.pending_until, a.revision, b.link_id AS peer_link,
                      a.route_id, a.stop_id, a.shared_at, a.expires_at,
                      b.route_id AS peer_route_id, b.stop_id AS peer_stop_id,
                      b.shared_at AS peer_shared_at, b.expires_at AS peer_expires_at
               FROM meetup_grants a LEFT JOIN meetup_grants b
                 ON b.owner_id=a.peer_id AND b.peer_id=a.owner_id
                    AND a.pending_until IS NULL AND b.pending_until IS NULL
               WHERE a.owner_id=? ORDER BY a.link_id""",
            (account_id,),
        ).fetchall()
    now = _now()

    def snapshot(row: sqlite3.Row, prefix: str) -> dict | None:
        if not row["peer_link"] or not row[prefix + "route_id"] or (row[prefix + "expires_at"] or 0) <= now:
            return None
        return {k: row[prefix + k] for k in ("route_id", "stop_id", "shared_at", "expires_at")}

    result = []
    for row in rows:
        if not row["peer_link"] and (row["pending_until"] or 0) <= now:
            continue
        # Compare this non-secret fingerprint in person. No account ID, OAuth
        # display name, email, or usable handle for the other account is exposed.
        fingerprint = None
        if row["peer_link"]:
            handles = sorted((row["link_id"], row["peer_link"]))
            fingerprint = _digest(":".join(handles)).hex()[:10].upper()
        result.append({
            "link_id": row["link_id"], "fingerprint": fingerprint,
            "mutual": bool(row["peer_link"]), "pending_until": row["pending_until"],
            "revision": row["revision"], "mine": snapshot(row, ""), "theirs": snapshot(row, "peer_"),
        })
    snapshots = [item[key] for item in result for key in ("mine", "theirs") if item[key]]
    if snapshots:
        # Names come only from the public catalog, never from the sender.
        with get_readonly_connection(settings.db_path) as db:
            for item in snapshots:
                if item["route_id"]:
                    route = db.execute("SELECT name FROM routes WHERE routeid=?", (item["route_id"],)).fetchone()
                    item["route_name"] = route[0] if route else None
                if item["stop_id"]:
                    item["stop_name"] = _stop_name(db, item["route_id"], item["stop_id"])
    return {"server_time": now, "contacts": result}


def _stop_name(db: sqlite3.Connection, route_id: str, stop_id: str) -> str | None:
    # A raw stop ID can be reused by different cities. Never choose an
    # arbitrary display name, even after a catalog change.
    names = db.execute(
        "SELECT DISTINCT name FROM stops WHERE stopid=? AND routeid=? LIMIT 2",
        (stop_id, route_id),
    ).fetchall()
    return names[0][0] if len(names) == 1 else None


def _known_transit(settings: Settings, route_id: str, stop_id: str | None) -> bool:
    # The same raw stop ID and name can occur in multiple cities. Always
    # require the public route ID, including for a selected boarding stop.
    if not route_id:
        return False
    with get_readonly_connection(settings.db_path) as db:
        if stop_id:
            return _stop_name(db, route_id, stop_id) is not None
        return db.execute("SELECT 1 FROM routes WHERE routeid=?", (route_id,)).fetchone() is not None


def share(
    settings: Settings, account_id: int, link_id: str, *, revision: int,
    route_id: str, stop_id: str | None, minutes: int,
) -> dict:
    if minutes not in VALID_MINUTES or not _known_transit(settings, route_id, stop_id):
        raise MeetupError(422, "Select a known public route or stop and a supported duration.")
    with _write(settings) as (db, now):
        expires = now + minutes * 60
        result = db.execute(
            """UPDATE meetup_grants SET route_id=?, stop_id=?, shared_at=?, expires_at=?, revision=revision+1
               WHERE owner_id=? AND link_id=? AND revision=? AND pending_until IS NULL
                 AND EXISTS (SELECT 1 FROM meetup_grants peer
                             WHERE peer.owner_id=meetup_grants.peer_id
                               AND peer.peer_id=meetup_grants.owner_id AND peer.pending_until IS NULL)""",
            (route_id, stop_id, now, expires, account_id, link_id, revision),
        )
        if not result.rowcount:
            raise MeetupError(409, "Share unavailable. Refresh your contacts.")
    return {"revision": revision + 1, "shared_at": now, "expires_at": expires}


def stop(settings: Settings, account_id: int, link_id: str | None = None) -> None:
    # Increment even when already empty, to invalidate every queued write.
    with _write(settings) as (db, _):
        db.execute(
            f"""UPDATE meetup_grants SET {_CLEAR_SNAPSHOT}, revision=revision+1
                WHERE owner_id=? AND (? IS NULL OR link_id=?)""",
            (account_id, link_id, link_id),
        )


def disconnect(settings: Settings, account_id: int, link_id: str) -> None:
    with _write(settings) as (db, _):
        row = db.execute(
            "SELECT peer_id FROM meetup_grants WHERE owner_id=? AND link_id=?", (account_id, link_id)
        ).fetchone()
        if row is not None:
            peer = row["peer_id"]
            db.execute(
                "DELETE FROM meetup_grants WHERE (owner_id=? AND peer_id=?) OR (owner_id=? AND peer_id=?)",
                (account_id, peer, peer, account_id),
            )
