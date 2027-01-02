"""Explicit arrival reminders: "tell me when route 300 is 5 minutes from my stop".

One implementation for every client: reminders are stored and evaluated here
(on the primary, by :mod:`app.integrations.engine`) and delivered through the
channels the user chose -- a Discord DM (via the bot's outbox) and/or a push
to their YABus devices. The app's habit-based smart notifications stay on the
device (they depend on the device's location); explicit reminders need no
location at all, only the stop the user picked.

Rules
-----
* A reminder is either **recurring** (weekdays + a time window, Taiwan time)
  or **once**: active from now for up to three hours, or a single window on a
  date up to seven days ahead (``once_from`` .. ``once_until``).
* Reminders created through an MCP client record it (``source='mcp'``,
  ``source_grant_id``) but do not depend on it: they are the user's reminders
  and keep running after the authorization ends (see ``mcp_access``).
* Each channel's latest hand-off is kept apart from whether it fired:
  ``last_app_push_status`` (``sent`` = accepted by FCM, not a device receipt)
  and ``last_discord_status`` (``queued`` / ``delivered`` / ``failed``).
* It fires at most once per occurrence (per window per day, or once): ETA
  estimates jump around, and a reminder that fires, un-fires and fires again
  is worse than useless.
* Only fresh realtime data counts. A stale or missing estimate never fires a
  reminder; it shows up as the reminder's status instead (``no_realtime``).
* If delivery to Discord fails permanently (DMs closed, no mutual server) the
  reminder records it (``last_delivery_error``) so the user can see why.
* The Discord channel is bound to the integration link it was set up with
  (``discord_link_id``). Revoking that link removes the channel (see
  :func:`app.integrations.links.release_links`); app push keeps working.
"""

from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from app.config import Settings
from app.db import get_connection
from app.logging_utils import get_logger
from app.sync_realtime import REALTIME_MAX_AGE_SECONDS, STALE_REASON_STOP_AGE

from .actors import AccountActor, assert_still_authorized
from .common import IntegrationError, dumps, loads_object, new_public_id, now_seconds
from .events import enqueue_event, notify_new_events
from .links import (
    DISCORD_CLIENT_ID,
    LINK_REVOKED_ERROR,
    SCOPE_REMINDERS_WRITE,
    IntegrationLink,
    active_discord_link,
    authorized_link,
    detach_discord_reminders,
)
from .push import PushResult, device_push_entries, send_to_devices
from .transit import app_route_path, describe_stops

LOGGER = get_logger("integrations.reminders")

TAIPEI = timezone(timedelta(hours=8))
CHANNELS = ("discord", "app")
MAX_REMINDERS_PER_ACCOUNT = 20
MAX_ONCE_MINUTES = 180
MAX_ONCE_DAYS_AHEAD = 7
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MIN_THRESHOLD_MINUTES = 1
MAX_THRESHOLD_MINUTES = 30
_EVENT_TTL_SECONDS = 600
_TIME_RE = re.compile(r"^(\d{1,2}):(\d{2})$")

SnapshotProvider = Callable[[str], dict[str, Any]]
BatchSnapshotProvider = Callable[[list[str]], dict[str, dict[str, Any]]]


def _parse_hhmm(value: Any, field: str) -> int:
    match = _TIME_RE.fullmatch(f"{value or ''}".strip())
    if not match:
        raise IntegrationError(422, "invalid_schedule", f"{field} must look like 07:30.")
    hour, minute = int(match.group(1)), int(match.group(2))
    if hour > 23 or minute > 59:
        raise IntegrationError(422, "invalid_schedule", f"{field} is not a valid time.")
    return hour * 60 + minute


def _format_minute(value: int | None) -> str | None:
    if value is None:
        return None
    return f"{value // 60:02d}:{value % 60:02d}"


@dataclass(frozen=True)
class Schedule:
    weekdays: tuple[int, ...] | None
    window_start: int | None
    window_end: int | None
    once_until: int | None
    # A one-time window that starts later (``{date, start, end}``). None keeps
    # the original meaning of a one-time reminder: active from creation.
    once_from: int | None = None


def _parse_once_window(raw: dict[str, Any], *, now: int) -> Schedule:
    text = f"{raw.get('date') or ''}".strip()
    if not _DATE_RE.fullmatch(text):
        raise IntegrationError(422, "invalid_schedule", "date must look like 2027-01-31.")
    try:
        day = datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=TAIPEI)
    except ValueError:
        raise IntegrationError(422, "invalid_schedule", "date is not a valid day.") from None
    start = _parse_hhmm(raw.get("start"), "start")
    end = _parse_hhmm(raw.get("end"), "end")
    if end <= start:
        raise IntegrationError(422, "invalid_schedule", "end must be after start (same day).")
    if end - start > 6 * 60:
        raise IntegrationError(422, "invalid_schedule", "A window can be at most 6 hours long.")
    once_from = int((day + timedelta(minutes=start)).timestamp())
    once_until = int((day + timedelta(minutes=end)).timestamp())
    if once_until <= now:
        raise IntegrationError(422, "invalid_schedule", "That window has already ended.")
    if once_from > now + MAX_ONCE_DAYS_AHEAD * 86400:
        raise IntegrationError(
            422, "invalid_schedule", f"A one-time window can start at most {MAX_ONCE_DAYS_AHEAD} days ahead."
        )
    return Schedule(weekdays=None, window_start=None, window_end=None, once_until=once_until,
                    once_from=max(once_from, now))


def parse_schedule(raw: Any, *, now: int) -> Schedule:
    if not isinstance(raw, dict):
        raise IntegrationError(422, "invalid_schedule", "schedule must be an object.")
    if "date" in raw:
        return _parse_once_window(raw, now=now)
    if "once_minutes" in raw:
        minutes = raw["once_minutes"]
        if not isinstance(minutes, int) or isinstance(minutes, bool) or not 5 <= minutes <= MAX_ONCE_MINUTES:
            raise IntegrationError(
                422, "invalid_schedule", f"once_minutes must be between 5 and {MAX_ONCE_MINUTES}."
            )
        return Schedule(weekdays=None, window_start=None, window_end=None, once_until=now + minutes * 60)
    weekdays = raw.get("weekdays")
    if (
        not isinstance(weekdays, list)
        or not weekdays
        or any(not isinstance(day, int) or isinstance(day, bool) or not 1 <= day <= 7 for day in weekdays)
    ):
        raise IntegrationError(422, "invalid_schedule", "weekdays must list days 1 (Mon) to 7 (Sun).")
    start = _parse_hhmm(raw.get("start"), "start")
    end = _parse_hhmm(raw.get("end"), "end")
    if end <= start:
        raise IntegrationError(422, "invalid_schedule", "end must be after start (same day).")
    if end - start > 6 * 60:
        raise IntegrationError(422, "invalid_schedule", "A window can be at most 6 hours long.")
    return Schedule(
        weekdays=tuple(sorted(set(weekdays))), window_start=start, window_end=end, once_until=None
    )


def _normalize_channels(raw: Any) -> tuple[str, ...]:
    if not isinstance(raw, list) or not raw:
        raise IntegrationError(422, "invalid_channels", "Choose at least one channel: discord, app.")
    channels = []
    for item in raw:
        value = f"{item}".strip().lower()
        if value not in CHANNELS:
            raise IntegrationError(422, "invalid_channels", f"Unknown channel {item!r}.")
        if value not in channels:
            channels.append(value)
    return tuple(channels)


def _normalize_threshold(raw: Any) -> int:
    if not isinstance(raw, int) or isinstance(raw, bool):
        raise IntegrationError(422, "invalid_threshold", "threshold_minutes must be an integer.")
    if not MIN_THRESHOLD_MINUTES <= raw <= MAX_THRESHOLD_MINUTES:
        raise IntegrationError(
            422,
            "invalid_threshold",
            f"threshold_minutes must be {MIN_THRESHOLD_MINUTES}-{MAX_THRESHOLD_MINUTES}.",
        )
    return raw


def reminder_state(row: sqlite3.Row) -> str:
    """One word for what the reminder is doing, derived from stored fields:
    ``active``, ``paused`` (switched off by the user), ``completed`` (a
    one-time reminder that fired), ``expired`` (a one-time window ended without
    firing) or ``disabled`` (its only channel, Discord, was unlinked)."""
    if row["enabled"]:
        return "active"
    if row["once_until"] is not None and row["last_status"] == "expired":
        return "expired"
    if row["once_until"] is not None and row["last_occurrence"] == "once":
        return "completed"
    if (row["last_delivery_error"] or "") == f"discord: {LINK_REVOKED_ERROR}":
        return "disabled"
    return "paused"


def _delivery(status: str | None, at: int | None) -> dict[str, Any] | None:
    return {"status": status, "at": int(at) if at is not None else None} if status else None


def _reminder_payload(row: sqlite3.Row) -> dict[str, Any]:
    details = loads_object(row["details_json"])
    weekdays = [int(day) for day in (row["weekdays"] or "").split(",") if day]
    schedule: dict[str, Any]
    if row["once_until"] is not None:
        schedule = {
            "type": "once",
            "until": int(row["once_until"]),
            "from": int(row["once_from"]) if row["once_from"] is not None else None,
        }
    else:
        schedule = {
            "type": "weekly",
            "weekdays": weekdays,
            "start": _format_minute(row["window_start_minute"]),
            "end": _format_minute(row["window_end_minute"]),
            "timezone": "Asia/Taipei",
        }
    return {
        "reminder_id": row["id"],
        "routeid": row["routeid"],
        "pathid": int(row["pathid"]),
        "stopid": row["stopid"],
        "route_name": details.get("route_name"),
        "path_name": details.get("path_name"),
        "stop_name": details.get("stop_name"),
        "app_link": details.get("app_link"),
        "threshold_minutes": int(row["threshold_minutes"]),
        "schedule": schedule,
        "channels": (row["channels"] or "").split(","),
        "enabled": bool(row["enabled"]),
        "state": reminder_state(row),
        "source": row["source_client"] or "app",
        "source_name": details.get("source_name"),
        "created_at": int(row["created_at"]),
        "updated_at": int(row["updated_at"]),
        "last_fired_at": int(row["last_fired_at"]) if row["last_fired_at"] is not None else None,
        "last_status": row["last_status"],
        "last_status_at": int(row["last_status_at"]) if row["last_status_at"] is not None else None,
        "last_delivery_error": row["last_delivery_error"],
        # The latest hand-off per channel. app "sent" = accepted by FCM (not a
        # device receipt); discord "queued" = waiting for the bot, "delivered"
        # = Discord accepted the DM.
        "delivery": {
            "app": _delivery(row["last_app_push_status"], row["last_app_push_at"]),
            "discord": _delivery(row["last_discord_status"], row["last_discord_status_at"]),
        },
    }


def _split_channels(raw: str | None) -> list[str]:
    return [channel for channel in (raw or "").split(",") if channel]


def _resolve_discord_link(
    connection: sqlite3.Connection, actor: AccountActor, channels: tuple[str, ...] | list[str]
) -> IntegrationLink | None:
    """The link a Discord channel is bound to, checked inside the write
    transaction so a concurrent revocation cannot slip in between."""
    if "discord" not in channels:
        return None
    if actor.kind == "service" and actor.client_id == DISCORD_CLIENT_ID and actor.link is not None:
        link = authorized_link(
            connection,
            link_id=actor.link.id,
            client_id=DISCORD_CLIENT_ID,
            account_id=actor.account_id,
            scope=SCOPE_REMINDERS_WRITE,
        )
    else:
        link = active_discord_link(connection, account_id=actor.account_id, scope=SCOPE_REMINDERS_WRITE)
    if link is None:
        raise IntegrationError(
            422, "discord_not_linked", "Link the YABus Discord bot (/link) to receive reminders on Discord."
        )
    return link


def preview_reminder(
    settings: Settings, *, actor: AccountActor, body: dict[str, Any], now: int | None = None
) -> dict[str, Any]:
    """Validate a new reminder without writing anything: route, direction,
    stop, threshold, schedule, channels, and whether a Discord channel has a
    link in force. Names come from the server's static data."""
    now = now_seconds() if now is None else now
    try:
        pathid = int(body.get("pathid"))
    except (TypeError, ValueError):
        raise IntegrationError(422, "invalid_route", "pathid must be an integer.") from None
    stopid = f"{body.get('stopid') or ''}".strip()
    if not stopid:
        raise IntegrationError(422, "invalid_route", "stopid is required.")
    threshold = _normalize_threshold(body.get("threshold_minutes"))
    schedule = parse_schedule(body.get("schedule"), now=now)
    channels = _normalize_channels(body.get("channels"))
    described = describe_stops(settings, routeid=f"{body.get('routeid') or ''}", pathid=pathid, stopids=[stopid])
    stop = described["stops"][0]
    warnings = []
    if "app" in channels and not device_push_entries(settings, account_id=actor.account_id):
        warnings.append("no_push_device")
    if "discord" in channels:
        with get_connection(settings.app_db_path) as connection:
            _resolve_discord_link(connection, actor, channels)
    return {
        "pathid": pathid,
        "threshold": threshold,
        "schedule": schedule,
        "channels": channels,
        "described": described,
        "stop": stop,
        "warnings": warnings,
    }


def _find_identical(
    connection: sqlite3.Connection, *, account_id: int, routeid: str, pathid: int, stopid: str,
    threshold: int, schedule: Schedule, channels: tuple[str, ...], now: int,
) -> sqlite3.Row | None:
    """An enabled reminder that already does exactly this (a retried or
    repeated request must not create a second one)."""
    for row in connection.execute(
        """SELECT * FROM arrival_reminders WHERE account_id = ? AND enabled = 1 AND routeid = ?
           AND pathid = ? AND stopid = ? AND threshold_minutes = ?""",
        (account_id, routeid, pathid, stopid, threshold),
    ).fetchall():
        if sorted(_split_channels(row["channels"])) != sorted(channels):
            continue
        if schedule.once_until is None:
            if (
                row["once_until"] is None
                and row["weekdays"] == ",".join(str(day) for day in schedule.weekdays or ())
                and row["window_start_minute"] == schedule.window_start
                and row["window_end_minute"] == schedule.window_end
            ):
                return row
        elif row["once_until"] is not None and int(row["once_until"]) > now:
            # Duration-based reminders are active immediately. Compare the
            # remaining windows, not NULL as a wildcard for a future start.
            existing_start = max(now, int(row["once_from"])) if row["once_from"] is not None else now
            requested_start = max(now, schedule.once_from) if schedule.once_from is not None else now
            if existing_start == requested_start and abs(int(row["once_until"]) - schedule.once_until) <= 300:
                return row
    return None


def create_reminder(
    settings: Settings, *, actor: AccountActor, body: dict[str, Any], dedupe: bool = False
) -> dict[str, Any]:
    now = now_seconds()
    checked = preview_reminder(settings, actor=actor, body=body, now=now)
    pathid, threshold, schedule, channels = (
        checked["pathid"], checked["threshold"], checked["schedule"], checked["channels"],
    )
    described, stop, warnings = checked["described"], checked["stop"], checked["warnings"]

    details = {
        "route_name": described["route_name"],
        "path_name": described["path_name"],
        "stop_name": stop["name"],
        "app_link": app_route_path(described["routeid"], pathid=pathid, stopid=stop["stopid"]),
    }
    if actor.kind == "mcp":
        details["source_name"] = actor.client_name
    reminder_id = new_public_id("rem")
    duplicate = False
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            assert_still_authorized(connection, actor, SCOPE_REMINDERS_WRITE)
            existing = _find_identical(
                connection, account_id=actor.account_id, routeid=described["routeid"], pathid=pathid,
                stopid=stop["stopid"], threshold=threshold, schedule=schedule, channels=channels, now=now,
            ) if dedupe else None
            if existing is not None:
                reminder_id, duplicate = existing["id"], True
                connection.commit()
            else:
                count = connection.execute(
                    "SELECT COUNT(*) AS c FROM arrival_reminders WHERE account_id = ?", (actor.account_id,)
                ).fetchone()["c"]
                if count >= MAX_REMINDERS_PER_ACCOUNT:
                    raise IntegrationError(
                        409,
                        "reminder_limit",
                        f"You already have {MAX_REMINDERS_PER_ACCOUNT} reminders; delete one first.",
                    )
                discord_link = _resolve_discord_link(connection, actor, channels)
                connection.execute(
                    """
                    INSERT INTO arrival_reminders
                        (id, account_id, routeid, pathid, stopid, details_json, threshold_minutes,
                         weekdays, window_start_minute, window_end_minute, once_until, once_from, channels,
                         discord_link_id, enabled, source_client, source_grant_id, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                    """,
                    (
                        reminder_id,
                        actor.account_id,
                        described["routeid"],
                        pathid,
                        stop["stopid"],
                        dumps(details),
                        threshold,
                        ",".join(str(day) for day in schedule.weekdays) if schedule.weekdays else None,
                        schedule.window_start,
                        schedule.window_end,
                        schedule.once_until,
                        schedule.once_from,
                        ",".join(channels),
                        discord_link.id if discord_link is not None else None,
                        actor.source_client,
                        actor.grant_id if actor.kind == "mcp" else None,
                        now,
                        now,
                    ),
                )
                connection.commit()
        except Exception:
            connection.rollback()
            raise
        row = connection.execute("SELECT * FROM arrival_reminders WHERE id = ?", (reminder_id,)).fetchone()
    payload = _reminder_payload(row)
    payload["warnings"] = warnings
    if dedupe:
        payload["duplicate"] = duplicate
    return payload


def list_reminders(settings: Settings, *, account_id: int) -> list[dict[str, Any]]:
    with get_connection(settings.app_db_path) as connection:
        rows = connection.execute(
            "SELECT * FROM arrival_reminders WHERE account_id = ? ORDER BY created_at",
            (account_id,),
        ).fetchall()
    return [_reminder_payload(row) for row in rows]


def _load_own(connection: sqlite3.Connection, *, account_id: int, reminder_id: str) -> sqlite3.Row:
    row = connection.execute(
        "SELECT * FROM arrival_reminders WHERE id = ? AND account_id = ?", (reminder_id, account_id)
    ).fetchone()
    if row is None:
        raise IntegrationError(404, "reminder_not_found", "Reminder not found.")
    return row


def update_reminder(
    settings: Settings, *, actor: AccountActor, reminder_id: str, body: dict[str, Any]
) -> dict[str, Any]:
    now = now_seconds()
    updates: dict[str, Any] = {}
    if "enabled" in body:
        if not isinstance(body["enabled"], bool):
            raise IntegrationError(422, "invalid_enabled", "enabled must be a boolean.")
        updates["enabled"] = 1 if body["enabled"] else 0
    if "threshold_minutes" in body:
        updates["threshold_minutes"] = _normalize_threshold(body["threshold_minutes"])
    new_channels: tuple[str, ...] | None = None
    if "channels" in body:
        new_channels = _normalize_channels(body["channels"])
        updates["channels"] = ",".join(new_channels)
    if "schedule" in body:
        schedule = parse_schedule(body["schedule"], now=now)
        updates.update(
            weekdays=",".join(str(day) for day in schedule.weekdays) if schedule.weekdays else None,
            window_start_minute=schedule.window_start,
            window_end_minute=schedule.window_end,
            once_until=schedule.once_until,
            once_from=schedule.once_from,
            last_occurrence=None,
        )
    if not updates:
        raise IntegrationError(422, "nothing_to_update", "No supported fields to update.")
    if updates.get("enabled") == 1:
        updates["last_delivery_error"] = None
    updates["updated_at"] = now
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            assert_still_authorized(connection, actor, SCOPE_REMINDERS_WRITE)
            current = _load_own(connection, account_id=actor.account_id, reminder_id=reminder_id)
            if new_channels is not None:
                link = _resolve_discord_link(connection, actor, new_channels)
                updates["discord_link_id"] = link.id if link is not None else None
            elif updates.get("enabled") == 1 and "discord" in _split_channels(current["channels"]):
                # Turning a reminder back on re-checks its Discord channel: one
                # whose link was revoked is bound to the link in force now, or
                # refused -- it is never left pointing at the old one.
                if authorized_link(
                    connection,
                    link_id=current["discord_link_id"],
                    client_id=DISCORD_CLIENT_ID,
                    account_id=actor.account_id,
                    scope=SCOPE_REMINDERS_WRITE,
                ) is None:
                    link = _resolve_discord_link(connection, actor, _split_channels(current["channels"]))
                    updates["discord_link_id"] = link.id if link is not None else None
            assignments = ", ".join(f"{column} = ?" for column in updates)
            connection.execute(
                f"UPDATE arrival_reminders SET {assignments} WHERE id = ? AND account_id = ?",
                (*updates.values(), reminder_id, actor.account_id),
            )
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        row = _load_own(connection, account_id=actor.account_id, reminder_id=reminder_id)
    return _reminder_payload(row)


def schedule_view(schedule: Schedule) -> dict[str, Any]:
    """A parsed schedule in the same shape reminder payloads use."""
    if schedule.once_until is not None:
        return {"type": "once", "until": schedule.once_until, "from": schedule.once_from}
    return {
        "type": "weekly",
        "weekdays": list(schedule.weekdays or ()),
        "start": _format_minute(schedule.window_start),
        "end": _format_minute(schedule.window_end),
        "timezone": "Asia/Taipei",
    }


def preview_update(
    settings: Settings, *, actor: AccountActor, reminder_id: str, body: dict[str, Any]
) -> dict[str, Any]:
    """Validate an update without writing: the reminder as it is and what would change."""
    now = now_seconds()
    changes: dict[str, Any] = {}
    if "enabled" in body:
        if not isinstance(body["enabled"], bool):
            raise IntegrationError(422, "invalid_enabled", "enabled must be a boolean.")
        changes["enabled"] = body["enabled"]
    if "threshold_minutes" in body:
        changes["threshold_minutes"] = _normalize_threshold(body["threshold_minutes"])
    if "channels" in body:
        changes["channels"] = list(_normalize_channels(body["channels"]))
    if "schedule" in body:
        changes["schedule"] = schedule_view(parse_schedule(body["schedule"], now=now))
    if not changes:
        raise IntegrationError(422, "nothing_to_update", "No supported fields to update.")
    current = get_reminder(settings, account_id=actor.account_id, reminder_id=reminder_id)
    channels = changes.get("channels", current["channels"])
    if "discord" in channels and ("channels" in changes or changes.get("enabled") is True):
        with get_connection(settings.app_db_path) as connection:
            _resolve_discord_link(connection, actor, channels)
    return {"current": current, "changes": changes}


def get_reminder(settings: Settings, *, account_id: int, reminder_id: str) -> dict[str, Any]:
    with get_connection(settings.app_db_path) as connection:
        return _reminder_payload(_load_own(connection, account_id=account_id, reminder_id=reminder_id))


def delete_reminder(
    settings: Settings, *, account_id: int, reminder_id: str, actor: AccountActor | None = None
) -> None:
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            if actor is not None:
                assert_still_authorized(connection, actor, SCOPE_REMINDERS_WRITE)
            _load_own(connection, account_id=account_id, reminder_id=reminder_id)
            connection.execute(
                "DELETE FROM arrival_reminders WHERE id = ? AND account_id = ?", (reminder_id, account_id)
            )
            connection.commit()
        except Exception:
            connection.rollback()
            raise


# --- evaluation -----------------------------------------------------------


@dataclass(frozen=True)
class StopEstimate:
    status: str  # "eta" | "no_realtime" | "message"
    seconds: int | None = None
    message: str | None = None


def _recent_age(timestamp: Any, now: int) -> int | None:
    """Use the realtime service's observation lifetime and clock-skew allowance."""
    try:
        age = now - int(timestamp)
    except (TypeError, ValueError, OverflowError):
        return None
    return max(0, age) if -15 <= age <= REALTIME_MAX_AGE_SECONDS else None


def estimate_for_stop(snapshot: dict[str, Any] | None, *, pathid: int, stopid: str, now: int) -> StopEstimate:
    """The soonest fresh arrival estimate for one stop of a realtime snapshot."""
    # Only a warning caused solely by old stops allows per-stop evaluation.
    # Expired previews, failed refreshes and unqualified stale data never do.
    if not snapshot or (snapshot.get("stale") and snapshot.get("stale_reason") != STALE_REASON_STOP_AGE):
        return StopEstimate("no_realtime")
    bucket = None
    for path in snapshot.get("paths") or []:
        if not isinstance(path, dict) or path.get("pathid") != pathid:
            continue
        for stop in path.get("stops") or []:
            if isinstance(stop, dict) and str(stop.get("stopid")) == str(stopid):
                bucket = stop
                break
    if bucket is None:
        return StopEstimate("no_realtime")

    # Route-wide updated_at may belong to a different stop or be the time
    # the snapshot was assembled. Do not promote an undated stop to fresh.
    updated_at = bucket.get("updated_at")
    if _recent_age(updated_at, now) is None:
        return StopEstimate("no_realtime")

    candidates: list[int] = []
    for value in [bucket.get("eta")] + [entry.get("eta") for entry in bucket.get("etas") or [] if isinstance(entry, dict)]:
        try:
            if value is not None:
                candidates.append(int(value))
        except (TypeError, ValueError):
            continue
    if candidates:
        # The realtime service already adjusts ETAs to ``eta_reference_at``
        # (when the snapshot was built); ``updated_at`` is the upstream source
        # time and only decides freshness. Count down from the reference.
        reference = bucket.get("eta_reference_at", snapshot.get("eta_reference_at", updated_at))
        elapsed = _recent_age(reference, now)
        if elapsed is None:
            return StopEstimate("no_realtime")
        return StopEstimate("eta", seconds=max(0, min(candidates) - elapsed))
    message = f"{bucket.get('message') or ''}".strip()
    if message:
        return StopEstimate("message", message=message)
    return StopEstimate("no_realtime")


def _occurrence(row: sqlite3.Row, local_now: datetime, now: int) -> str | None:
    """The occurrence key if the reminder is active right now, else None."""
    if row["once_until"] is not None:
        if row["once_from"] is not None and now < int(row["once_from"]):
            return None  # a one-time window that has not started yet
        return "once" if now <= int(row["once_until"]) else None
    weekdays ={int(day) for day in (row["weekdays"] or "").split(",") if day}
    minute = local_now.hour * 60 + local_now.minute
    if local_now.isoweekday() not in weekdays:
        return None
    if row["window_start_minute"] is None or row["window_end_minute"] is None:
        return None
    if not int(row["window_start_minute"]) <= minute <= int(row["window_end_minute"]):
        return None
    return local_now.date().isoformat()


def _queue_discord(
    connection: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    kind: str,
    payload: dict[str, Any],
    dedupe_key: str,
    now: int,
) -> bool:
    """Queue the Discord DM for a reminder, inside the evaluation transaction.

    Reads the reminder's channel binding again here: ``row`` was loaded before
    the realtime fetch and a revocation may have happened since. A binding
    that is no longer in force (link revoked, account merged away, identity
    gone) queues nothing and removes the reminder's Discord channel.
    """
    current = connection.execute(
        "SELECT channels, discord_link_id FROM arrival_reminders WHERE id = ?", (row["id"],)
    ).fetchone()
    if current is None or "discord" not in _split_channels(current["channels"]):
        return False
    account_id = int(row["account_id"])
    link = authorized_link(
        connection,
        link_id=current["discord_link_id"],
        client_id=DISCORD_CLIENT_ID,
        account_id=account_id,
        scope=SCOPE_REMINDERS_WRITE,
    )
    if link is None:
        detach_discord_reminders(connection, [row["id"]], now=now)
        return False
    event_id = enqueue_event(
        connection,
        client_id=DISCORD_CLIENT_ID,
        link_id=link.id,
        account_id=account_id,
        kind=kind,
        payload=payload,
        ttl_seconds=_EVENT_TTL_SECONDS,
        dedupe_key=dedupe_key,
    )
    return event_id is not None


@dataclass
class EvaluationResult:
    evaluated: int = 0
    fired: int = 0
    expired: int = 0


def evaluate_reminders(
    settings: Settings,
    snapshot_provider: SnapshotProvider | None = None,
    *,
    batch_snapshot_provider: BatchSnapshotProvider | None = None,
    now: int | None = None,
) -> EvaluationResult:
    if (snapshot_provider is None) == (batch_snapshot_provider is None):
        raise TypeError("Provide exactly one reminder snapshot provider")
    now = now_seconds() if now is None else now
    local_now = datetime.fromtimestamp(now, TAIPEI)
    result = EvaluationResult()
    with get_connection(settings.app_db_path) as connection:
        rows = connection.execute("SELECT * FROM arrival_reminders WHERE enabled = 1").fetchall()

    due: list[tuple[sqlite3.Row, str]] = []
    expired: list[sqlite3.Row] = []
    for row in rows:
        if row["once_until"] is not None and now > int(row["once_until"]):
            expired.append(row)
            continue
        key = _occurrence(row, local_now, now)
        if key is None or row["last_occurrence"] == key:
            continue
        due.append((row, key))

    snapshots: dict[str, dict[str, Any]] = {}
    routeids = list(dict.fromkeys(row["routeid"] for row, _ in due))
    if routeids and batch_snapshot_provider is not None:
        try:
            snapshots = batch_snapshot_provider(routeids)
        except Exception as exc:
            # Do not retry a failed batch once per reminder.
            LOGGER.warning("reminder batch snapshot failed: %s", exc)
    elif snapshot_provider is not None:
        for routeid in routeids:
            try:
                snapshots[routeid] = snapshot_provider(routeid)
            except Exception as exc:
                LOGGER.warning("reminder snapshot failed routeid=%s: %s", routeid, exc)

    fires: list[tuple[sqlite3.Row, str, StopEstimate]] = []
    status_updates: list[tuple[str, str]] = []
    for row, key in due:
        result.evaluated += 1
        estimate = estimate_for_stop(
            snapshots.get(row["routeid"]), pathid=int(row["pathid"]), stopid=row["stopid"], now=now
        )
        if estimate.status == "eta" and estimate.seconds is not None and estimate.seconds <= int(row["threshold_minutes"]) * 60:
            fires.append((row, key, estimate))
            continue
        status = {"eta": "waiting", "message": "not_operating", "no_realtime": "no_realtime"}[estimate.status]
        if row["last_status"] != status:
            status_updates.append((row["id"], status))

    notify = False
    fired_rows: list[tuple[sqlite3.Row, StopEstimate]] = []
    with get_connection(settings.app_db_path) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
            for reminder_id, status in status_updates:
                connection.execute(
                    "UPDATE arrival_reminders SET last_status = ?, last_status_at = ? WHERE id = ?",
                    (status, now, reminder_id),
                )
            for row in expired:
                cursor = connection.execute(
                    """
                    UPDATE arrival_reminders
                    SET enabled = 0, last_status = 'expired', last_status_at = ?, updated_at = ?
                    WHERE id = ? AND enabled = 1
                    """,
                    (now, now, row["id"]),
                )
                result.expired += 1
                if cursor.rowcount and row["last_occurrence"] != "once":
                    notify = _queue_discord(
                        connection,
                        row,
                        kind="arrival_reminder_expired",
                        payload=_reminder_payload(row),
                        dedupe_key=f"reminder:{row['id']}:expired",
                        now=now,
                    ) or notify
            for row, key, estimate in fires:
                # enabled = 1: a reminder switched off meanwhile (by its owner,
                # or by revoking its only channel's link) does not fire.
                cursor = connection.execute(
                    """
                    UPDATE arrival_reminders
                    SET last_occurrence = ?, last_fired_at = ?, last_status = 'fired',
                        last_status_at = ?, enabled = CASE WHEN once_until IS NULL THEN 1 ELSE 0 END
                    WHERE id = ? AND enabled = 1 AND (last_occurrence IS NULL OR last_occurrence != ?)
                    """,
                    (key, now, now, row["id"], key),
                )
                if cursor.rowcount == 0:
                    continue  # another evaluator got there first, or it was switched off
                result.fired += 1
                payload = _reminder_payload(row)
                payload.update(eta_seconds=estimate.seconds, occurrence=key, fired_at=now)
                queued = _queue_discord(
                    connection,
                    row,
                    kind="arrival_reminder",
                    payload=payload,
                    dedupe_key=f"reminder:{row['id']}:{key}",
                    now=now,
                )
                notify = queued or notify
                if queued or "discord" in _split_channels(row["channels"]):
                    connection.execute(
                        "UPDATE arrival_reminders SET last_discord_status = ?, last_discord_status_at = ? WHERE id = ?",
                        ("queued" if queued else "skipped:link_inactive", now, row["id"]),
                    )
                fired_rows.append((row, estimate))
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    if notify:
        notify_new_events()

    # These occurrences are already committed. A failed send must not cost
    # the rest of the batch its only delivery attempt for this window.
    delivery_errors = []
    push_statuses = []
    for row, estimate in fired_rows:
        if "app" not in _split_channels(row["channels"]):
            continue
        try:
            push = _send_app_reminder(settings, row, estimate, fired_at=now)
        except Exception as exc:
            LOGGER.warning("reminder push failed id=%s error=%s", row["id"], type(exc).__name__)
            push = PushResult(sent=0, failed=1)
        # "sent" is FCM acceptance for at least one device, not a device receipt.
        push_statuses.append((push.status, now, row["id"], now))
        if push.sent == 0:
            delivery_errors.append((f"app: {push.status}", row["id"], now))
    if push_statuses:
        with get_connection(settings.app_db_path) as connection:
            connection.executemany(
                """UPDATE arrival_reminders SET last_app_push_status = ?, last_app_push_at = ?
                   WHERE id = ? AND last_fired_at = ?""",
                push_statuses,
            )
            if delivery_errors:
                connection.executemany(
                    "UPDATE arrival_reminders SET last_delivery_error = ? WHERE id = ? AND last_fired_at = ?",
                    delivery_errors,
                )
            connection.commit()
    return result


def _send_app_reminder(
    settings: Settings, row: sqlite3.Row, estimate: StopEstimate, *, fired_at: int,
) -> PushResult:
    details = loads_object(row["details_json"])
    minutes = max(0, round((estimate.seconds or 0) / 60))
    stop = details.get("stop_name") or ""
    title = f"{details.get('route_name') or row['routeid']} 快到了"
    body = (
        f"約 {minutes} 分鐘後抵達 {details.get('stop_name') or ''}"
        if minutes
        else f"即將進站 {details.get('stop_name') or ''}"
    )
    return send_to_devices(
        settings,
        account_id=int(row["account_id"]),
        device_ids=None,
        kind="arrival_reminder",
        title=title,
        body=body,
        english=(f"{details.get('route_name') or row['routeid']} arriving soon",
                 f"About {minutes} min to {stop}" if minutes else f"Arriving at {stop}"),
        link_path=details.get("app_link") or app_route_path(
            row["routeid"], pathid=int(row["pathid"]), stopid=row["stopid"],
        ),
        data={"reminder_id": row["id"], "fired_at": str(fired_at)},
        collapse_key=f"reminder-{row['id']}",
        ttl_seconds=min(_EVENT_TTL_SECONDS, max(30, (estimate.seconds or 0) + 30)),
    )
