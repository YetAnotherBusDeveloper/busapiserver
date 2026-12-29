"""Primary-only announcement fan-out. Publishing never waits for provider I/O."""

from __future__ import annotations

import json
import threading
import time
from typing import Any
from urllib.parse import quote

from app import apns, fcm
from app.announcement_targets import matches_targets
from app.config import Settings
from app.db import get_connection
from app.logging_utils import get_logger
from app.push_payloads import build_message
from app.request_analytics import parse_user_agent

LOGGER = get_logger("announcement_push")


def send_announcement_push(settings: Settings, announcement: dict[str, Any]) -> dict[str, Any]:
    now = int(time.time())
    expiry = announcement.get("expire_at") or now + 86400
    result = {"attempted": True, "sent": 0, "failed": 0, "invalidated": 0, "skipped": True}
    if expiry <= now:
        return {**result, "reason": "Expired."}

    # Both recipient sets MUST come from the same DB snapshot. An APNs→FCM
    # handoff between separate reads could otherwise send the same alert twice.
    with get_connection(settings.app_db_path) as db:
        db.execute("BEGIN")
        rows = db.execute(
            """SELECT a.token, a.platform, a.user_agent, a.target_kind, a.revision AS announcement_revision,
                      p.revision AS account_revision
               FROM announcement_push_tokens a
               LEFT JOIN account_device_push p ON p.token=a.token WHERE a.enabled=1"""
        ).fetchall()
        legacy = []
        if matches_targets(announcement, platform="ios", version=None):
            legacy = [dict(row) for row in db.execute("SELECT * FROM announcement_apns_tokens")]

    entries = []
    for row in rows:
        version = parse_user_agent(row["user_agent"]).app_version
        try:
            if matches_targets(announcement, platform=row["platform"], version=version):
                entries.append(dict(row))
        except ValueError:  # Malformed version in untrusted User-Agent.
            continue

    def build(entry: dict, ttl: int) -> dict | None:
        with get_connection(settings.app_db_path) as db:
            if not db.execute(
                "SELECT 1 FROM announcement_push_tokens WHERE token=? AND revision=? AND enabled=1",
                (entry["token"], entry["announcement_revision"]),
            ).fetchone():
                return None
        key = str(announcement["id"])
        return build_message(
            settings,
            token=entry["token"],
            platform=entry["platform"],
            kind="announcement",
            target_kind=entry["target_kind"],
            title=str(announcement.get("title") or "YABus"),
            body=str(announcement.get("content") or ""),
            link_path=f"/announcement/{quote(key, safe='')}",
            data={"announcement_id": key},
            collapse_key=f"announcement-{key}",
            ttl_seconds=ttl,
            expires_at=expiry,
        )

    providers = {}
    if entries:
        providers["fcm"] = fcm.deliver(settings, entries, build, expires_at=expiry)
    if legacy:
        providers["legacy_apns"] = apns.send_apns_announcement(
            settings, {**announcement, "expire_at": expiry}, legacy
        )
    if not providers:
        return {**result, "reason": "No matching devices."}
    result["providers"] = providers
    result["skipped"] = all(batch["skipped"] for batch in providers.values())
    for field in ("sent", "failed", "invalidated"):
        result[field] = sum(batch[field] for batch in providers.values())
    errors = [error for batch in providers.values() for error in batch.get("errors", [])]
    if errors:
        result["errors"] = errors[:10]
    reasons = [batch["reason"] for batch in providers.values() if batch.get("reason")]
    if reasons:
        result["reason"] = " ".join(reasons)
    return result


class AnnouncementDispatcher:
    def __init__(self, settings: Settings):
        self.settings = settings
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="announcement-push", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                if self.dispatch_next():
                    continue
            except Exception as exc:  # noqa: BLE001 - keep dispatcher running without exposing payloads.
                LOGGER.warning("Announcement queue unavailable: %s", type(exc).__name__)
            self._stop.wait(2)

    def dispatch_next(self) -> bool:
        # Compare-and-set before HTTP, even with multiple primary processes.
        # Never replay an ambiguous send after a crash. The admin can see
        # interrupted sends; queued jobs, on the other hand, survive restarts.
        with get_connection(self.settings.app_db_path) as db, db:
            row = db.execute(
                """SELECT a.id, a.title, a.content, a.expire_at, a.targets_json
                   FROM announcement_push_jobs j JOIN announcements a ON a.id=j.announcement_id
                   WHERE j.state='queued' ORDER BY j.created_at LIMIT 1"""
            ).fetchone()
            if not row:
                return False
            if not db.execute(
                """UPDATE announcement_push_jobs SET state='running', updated_at=?
                   WHERE announcement_id=? AND state='queued'""",
                (int(time.time()), row["id"]),
            ).rowcount:
                return False
        try:
            item = dict(row)
            item["targets"] = json.loads(item.pop("targets_json") or "null")
            result = send_announcement_push(self.settings, item)
            state = "complete"
        except Exception as exc:  # noqa: BLE001 - record an interrupted job, never replay it.
            LOGGER.warning("Announcement delivery interrupted: %s", type(exc).__name__)
            state, result = "failed", {"attempted": True, "reason": "Delivery interrupted."}
        with get_connection(self.settings.app_db_path) as db, db:
            db.execute(
                """UPDATE announcement_push_jobs SET state=?, result_json=?, updated_at=?
                   WHERE announcement_id=? AND state='running'""",
                (state, json.dumps(result), int(time.time()), row["id"]),
            )
        return True
