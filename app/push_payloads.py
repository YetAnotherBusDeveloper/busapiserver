"""Render a visible, expiring alert. Business rules live in the callers."""

from __future__ import annotations

import hashlib
import json
import time
from typing import Any

from app.config import Settings

TRIP_CATEGORY = "yabus_trip_request"


def collapse_id(key: str) -> str:
    # APNs allows 64 bytes. Web Push Topic is even shorter (32 URL-safe chars).
    return hashlib.sha256(key.encode()).hexdigest()[:32]


def build_message(
    settings: Settings,
    *,
    token: str,
    platform: str,
    kind: str,
    title: str,
    body: str,
    link_path: str,
    data: dict[str, str],
    collapse_key: str,
    ttl_seconds: int,
    expires_at: int | None = None,
    target_kind: str = "token",
) -> dict[str, Any]:
    now = int(time.time())
    deadline = min(now + min(ttl_seconds, 2419200), expires_at or now + ttl_seconds)
    if deadline <= now:
        raise ValueError("Expired alert.")
    ttl = deadline - now
    link = f"{settings.app_public_base_url.rstrip('/')}/{link_path.lstrip('/')}"
    tag = collapse_id(collapse_key)
    announcement = kind == "announcement"
    payload = {
        **{k: str(v) for k, v in data.items()},
        "type": kind,
        "link": link if announcement else link_path,
        "expires_at": str(deadline),
    }
    if target_kind not in ("token", "fid"):
        raise ValueError("Unsupported FCM target.")
    message: dict[str, Any] = {target_kind: token, "data": payload}
    alert = {"title": title[:256], "body": body[:2048]}
    if platform == "android":
        message["notification"] = alert
        message["android"] = {
            "priority": "high",
            "ttl": f"{ttl}s",
            "collapse_key": tag,
            "notification": {
                "click_action": "FLUTTER_NOTIFICATION_CLICK",
                "tag": tag,
                "channel_id": "announcement_push" if announcement else "yabus_remote",
                "sound": "default",
            },
        }
    elif platform == "ios":
        # FCM supplies the APNs topic and environment from the app registration.
        # Visible alert only: no silent location start, no ActivityKit push.
        aps: dict[str, Any] = {"alert": alert, "sound": "default", "thread-id": kind}
        if kind == "trip_request":
            aps["category"] = TRIP_CATEGORY
        message["apns"] = {
            "headers": {
                "apns-push-type": "alert",
                "apns-priority": "10",
                "apns-expiration": str(deadline),
                "apns-collapse-id": tag,
            },
            "payload": {"aps": aps},
        }
    elif platform == "web":
        message["webpush"] = {
            "headers": {"Urgency": "high", "TTL": str(ttl), "Topic": tag},
            "fcm_options": {"link": link},
            "notification": {
                "tag": tag,
                "icon": f"{settings.app_public_base_url.rstrip('/')}/icons/Icon-192.png",
                "data": {"link": link, "type": kind, "announcementId": payload.get("announcement_id", "")},
            },
        }
    else:
        raise ValueError("Unsupported push platform.")
    # Preserve old foreground clients' text keys. Leave room for FCM metadata
    # and truncate only display text, never IDs, links or Unicode bytes.
    while True:
        payload["title"] = alert["title"]
        payload["content" if announcement else "body"] = alert["body"]
        if platform == "web":
            message["webpush"]["notification"].update(alert)
        size = len(json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode())
        if size <= 3500:
            return message
        field = "body" if alert["body"] else "title"
        length = len(alert[field])
        if not length:
            raise ValueError("Push metadata too large.")
        alert[field] = alert[field][: length // 2] + "…" if length > 2 else ""
