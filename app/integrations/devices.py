"""Account-bound push registration and the devices a request can target."""

from __future__ import annotations

from typing import Any

from app.config import Settings
from app.db import get_connection

from .common import IntegrationError, dumps, loads_object, now_seconds
from .push import PUSH_PLATFORMS

# What a device may declare about itself. Permission *state* only; never a
# location. "confirm": it can start trip tracking once the user taps a
# notification. "auto" is reserved for a future build that can start tracking
# without a tap (Android with all-the-time location; not implemented).
TRIP_TRACKING_MODES = ("none", "confirm", "auto")
_ALLOWED_CAPABILITY_KEYS = {"trip_tracking", "notifications", "app_version"}


def normalize_capabilities(raw: Any) -> dict[str, Any]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise IntegrationError(422, "invalid_capabilities", "capabilities must be an object.")
    unknown = set(raw) - _ALLOWED_CAPABILITY_KEYS
    if unknown:
        raise IntegrationError(422, "invalid_capabilities", f"Unknown capabilities: {sorted(unknown)}")
    result: dict[str, Any] = {}
    if "trip_tracking" in raw:
        mode = f"{raw['trip_tracking']}".strip().lower()
        if mode not in TRIP_TRACKING_MODES:
            raise IntegrationError(422, "invalid_capabilities", "Unsupported trip_tracking mode.")
        result["trip_tracking"] = mode
    if "notifications" in raw:
        if not isinstance(raw["notifications"], bool):
            raise IntegrationError(422, "invalid_capabilities", "notifications must be a boolean.")
        result["notifications"] = raw["notifications"]
    if "app_version" in raw:
        result["app_version"] = f"{raw['app_version']}".strip()[:40]
    return result


def register_device_push(
    settings: Settings,
    *,
    account_id: int,
    device_id: int,
    token: str,
    platform: str,
    capabilities: dict[str, Any],
) -> dict[str, Any]:
    normalized_token = (token or "").strip()
    normalized_platform = (platform or "").strip().lower()
    if not normalized_token or len(normalized_token) > 4096:
        raise IntegrationError(422, "invalid_push_token", "Push token must not be empty.")
    if normalized_platform not in PUSH_PLATFORMS:
        raise IntegrationError(422, "unsupported_platform", "Unsupported push platform.")
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection:
        # A token moves with the app install: if this device registered it
        # under a previous account or another device row, that row goes.
        connection.execute(
            "DELETE FROM account_device_push WHERE token = ? AND device_id != ?",
            (normalized_token, device_id),
        )
        connection.execute(
            """
            INSERT INTO account_device_push
                (device_id, account_id, token, platform, capabilities_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(device_id) DO UPDATE SET
                account_id = excluded.account_id,
                token = excluded.token,
                platform = excluded.platform,
                capabilities_json = excluded.capabilities_json,
                updated_at = excluded.updated_at
            """,
            (device_id, account_id, normalized_token, normalized_platform, dumps(capabilities), now, now),
        )
        connection.commit()
    return {"ok": True, "platform": normalized_platform, "capabilities": capabilities}


def unregister_device_push(settings: Settings, *, account_id: int, device_id: int) -> bool:
    with get_connection(settings.app_db_path) as connection:
        cursor = connection.execute(
            "DELETE FROM account_device_push WHERE device_id = ? AND account_id = ?",
            (device_id, account_id),
        )
        connection.commit()
    return cursor.rowcount > 0


def list_device_targets(settings: Settings, *, account_id: int) -> list[dict[str, Any]]:
    """Signed-in devices of the account, with what each can receive."""
    with get_connection(settings.app_db_path) as connection:
        rows = connection.execute(
            """
            SELECT d.id, d.device_name, d.last_seen_at,
                   p.platform AS push_platform, p.capabilities_json, p.updated_at AS push_updated_at
            FROM account_devices d
            JOIN account_device_tokens t ON t.device_id = d.id AND t.revoked_at IS NULL
            LEFT JOIN account_device_push p ON p.device_id = d.id AND p.account_id = d.account_id
            WHERE d.account_id = ?
            ORDER BY d.last_seen_at DESC
            """,
            (account_id,),
        ).fetchall()
    targets = []
    for row in rows:
        capabilities = loads_object(row["capabilities_json"])
        push_platform = row["push_platform"]
        trip_mode = capabilities.get("trip_tracking", "none") if push_platform else "none"
        targets.append(
            {
                "device_id": str(row["id"]),
                "device_name": row["device_name"] or "YABus",
                "last_seen_at": int(row["last_seen_at"]),
                "push_platform": push_platform,
                "can_receive_reminders": bool(push_platform),
                "trip_tracking": trip_mode,
                "can_start_trip": trip_mode in {"confirm", "auto"},
            }
        )
    return targets


def get_device_target(settings: Settings, *, account_id: int, device_id: int) -> dict[str, Any]:
    for target in list_device_targets(settings, account_id=account_id):
        if target["device_id"] == str(device_id):
            return target
    raise IntegrationError(404, "device_not_found", "That device is not signed in to this account.")
