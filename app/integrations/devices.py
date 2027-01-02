"""Account-bound push registration and the devices a request can target."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from app.config import Settings
from app.db import get_connection
from app.push_registry import PLATFORMS, installation_hash

from .common import IntegrationError, dumps, loads_object, now_seconds

# What a device may declare about itself. Permission *state* only; never a
# location. "confirm": it can start trip tracking once the user taps a
# notification or accepts a foreground prompt. No platform may claim "auto".
TRIP_TRACKING_MODES = ("none", "confirm")
# "route_share": the app opens a shared route from a tapped notification (view
# only). Older apps never send it and are not offered as share targets.
_ALLOWED_CAPABILITY_KEYS = {"trip_tracking", "notifications", "app_version", "language", "route_share"}
# A native app renews this declaration on foreground entry, not on generic
# account activity. Old installations, including a downgrade, age out.
FOREGROUND_TRIP_TTL_SECONDS = 7 * 24 * 60 * 60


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
    if "language" in raw:
        if raw["language"] not in ("zh", "en"):
            raise IntegrationError(422, "invalid_capabilities", "Unsupported notification language.")
        result["language"] = raw["language"]
    if "route_share" in raw:
        if not isinstance(raw["route_share"], bool):
            raise IntegrationError(422, "invalid_capabilities", "route_share must be a boolean.")
        result["route_share"] = raw["route_share"]
    return result


def register_device_push(
    settings: Settings,
    *,
    account_id: int,
    device_id: int,
    token_id: int,
    token: str,
    platform: str,
    capabilities: dict[str, Any],
    installation_key: str | None = None,
    target_kind: str = "token",
) -> dict[str, Any]:
    normalized_token = (token or "").strip()
    normalized_platform = (platform or "").strip().lower()
    if not normalized_token or len(normalized_token) > 4096:
        raise IntegrationError(422, "invalid_push_token", "Push token must not be empty.")
    if normalized_platform not in PLATFORMS:
        raise IntegrationError(422, "unsupported_platform", "Unsupported push platform.")
    if capabilities.get("notifications") is False:
        raise IntegrationError(422, "notifications_disabled", "Unregister when notifications are disabled.")
    if normalized_platform == "web" and capabilities.get("trip_tracking", "none") != "none":
        raise IntegrationError(422, "unsupported_platform", "Web cannot start a trip.")
    now = now_seconds()
    with get_connection(settings.app_db_path) as connection, connection:
        connection.execute("BEGIN IMMEDIATE")
        if not connection.execute(
            """SELECT 1 FROM account_device_tokens t
               JOIN account_devices d ON d.id=t.device_id AND d.account_id=t.account_id
               WHERE t.id=? AND t.account_id=? AND t.device_id=? AND t.revoked_at IS NULL""",
            (token_id, account_id, device_id),
        ).fetchone():
            raise IntegrationError(401, "auth_required", "Sign in again to register this device.")
        registration = connection.execute(
            "SELECT platform, installation_hash, target_kind FROM announcement_push_tokens WHERE token=?",
            (normalized_token,),
        ).fetchone()
        # Legacy Android/Web may bind an unclaimed registration. Once keyed,
        # knowing a token alone is insufficient, even via the legacy API.
        key_hash = installation_hash(installation_key)
        if (
            (normalized_platform == "ios" and not key_hash)
            or (key_hash and not registration)
            or (
                registration
                and (
                    registration["platform"] != normalized_platform
                    or registration["target_kind"] != target_kind
                    or registration["installation_hash"] != key_hash
                )
            )
            or connection.execute(
                "SELECT 1 FROM account_device_push WHERE token=? AND token_id != ?",
                (normalized_token, token_id),
            ).fetchone()
        ):
            raise IntegrationError(409, "push_conflict", "Registration unavailable.")
        # A signed-in Android/Web upgrade can also retire its old anonymous
        # registration. Never infer a match by account alone, device name or IP.
        if target_kind == "fid":
            connection.execute(
                """DELETE FROM announcement_push_tokens WHERE target_kind='token' AND token IN (
                    SELECT token FROM account_device_push WHERE token_id=? AND device_id=? AND platform=?
                        AND target_kind='token')""",
                (token_id, device_id, normalized_platform),
            )
        connection.execute(
            """
            INSERT INTO account_device_push
                (device_id, account_id, token, platform, capabilities_json, created_at, updated_at, token_id, revision,
                 target_kind)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(device_id) DO UPDATE SET
                account_id = excluded.account_id,
                token = excluded.token,
                target_kind = excluded.target_kind,
                platform = excluded.platform,
                capabilities_json = excluded.capabilities_json,
                updated_at = excluded.updated_at,
                token_id = excluded.token_id,
                revision = excluded.revision
            """,
            (
                device_id,
                account_id,
                normalized_token,
                normalized_platform,
                dumps(capabilities),
                now,
                now,
                token_id,
                uuid4().hex,
                target_kind,
            ),
        )
    return {"ok": True, "platform": normalized_platform, "capabilities": capabilities}


def unregister_device_push(settings: Settings, *, account_id: int, device_id: int, token_id: int) -> bool:
    with get_connection(settings.app_db_path) as connection:
        cursor = connection.execute(
            "DELETE FROM account_device_push WHERE device_id = ? AND account_id = ? AND token_id = ?",
            (device_id, account_id, token_id),
        )
        connection.commit()
    return cursor.rowcount > 0


def set_foreground_trip(
    settings: Settings,
    *,
    account_id: int,
    device_id: int,
    token_id: int,
    platform: str,
    enabled: bool,
) -> dict[str, Any]:
    """A signed-in native app can offer to ask, never to auto-start or receive push."""
    with get_connection(settings.app_db_path) as connection:
        if enabled:
            # Bind to the exact login that requested this, even if sign-out
            # or another sign-in races the HTTP request.
            cursor = connection.execute(
                """
                INSERT INTO account_foreground_trip_devices (token_id, platform, updated_at)
                SELECT t.id, ?, ?
                FROM account_device_tokens t
                JOIN account_devices d ON d.id = t.device_id AND d.account_id = t.account_id
                WHERE t.id = ? AND t.device_id = ? AND t.account_id = ? AND t.revoked_at IS NULL
                ON CONFLICT(token_id) DO UPDATE SET
                    platform = excluded.platform, updated_at = excluded.updated_at
                """,
                (platform, now_seconds(), token_id, device_id, account_id),
            )
            if not cursor.rowcount:
                raise IntegrationError(401, "auth_required", "Sign in again to register this device.")
        else:
            connection.execute("DELETE FROM account_foreground_trip_devices WHERE token_id = ?", (token_id,))
        connection.commit()
    return {"ok": True, "enabled": enabled, "platform": platform}


def list_device_targets(settings: Settings, *, account_id: int) -> list[dict[str, Any]]:
    """Signed-in devices of the account, with what each can receive."""
    with get_connection(settings.app_db_path) as connection:
        rows = connection.execute(
            """
            SELECT d.id, d.device_name, d.last_seen_at,
                   p.platform AS push_platform, p.capabilities_json,
                   f.platform AS foreground_platform
            FROM account_devices d
            JOIN account_device_tokens t ON t.device_id = d.id AND t.account_id = d.account_id
                AND t.revoked_at IS NULL
            LEFT JOIN account_device_push p ON p.device_id = d.id AND p.account_id = d.account_id AND p.token_id = t.id
            LEFT JOIN account_foreground_trip_devices f ON f.token_id = t.id
                AND MIN(f.updated_at, d.last_seen_at) > ?
            WHERE d.account_id = ?
            ORDER BY d.last_seen_at DESC, d.id DESC
            """,
            (now_seconds() - FOREGROUND_TRIP_TTL_SECONDS, account_id),
        ).fetchall()
    targets = []
    for row in rows:
        capabilities = loads_object(row["capabilities_json"])
        push_platform = row["push_platform"]
        confirm = push_platform in ("android", "ios") and capabilities.get("trip_tracking") == "confirm"
        trip_mode = "confirm" if confirm or row["foreground_platform"] else "none"
        targets.append(
            {
                "device_id": str(row["id"]),
                "device_name": row["device_name"] or "YABus",
                "last_seen_at": int(row["last_seen_at"]),
                "push_platform": push_platform,
                "can_receive_reminders": bool(push_platform),
                "can_receive_route_share": bool(push_platform) and capabilities.get("route_share") is True,
                "trip_tracking": trip_mode,
                "can_start_trip": trip_mode == "confirm",
            }
        )
    return targets


def get_device_target(settings: Settings, *, account_id: int, device_id: int) -> dict[str, Any]:
    for target in list_device_targets(settings, account_id=account_id):
        if target["device_id"] == str(device_id):
            return target
    raise IntegrationError(404, "device_not_found", "That device is not signed in to this account.")
