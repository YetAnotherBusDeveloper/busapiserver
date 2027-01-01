"""HTTP API for integrations and the account features they drive.

``/api/v1/integrations/discord/**``  service-only (the Discord bot)
``/api/v1/account/**``                device token, or the bot acting for a
                                      linked Discord user within its scopes

All of it is app data: ``app.cluster.routing`` forwards it to the primary.
"""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, BackgroundTasks, Depends, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, StrictBool

from app.account_sync_service import get_sync_document, to_iso8601
from app.api.push import FcmTarget
from app.integrations import devices as devices_service
from app.integrations import events as events_service
from app.integrations import links as links_service
from app.integrations import reminders as reminders_service
from app.integrations import shares as shares_service
from app.integrations import trips as trips_service
from app.integrations.actors import (
    require_actor,
    require_device,
    require_service_client,
)
from app.integrations.common import IntegrationError
from app.integrations.links import (
    SCOPE_DEVICES_READ,
    SCOPE_FAVORITES_READ,
    SCOPE_REMINDERS_WRITE,
    SCOPE_TRIPS_WRITE,
)
from app.integrations.scopes import SCOPE_NOTIFICATIONS_WRITE
from app.rate_limit import check_rate_limit, enforce_rate_limit, service_rate_limit_key

router = APIRouter(tags=["integrations"])
account_router = APIRouter(dependencies=[Depends(enforce_rate_limit)])


def _no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --- service-only: the Discord bot --------------------------------------------


def _service_client(request: Request) -> str:
    # Only authenticated bots get the per-subject and outbox budgets below.
    try:
        return require_service_client(request)
    except IntegrationError:
        enforce_rate_limit(request)
        raise


def _link_subject(client_id: str, discord_user_id: str) -> str:
    # These calls act on the body subject, not X-YABus-Discord-User.
    check_rate_limit(service_rate_limit_key(client_id, discord_user_id), "global")
    return links_service.normalize_discord_user_id(discord_user_id)


class LinkRequestBody(_Strict):
    discord_user_id: str = Field(min_length=1, max_length=32)
    discord_name: str | None = Field(default=None, max_length=100)


class UnlinkBody(_Strict):
    discord_user_id: str = Field(min_length=1, max_length=32)


class FailedEvent(_Strict):
    id: int
    # An old client omitting this field can only identify the first lease.
    attempt: int = Field(default=1, ge=1, strict=True)
    error: str = Field(default="", max_length=300)
    permanent: bool = False


class AckBody(_Strict):
    delivered: list[int] = Field(default_factory=list, max_length=200)
    failed: list[FailedEvent] = Field(default_factory=list, max_length=200)


@router.post("/api/v1/integrations/discord/link-requests")
def discord_link_request(
    request: Request, response: Response, body: LinkRequestBody, client_id: str = Depends(_service_client),
) -> dict[str, Any]:
    _no_store(response)
    return links_service.create_link_request(
        request.app.state.settings,
        client_id=client_id,
        external_user_id=_link_subject(client_id, body.discord_user_id),
        external_name=body.discord_name,
    )


@router.post("/api/v1/integrations/discord/unlink")
def discord_unlink(
    request: Request, body: UnlinkBody, client_id: str = Depends(_service_client),
) -> dict[str, Any]:
    revoked = links_service.revoke_external_link(
        request.app.state.settings,
        client_id=client_id,
        external_user_id=_link_subject(client_id, body.discord_user_id),
    )
    return {"ok": True, "revoked": revoked}


@router.get("/api/v1/integrations/discord/events")
def discord_events(
    request: Request,
    response: Response,
    wait: float = Query(default=0, ge=0, le=events_service.MAX_WAIT_SECONDS),
    limit: int = Query(default=50, ge=1, le=100),
    client_id: str = Depends(_service_client),
) -> dict[str, Any]:
    check_rate_limit(service_rate_limit_key(client_id), "events:lease")
    _no_store(response)
    return {
        "events": events_service.lease_events(
            request.app.state.settings, client_id=client_id, limit=limit, wait_seconds=wait
        ),
        "lease_seconds": events_service.LEASE_SECONDS,
    }


@router.post("/api/v1/integrations/discord/events/ack")
def discord_events_ack(
    request: Request, body: AckBody, client_id: str = Depends(_service_client),
) -> dict[str, Any]:
    check_rate_limit(service_rate_limit_key(client_id), "events:ack")
    counts = events_service.ack_events(
        request.app.state.settings,
        client_id=client_id,
        delivered=body.delivered,
        failed=[item.model_dump() for item in body.failed],
    )
    return {"ok": True, **counts}


# --- link status and management --------------------------------------------------


@account_router.get("/api/v1/account/integrations/status")
def integration_status(request: Request, response: Response) -> dict[str, Any]:
    """For the bot: is this Discord user linked, and to whom (display only)."""
    actor = require_actor(request)
    _no_store(response)
    settings = request.app.state.settings
    from app.db import get_connection

    with get_connection(settings.app_db_path) as connection:
        identity = connection.execute(
            """
            SELECT display_name FROM account_oauth_identities
            WHERE account_id = ? ORDER BY CASE provider WHEN 'discord' THEN 0 ELSE 1 END LIMIT 1
            """,
            (actor.account_id,),
        ).fetchone()
    return {
        "linked": True,
        "via": actor.kind,
        "display_name": identity["display_name"] if identity else None,
        "scopes": sorted(actor.link.scopes) if actor.link else ["*"],
        "linked_at": actor.link.created_at if actor.link else None,
    }


class LinkCodeBody(_Strict):
    code: str = Field(min_length=1, max_length=200)


@account_router.get("/api/v1/account/integrations/links")
def account_links(request: Request, response: Response) -> dict[str, Any]:
    actor = require_device(request)
    _no_store(response)
    return {"links": links_service.list_links_for_account(request.app.state.settings, account_id=actor.account_id)}


@account_router.delete("/api/v1/account/integrations/links/{link_id}")
def account_link_revoke(request: Request, link_id: int) -> dict[str, Any]:
    actor = require_device(request)
    if not links_service.revoke_link(request.app.state.settings, account_id=actor.account_id, link_id=link_id):
        raise IntegrationError(404, "link_not_found", "Link not found.")
    return {"ok": True}


@account_router.post("/api/v1/account/integrations/link-requests/preview")
def account_link_preview(request: Request, response: Response, body: LinkCodeBody) -> dict[str, Any]:
    actor = require_device(request)
    _no_store(response)
    return links_service.preview_link_request(
        request.app.state.settings, account_id=actor.account_id, code=body.code
    )


@account_router.post("/api/v1/account/integrations/link-requests/approve")
def account_link_approve(request: Request, response: Response, body: LinkCodeBody) -> dict[str, Any]:
    actor = require_device(request)
    _no_store(response)
    link = links_service.approve_link_request(
        request.app.state.settings, account_id=actor.account_id, code=body.code
    )
    return {"ok": True, "link": links_service.link_payload(link)}


# --- favorites (read-only view of the cloud-synced document) ----------------------


@account_router.get("/api/v1/account/favorites")
def account_favorites(request: Request, response: Response) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_FAVORITES_READ)
    _no_store(response)
    document = get_sync_document(
        request.app.state.settings, account_id=actor.account_id, namespace="favorites"
    )
    if document is None:
        return {"has_data": False, "groups": {}, "group_kinds": {}, "updated_at": None, "revision": 0}
    payload = document.payload or {}
    return {
        "has_data": True,
        "schema_version": document.schema_version,
        "groups": payload.get("groups", {}),
        "group_kinds": payload.get("groupKinds", {}),
        "updated_at": to_iso8601(document.updated_at),
        "revision": document.revision,
    }


# --- devices ------------------------------------------------------------------------


class PushRegistrationBody(FcmTarget):
    platform: Literal["android", "web", "ios"]
    capabilities: dict[str, Any] = Field(default_factory=dict)


class ForegroundTripBody(_Strict):
    platform: Literal["ios", "android"]
    enabled: StrictBool


@account_router.get("/api/v1/account/devices/targets")
def device_targets(request: Request, response: Response) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_DEVICES_READ)
    _no_store(response)
    return {
        "devices": devices_service.list_device_targets(
            request.app.state.settings, account_id=actor.account_id
        )
    }


@account_router.put("/api/v1/account/devices/current/foreground-trip")
def set_current_device_foreground_trip(request: Request, body: ForegroundTripBody) -> dict[str, Any]:
    actor = require_device(request)
    return devices_service.set_foreground_trip(
        request.app.state.settings,
        account_id=actor.account_id,
        device_id=actor.device_id,
        token_id=actor.device_token_id,
        platform=body.platform,
        enabled=body.enabled,
    )


@account_router.put("/api/v1/account/devices/current/push")
def register_current_device_push(request: Request, body: PushRegistrationBody) -> dict[str, Any]:
    actor = require_device(request)
    return devices_service.register_device_push(
        request.app.state.settings,
        account_id=actor.account_id,
        device_id=actor.device_id,
        token_id=actor.device_token_id,
        installation_key=body.installation_key,
        token=body.target,
        target_kind=body.target_kind,
        platform=body.platform,
        capabilities=devices_service.normalize_capabilities(body.capabilities),
    )


@account_router.delete("/api/v1/account/devices/current/push")
def unregister_current_device_push(request: Request) -> dict[str, Any]:
    actor = require_device(request)
    removed = devices_service.unregister_device_push(
        request.app.state.settings, account_id=actor.account_id, device_id=actor.device_id,
        token_id=actor.device_token_id,
    )
    return {"ok": True, "removed": removed}


# --- remote trip requests -------------------------------------------------------------


class TripRequestBody(_Strict):
    device_id: str = Field(min_length=1, max_length=32)
    routeid: str = Field(min_length=1, max_length=64)
    pathid: int = Field(ge=0, le=1000)
    board_stopid: str = Field(min_length=1, max_length=64)
    dest_stopid: str = Field(min_length=1, max_length=64)
    ttl_seconds: int | None = Field(default=None, ge=60, le=1800)


class TripStatusBody(_Strict):
    status: str = Field(min_length=1, max_length=20)
    reason: str | None = Field(default=None, max_length=40)


def _device_id(value: str) -> int:
    try:
        return int(value)
    except ValueError:
        raise IntegrationError(404, "device_not_found", "That device is not signed in to this account.") from None


@account_router.post("/api/v1/account/trip-requests")
def create_trip_request(
    request: Request, response: Response, body: TripRequestBody, background_tasks: BackgroundTasks
) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_TRIPS_WRITE)
    _no_store(response)
    result = trips_service.create_trip_request(
        request.app.state.settings,
        actor=actor,
        device_id=_device_id(body.device_id),
        routeid=body.routeid,
        pathid=body.pathid,
        board_stopid=body.board_stopid,
        dest_stopid=body.dest_stopid,
        ttl_seconds=body.ttl_seconds,
        enqueue=background_tasks.add_task,
    )
    response.status_code = 200 if result.get("duplicate") else 201
    return result


@account_router.get("/api/v1/account/trip-requests")
def list_trip_requests(
    request: Request, response: Response, limit: int = Query(default=10, ge=1, le=50)
) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_TRIPS_WRITE)
    _no_store(response)
    return {
        "requests": trips_service.list_trip_requests(
            request.app.state.settings, account_id=actor.account_id, limit=limit
        )
    }


@account_router.get("/api/v1/account/trip-requests/pending")
def pending_trip_requests(request: Request, response: Response) -> dict[str, Any]:
    actor = require_device(request)
    _no_store(response)
    return {
        "requests": trips_service.pending_for_device(
            request.app.state.settings, account_id=actor.account_id, device_id=actor.device_id
        )
    }


@account_router.get("/api/v1/account/trip-requests/{request_id}")
def get_trip_request(request: Request, response: Response, request_id: str) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_TRIPS_WRITE)
    _no_store(response)
    return trips_service.get_trip_request(
        request.app.state.settings, account_id=actor.account_id, request_id=request_id
    )


@account_router.post("/api/v1/account/trip-requests/{request_id}/status")
def report_trip_request_status(request: Request, request_id: str, body: TripStatusBody) -> dict[str, Any]:
    actor = require_device(request)
    return trips_service.report_device_status(
        request.app.state.settings,
        actor=actor,
        request_id=request_id,
        status=body.status,
        reason=body.reason,
    )


@account_router.post("/api/v1/account/trip-requests/{request_id}/cancel")
def cancel_trip_request(request: Request, request_id: str) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_TRIPS_WRITE)
    return trips_service.cancel_trip_request(
        request.app.state.settings, actor=actor, request_id=request_id
    )


# --- arrival reminders ------------------------------------------------------------------


class ReminderCreateBody(_Strict):
    routeid: str = Field(min_length=1, max_length=64)
    pathid: int = Field(ge=0, le=1000)
    stopid: str = Field(min_length=1, max_length=64)
    threshold_minutes: int
    schedule: dict[str, Any]
    channels: list[str] = Field(min_length=1, max_length=2)


class ReminderUpdateBody(_Strict):
    enabled: bool | None = None
    threshold_minutes: int | None = None
    schedule: dict[str, Any] | None = None
    channels: list[str] | None = Field(default=None, min_length=1, max_length=2)


@account_router.get("/api/v1/account/reminders")
def list_reminders(request: Request, response: Response) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_REMINDERS_WRITE)
    _no_store(response)
    return {"reminders": reminders_service.list_reminders(request.app.state.settings, account_id=actor.account_id)}


@account_router.post("/api/v1/account/reminders", status_code=201)
def create_reminder(request: Request, response: Response, body: ReminderCreateBody) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_REMINDERS_WRITE)
    _no_store(response)
    return reminders_service.create_reminder(
        request.app.state.settings, actor=actor, body=body.model_dump()
    )


@account_router.patch("/api/v1/account/reminders/{reminder_id}")
def update_reminder(request: Request, reminder_id: str, body: ReminderUpdateBody) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_REMINDERS_WRITE)
    return reminders_service.update_reminder(
        request.app.state.settings,
        actor=actor,
        reminder_id=reminder_id,
        body=body.model_dump(exclude_none=True),
    )


@account_router.delete("/api/v1/account/reminders/{reminder_id}")
def delete_reminder(request: Request, reminder_id: str) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_REMINDERS_WRITE)
    reminders_service.delete_reminder(
        request.app.state.settings, account_id=actor.account_id, reminder_id=reminder_id, actor=actor
    )
    return {"ok": True}


# --- route shares (open a server-validated route on one of the account's devices) ---


class RouteShareBody(_Strict):
    device_id: str = Field(min_length=1, max_length=32)
    routeid: str = Field(min_length=1, max_length=64)
    pathid: int | None = Field(default=None, ge=0, le=1000)
    stopid: str | None = Field(default=None, min_length=1, max_length=64)


@account_router.post("/api/v1/account/route-shares")
def create_route_share(
    request: Request, response: Response, body: RouteShareBody, background_tasks: BackgroundTasks
) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_NOTIFICATIONS_WRITE)
    _no_store(response)
    result = shares_service.create_route_share(
        request.app.state.settings,
        actor=actor,
        device_id=_device_id(body.device_id),
        routeid=body.routeid,
        pathid=body.pathid,
        stopid=body.stopid,
        enqueue=background_tasks.add_task,
    )
    response.status_code = 200 if result.get("duplicate") else 201
    return result


@account_router.get("/api/v1/account/route-shares/{share_id}")
def get_route_share(request: Request, response: Response, share_id: str) -> dict[str, Any]:
    actor = require_actor(request, SCOPE_NOTIFICATIONS_WRITE)
    _no_store(response)
    return shares_service.get_route_share(request.app.state.settings, account_id=actor.account_id, share_id=share_id)


@account_router.post("/api/v1/account/route-shares/{share_id}/opened")
def report_route_share_opened(request: Request, share_id: str) -> dict[str, Any]:
    actor = require_device(request)
    return shares_service.report_share_opened(request.app.state.settings, actor=actor, share_id=share_id)


router.include_router(account_router)
