"""Account-only meetup endpoints. Neither codes nor transit IDs go in URLs."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field

from app import meetups
from app.rate_limit import check_rate_limit, enforce_rate_limit, get_request_principal, request_rate_limit_key

_PREFIX = "/api/v1/account/meetups"
_PRIVATE = {"Cache-Control": "private, no-store"}


class _PrivateRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def private(request: Request) -> Response:
            if not request.app.state.settings.meetups_enabled:
                return Response(status_code=404, headers=_PRIVATE)
            try:
                response = await handler(request)
            except RequestValidationError:
                # Don't echo a submitted secret, coordinate or invalid body.
                return JSONResponse({"detail": "Invalid meetup request."}, status_code=422, headers=_PRIVATE)
            except meetups.MeetupError as exc:
                return JSONResponse({"detail": str(exc)}, status_code=exc.status, headers=_PRIVATE)
            except HTTPException as exc:
                exc.headers = {**(exc.headers or {}), **_PRIVATE}
                raise
            response.headers.update(_PRIVATE)
            return response

        return private


def _account(request: Request) -> int:
    # Don't accept implicit browser-cookie authority for these operations.
    key = request_rate_limit_key(request)
    action = request.url.path.rsplit("/", 1)[-1]
    if action in ("stop", "stop-all", "disconnect"):
        # A burst of polls or pairing attempts must not block revocation.
        check_rate_limit(key, "meetup-revoke")
    else:
        enforce_rate_limit(request)
    auth, _, token = request.headers.get("authorization", "").strip().partition(" ")
    principal = get_request_principal(request)
    if auth.lower() != "bearer" or not token.strip() or principal is None:
        raise HTTPException(status_code=401, detail="Sign in to use meetups.")
    if action in ("code", "approve"):
        check_rate_limit(key, "meetup-" + action, requests=8)
    elif action == "share":
        check_rate_limit(key, "meetup-share", requests=12)
    return principal.account_id


router = APIRouter(prefix=_PREFIX, tags=["meetups"], route_class=_PrivateRoute)
_Account = Annotated[int, Depends(_account)]
_Handle = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{22}$")]
_TransitId = Annotated[str, Field(pattern=r"^[A-Za-z0-9_.:-]{1,64}$")]


class Approval(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    code: _Handle


class Contact(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    link_id: _Handle


class Snapshot(Contact):
    revision: int = Field(ge=0, le=2**63 - 2)
    route_id: _TransitId | None = None
    stop_id: _TransitId | None = None
    minutes: int


@router.post("/code")
def meetup_code(request: Request, account: _Account) -> dict:
    return meetups.issue_code(request.app.state.settings, account)


@router.post("/approve")
def meetup_approve(request: Request, payload: Approval, account: _Account) -> dict:
    return meetups.approve(request.app.state.settings, account, payload.code)


@router.get("")
def meetup_contacts(request: Request, account: _Account) -> dict:
    return meetups.contacts(request.app.state.settings, account)


@router.put("/share")
def meetup_share(request: Request, payload: Snapshot, account: _Account) -> dict:
    return meetups.share(request.app.state.settings, account, **payload.model_dump())


@router.post("/stop", status_code=204)
def meetup_stop(request: Request, payload: Contact, account: _Account) -> None:
    meetups.stop(request.app.state.settings, account, payload.link_id)


@router.post("/disconnect", status_code=204)
def meetup_disconnect(request: Request, payload: Contact, account: _Account) -> None:
    meetups.disconnect(request.app.state.settings, account, payload.link_id)


@router.post("/stop-all", status_code=204)
def meetup_stop_all(request: Request, account: _Account) -> None:
    # Available even when the contact list could not be fetched.
    meetups.stop(request.app.state.settings, account)
