"""Who is calling an account API.

An :class:`AccountActor` is one of

* a **device**: an ordinary YABus device token (app, WebApp). Full access to
  its own account, exactly like the existing account endpoints;
* a **service** acting for a linked external user: a valid service token plus
  ``X-YABus-Discord-User``, accepted only while that Discord user has an
  active link the account approved, and only within the link's scopes; or
* an **MCP client** (an AI app) acting through an OAuth grant the account
  approved at ``/oauth/consent``, only within the grant's scopes. It is built
  from a verified MCP access token (:func:`mcp_actor`), never from tool
  arguments, and it never becomes a device or service actor: it cannot use
  the Discord service token, a device token, push tokens or device-only
  endpoints.

A Discord user ID on its own is never trusted: without the service token the
header is ignored, and with it the ID still has to match an approved link.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from typing import Literal

from fastapi import Request

from app.rate_limit import get_request_principal

from .common import IntegrationError
from .links import DISCORD_CLIENT_ID, IntegrationLink, authorized_link, find_active_link, normalize_discord_user_id
from .mcp_access import MCP_SOURCE, authorized_grant, clean_client_name
from .service_auth import DISCORD_USER_HEADER, SERVICE_TOKEN_HEADER, authenticate_service_token


@dataclass(frozen=True)
class AccountActor:
    account_id: int
    kind: Literal["device", "service", "mcp"]
    device_id: int | None = None
    client_id: str | None = None
    external_user_id: str | None = None
    link: IntegrationLink | None = None
    device_token_id: int | None = None
    # MCP only: the OAuth grant, the scopes its access token carries and the
    # client's display name (a label, never notification text).
    grant_id: str | None = None
    scopes: frozenset[str] = field(default_factory=frozenset)
    client_name: str | None = None

    def can(self, scope: str) -> bool:
        if self.kind == "device":
            return True
        if self.kind == "mcp":
            return scope in self.scopes
        return self.link is not None and scope in self.link.scopes

    @property
    def source_client(self) -> str:
        """What rows this actor creates record as their source."""
        if self.kind == "service":
            return self.client_id or "service"
        if self.kind == "mcp":
            return MCP_SOURCE
        return "app"

    @property
    def source_label(self) -> str:
        return self.client_id or "app"


def mcp_actor(
    *, account_id: int, client_id: str, grant_id: str, scopes, client_name: str | None = None
) -> AccountActor:
    """The actor for a verified MCP access token (subject, client, grant, scopes)."""
    if not grant_id or not client_id:
        raise IntegrationError(401, "auth_required", "Authentication required.")
    return AccountActor(
        account_id=int(account_id),
        kind="mcp",
        client_id=client_id,
        grant_id=grant_id,
        scopes=frozenset(scopes or ()),
        client_name=clean_client_name(client_name),
    )


def assert_still_authorized(connection: sqlite3.Connection, actor: AccountActor, scope: str) -> None:
    """Re-check a delegated actor inside the caller's write transaction.

    The link or grant was valid when the request was authenticated; a
    revocation committed since then must win over the write that follows.
    """
    if actor.kind == "service":
        if actor.client_id != DISCORD_CLIENT_ID or actor.link is None or not authorized_link(
            connection, link_id=actor.link.id, client_id=DISCORD_CLIENT_ID,
            account_id=actor.account_id, scope=scope,
        ):
            raise IntegrationError(403, "not_linked", "The link is no longer active.")
    elif actor.kind == "mcp":
        if authorized_grant(connection, grant_id=actor.grant_id, account_id=actor.account_id, scope=scope) is None:
            raise IntegrationError(403, "authorization_revoked", "This AI authorization is no longer active.")


def require_service_client(request: Request) -> str:
    """For service-only endpoints. 401 without a valid service token."""
    settings = request.app.state.settings
    token = request.headers.get(SERVICE_TOKEN_HEADER)
    client_id = authenticate_service_token(settings, token)
    if client_id is None:
        raise IntegrationError(401, "service_auth_required", "A valid service credential is required.")
    return client_id


def resolve_actor(request: Request) -> AccountActor | None:
    cached = getattr(request.state, "account_actor", None)
    if cached is not None:
        return cached

    actor: AccountActor | None = None
    if request.headers.get(SERVICE_TOKEN_HEADER) is not None:
        client_id = require_service_client(request)
        raw_user = request.headers.get(DISCORD_USER_HEADER)
        if raw_user is None:
            raise IntegrationError(400, "acting_user_required", "X-YABus-Discord-User is required.")
        external_user_id = normalize_discord_user_id(raw_user)
        link = find_active_link(
            request.app.state.settings, client_id=client_id, external_user_id=external_user_id
        )
        if link is None:
            raise IntegrationError(
                403, "not_linked", "This Discord account is not linked to a YABus account. Use /link."
            )
        actor = AccountActor(
            account_id=link.account_id,
            kind="service",
            client_id=client_id,
            external_user_id=external_user_id,
            link=link,
        )
    else:
        # Only an application device token resolves here. An MCP access token
        # is not a device token and is rejected by the account REST API.
        principal = get_request_principal(request)
        if principal is not None:
            actor = AccountActor(
                account_id=principal.account_id,
                kind="device",
                device_id=principal.device_id,
                device_token_id=principal.token_id,
            )
    request.state.account_actor = actor
    return actor


def require_actor(request: Request, scope: str | None = None) -> AccountActor:
    actor = resolve_actor(request)
    if actor is None:
        raise IntegrationError(401, "auth_required", "Authentication required.")
    if scope is not None and not actor.can(scope):
        raise IntegrationError(403, "insufficient_scope", f"This link does not allow {scope}.")
    return actor


def require_device(request: Request) -> AccountActor:
    """Endpoints only a signed-in device may call (its own push registration,
    approving links, reporting what it did with a trip request)."""
    actor = require_actor(request)
    if actor.kind != "device" or actor.device_id is None:
        raise IntegrationError(403, "device_required", "Only a signed-in YABus device can do this.")
    return actor
