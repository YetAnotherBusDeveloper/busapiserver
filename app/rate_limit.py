from __future__ import annotations

from collections import deque
from collections.abc import MutableMapping
import threading
import time

from fastapi import HTTPException, Request

from app.auth_service import AuthPrincipal, authenticate_token
from app.config import get_settings


RATE_LIMIT_REQUESTS = 60
RATE_LIMIT_WINDOW_SECONDS = 60
AUTH_TOKEN_COOKIE_NAME = "yabus_auth_token"

_rate_limit_lock = threading.Lock()
_rate_limit_hits: MutableMapping[tuple[str, str, int], deque[float]] = {}
_last_cleanup_at = 0.0


def _get_client_ip(request: Request) -> str:
    # Trust Cloudflare's connecting IP first.
    cf_ip = (request.headers.get("CF-Connecting-IP") or "").strip()
    if cf_ip:
        return cf_ip
    return (request.client.host if request.client else "unknown").strip() or "unknown"


def _resolve_route_template(request: Request) -> str | None:
    route = request.scope.get("route")
    route_template = getattr(route, "path", request.url.path)
    if not isinstance(route_template, str) or not route_template:
        return None
    return route_template


def _normalize_bucket(route_template: str) -> str:
    # Keep all route realtime variants in the same bucket so they share the cap.
    if route_template.startswith("/api/v1/routes/") and "realtime" in route_template:
        return "/api/v1/routes/realtime"
    # The batch-realtime endpoint does one server-side TDX request per city
    # regardless of how many route IDs the client specifies, so it should
    # consume far fewer rate-limit tokens than the equivalent number of
    # single-route calls.  Map it to its own generous bucket.
    if route_template == "/api/v1/batchroutes/{routeids}/realtime":
        return "/api/v1/batchroutes/realtime"
    return route_template


def _extract_bearer_token(request: Request) -> str | None:
    authorization = (request.headers.get("authorization") or "").strip()
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() == "bearer" and token.strip():
        return token.strip()

    cookie_token = (request.cookies.get(AUTH_TOKEN_COOKIE_NAME) or "").strip()
    if cookie_token:
        return cookie_token
    return None


def _authenticate_request(request: Request) -> AuthPrincipal | None:
    if hasattr(request.state, "auth_principal"):
        return request.state.auth_principal

    principal = None
    token = _extract_bearer_token(request)
    if token:
        settings = getattr(request.app.state, "settings", None) or get_settings()
        # Replicas install a resolver that asks the primary (cached) instead of
        # touching a local app.db; see app.cluster.runtime.
        resolver = getattr(request.app.state, "auth_token_resolver", None) or authenticate_token
        principal = resolver(settings, token)
    request.state.auth_principal = principal
    return principal


def _prune_stale_hits(current: float) -> None:
    stale_keys = [
        key
        for key, hits in _rate_limit_hits.items()
        if not hits or hits[-1] < (current - key[2])
    ]
    for key in stale_keys:
        _rate_limit_hits.pop(key, None)


def check_rate_limit(
    client_ip: str,
    bucket: str,
    *,
    now: float | None = None,
    requests: int = RATE_LIMIT_REQUESTS,
    window_seconds: int = RATE_LIMIT_WINDOW_SECONDS,
    detail: str = "Too many requests. Please try again later.",
) -> None:
    global _last_cleanup_at

    current = time.monotonic() if now is None else now
    window_start = current - window_seconds
    key = (client_ip, bucket, window_seconds)

    with _rate_limit_lock:
        if current - _last_cleanup_at >= RATE_LIMIT_WINDOW_SECONDS:
            _prune_stale_hits(current)
            _last_cleanup_at = current

        hits = _rate_limit_hits.setdefault(key, deque())
        while hits and hits[0] < window_start:
            hits.popleft()

        if len(hits) >= requests:
            retry_after = max(1, int(hits[0] + window_seconds - current))
            raise HTTPException(
                status_code=429,
                detail=detail,
                headers={"Retry-After": str(retry_after)},
            )

        hits.append(current)


def request_rate_limit_key(request: Request) -> str:
    """The per-caller key rate limits are counted against.

    Authenticated callers get their own budget so a shared NAT address does not
    pool them together. Endpoints that need a bucket of their own (a polling
    map, say) reuse this key with a different bucket name.
    """
    service_key = _request_service_key(request)
    if service_key is not None:
        return service_key
    principal = _authenticate_request(request)
    if principal is None:
        return f"ip:{_get_client_ip(request)}"
    return f"user:{principal.account_id}"


def service_rate_limit_key(client_id: str, acting_user: str | None = None) -> str:
    """Shared key for an authenticated service's header or link-body subject."""
    acting = (acting_user or "").strip()
    if not acting.isdigit() or len(acting) > 21 or acting.startswith("0"):
        acting = "-"
    return f"svc:{client_id}:{acting}"


def _request_service_key(request: Request) -> str | None:
    """A first-party service (the Discord bot) serves many people from one
    address; budget it per person it acts for instead of pooling everyone
    behind its IP. Only a valid service token earns this (config-only check,
    so replicas can do it without the primary)."""
    from app.integrations.service_auth import (
        DISCORD_USER_HEADER,
        SERVICE_TOKEN_HEADER,
        authenticate_service_token,
    )

    token = request.headers.get(SERVICE_TOKEN_HEADER)
    if not token:
        return None
    settings = getattr(request.app.state, "settings", None) or get_settings()
    client_id = authenticate_service_token(settings, token)
    if client_id is None:
        return None
    return service_rate_limit_key(client_id, request.headers.get(DISCORD_USER_HEADER))


def enforce_rate_limit(request: Request) -> None:
    check_rate_limit(request_rate_limit_key(request), "global")


def get_request_principal(request: Request) -> AuthPrincipal | None:
    return _authenticate_request(request)


def reset_rate_limit_state() -> None:
    global _last_cleanup_at

    with _rate_limit_lock:
        _rate_limit_hits.clear()
        _last_cleanup_at = 0.0
