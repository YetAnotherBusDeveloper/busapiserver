"""``ClusterMiddleware``: forwarding, loop prevention and guest mode.

Installed innermost (inside CORS, logging and compression) as a pure ASGI
middleware. It reads the node's ``ClusterRuntime`` from ``app.state.cluster``;
without one (unit tests building the app by hand) it is a no-op.

On every node it strips reserved ``x-yabus-*`` request headers except the
two public bot headers, which the integration endpoints authenticate.

Primary:  only unforwarded node-to-node calls can access the internal API.
          Authenticated user forwards get their original Host/scheme/peer
          back and every such response is tagged with ``x-yabus-served-by``.
Replica:  requests whose route is primary-authoritative (``routing.Policy.PRIMARY``)
          are streamed to the primary; everything else is served locally. A
          request that already carries ``x-yabus-forwarded-by`` is refused with
          508 -- a forwarding loop or a spoofing attempt.
"""

from __future__ import annotations

import re
from ipaddress import ip_address
from urllib.parse import quote

import httpx
from starlette.requests import cookie_parser

from app.cluster import routing
from app.cluster.internal import (
    CLIENT_IP_HEADER,
    FORWARDED_BY_HEADER,
    FORWARDING_LOOP_CODE,
    HOP_BY_HOP_HEADERS,
    INTERNAL_TOKEN_HEADER,
    PRIMARY_UNAVAILABLE_RETRY_AFTER,
    REQUEST_TOO_LARGE_CODE,
    SERVED_BY_HEADER,
    json_body,
    primary_unavailable_body,
    token_matches,
)
from app.integrations.service_auth import DISCORD_USER_HEADER, SERVICE_TOKEN_HEADER
from app.logging_utils import get_logger

LOGGER = get_logger("cluster.middleware")

AUTH_TOKEN_COOKIE_NAME = "yabus_auth_token"
_PUBLIC_YABUS_REQUEST_HEADERS = frozenset({
    SERVICE_TOKEN_HEADER.encode("ascii"),
    DISCORD_USER_HEADER.encode("ascii"),
})
_HOST_PATTERN = re.compile(r"^[A-Za-z0-9.-]+(?::\d{1,5})?$|^\[[0-9A-Fa-f:.]+\](?::\d{1,5})?$")
# ASGI has already percent-decoded the path. Refuse dot segments, controls,
# backslashes and residual escapes that could become separators/dots on a
# second decoding pass. The query string never participates in routing.
_AMBIGUOUS_PATH = re.compile(
    r"(?:^|/)\.{1,2}(?:/|$)|[\\\x00-\x1f\x7f]|%(?:25|2e|2f|5c)", re.IGNORECASE
)

# Request headers never passed to the primary (besides hop-by-hop ones).
_DROP_REQUEST_HEADERS = HOP_BY_HOP_HEADERS | {
    "host",
    "content-length",
    "accept-encoding",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
}
# Response headers never passed back to the client. CORS and Date/Server are
# re-added by this node's own middleware/server; duplicates break browsers.
# Only drop cluster markers: X-YABUS-Sync-Revision is a public response header.
_DROP_RESPONSE_HEADERS = HOP_BY_HOP_HEADERS | {
    "server",
    "date",
    SERVED_BY_HEADER,
    CLIENT_IP_HEADER,
    FORWARDED_BY_HEADER,
    INTERNAL_TOKEN_HEADER,
}
_UPSTREAM_UNAVAILABLE_STATUSES = frozenset({502, 503, 504})


def _header(scope, name: bytes) -> str | None:
    for key, value in scope.get("headers") or ():
        if key == name:
            return value.decode("latin-1")
    return None


def extract_token_from_scope(scope) -> str | None:
    """Same precedence as ``app.rate_limit._extract_bearer_token``."""
    authorization = (_header(scope, b"authorization") or "").strip()
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() == "bearer" and token.strip():
        return token.strip()
    cookie_header = _header(scope, b"cookie")
    if cookie_header:
        cookie_token = (cookie_parser(cookie_header).get(AUTH_TOKEN_COOKIE_NAME) or "").strip()
        if cookie_token:
            return cookie_token
    return None


def _client_ip(scope) -> str:
    client = scope.get("client")
    return client[0] if client else ""


async def send_json(send, status: int, body: bytes, extra_headers=()) -> None:
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("latin-1")),
        (b"cache-control", b"no-store"),
        *extra_headers,
    ]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


async def send_primary_unavailable(send) -> None:
    await send_json(
        send,
        503,
        primary_unavailable_body(),
        [(b"retry-after", str(PRIMARY_UNAVAILABLE_RETRY_AFTER).encode("latin-1"))],
    )


class _BodyTooLarge(Exception):
    pass


class _ClientDisconnected(Exception):
    pass


class ClusterMiddleware:
    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        app = scope.get("app")
        runtime = getattr(getattr(app, "state", None), "cluster", None)
        if runtime is None:
            await self.app(scope, receive, send)
            return

        raw_headers = list(scope.get("headers") or ())
        presented_token = None
        forwarded_by = None
        forwarded_ip = None
        clean_headers = []
        for key, value in raw_headers:
            name = key.lower()
            if name.startswith(b"x-yabus-") and name not in _PUBLIC_YABUS_REQUEST_HEADERS:
                if name == INTERNAL_TOKEN_HEADER.encode("ascii"):
                    presented_token = value.decode("latin-1")
                elif name == FORWARDED_BY_HEADER.encode("ascii"):
                    forwarded_by = value.decode("latin-1")
                elif name == CLIENT_IP_HEADER.encode("ascii"):
                    forwarded_ip = value.decode("latin-1")
                continue
            clean_headers.append((key, value))
        # Mutate in place: the router records the matched route in this same
        # scope, and the outer logging/analytics middleware reads it from there.
        scope["headers"] = clean_headers
        state = scope.setdefault("state", {})

        config = runtime.config
        if config.is_primary:
            await self._handle_primary(
                runtime, scope, receive, send, presented_token, forwarded_by, forwarded_ip
            )
            return

        # ----- replica -----
        if forwarded_by is not None:
            # Replicas never accept forwarded traffic: either PRIMARY_SERVER_URL
            # points at a replica (possibly itself) or someone is spoofing.
            LOGGER.warning(
                "refusing forwarded request on replica node_id=%s path=%s from_node=%s",
                config.node_id,
                scope.get("path"),
                forwarded_by[:64],
            )
            if scope["type"] == "http":
                await send_json(
                    send,
                    508,
                    json_body("Forwarding loop detected.", FORWARDING_LOOP_CODE),
                )
            return

        path = scope.get("path") or "/"
        if scope["type"] == "http" and _AMBIGUOUS_PATH.search(path):
            await send_json(send, 400, json_body("Invalid request path.", "bad_request"))
            return
        method = scope.get("method") or "GET"
        policy = routing.classify(path, method)

        if policy is routing.Policy.PRIMARY and scope["type"] == "http":
            await self._forward(runtime, scope, receive, send)
            return

        if scope["type"] == "http":
            token = extract_token_from_scope(scope)
            if policy is routing.Policy.NODE_ADMIN:
                if token is not None:
                    principal, verified = await runtime.introspector.resolve(token, fresh=True)
                    if not verified:
                        # Never fall back to a cached or local decision for privileges.
                        await send_primary_unavailable(send)
                        return
                    state["auth_principal"] = principal
                else:
                    state["auth_principal"] = None
            elif token is not None:
                # Public data: the principal only selects a rate-limit bucket, so
                # never wait for the primary. Use a cached answer if there is one
                # and otherwise serve anonymously while the cache warms.
                hit, principal = runtime.introspector.cached(token)
                state["auth_principal"] = principal if hit else None
                if not hit:
                    runtime.introspector.prefetch(token)
            else:
                state["auth_principal"] = None
        await self.app(scope, receive, send)

    # ------------------------------------------------------------------ primary
    async def _handle_primary(
        self, runtime, scope, receive, send, presented_token, forwarded_by, forwarded_ip
    ):
        config = runtime.config
        internal = config.internal_api_enabled and token_matches(
            presented_token, config.internal_token
        )
        if presented_token is not None and not internal:
            LOGGER.warning(
                "rejected internal token path=%s client=%s",
                scope.get("path"),
                _client_ip(scope),
            )
        state = scope["state"]
        # Authenticating the forwarding replica does not authenticate its
        # user as an internal caller, even if a proxy rewrites the target.
        state["internal_authenticated"] = internal and forwarded_by is None
        if not internal:
            await self.app(scope, receive, send)
            return

        state["forwarded_by"] = forwarded_by
        if forwarded_by is not None:
            _restore_forwarded_origin(scope, forwarded_ip)

        served_by = config.node_id.encode("latin-1")

        async def tagging_send(message):
            if message["type"] == "http.response.start":
                headers = list(message.get("headers") or ())
                headers.append((SERVED_BY_HEADER.encode("latin-1"), served_by))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, tagging_send)

    # ------------------------------------------------------------------ replica
    async def _forward(self, runtime, scope, receive, send) -> None:
        config = runtime.config
        monitor = runtime.monitor
        if not monitor.should_attempt():
            await send_primary_unavailable(send)
            return

        declared = _header(scope, b"content-length")
        if declared is not None:
            try:
                if int(declared) > config.forward_max_body_bytes:
                    await _send_too_large(send)
                    return
            except ValueError:
                await send_json(send, 400, json_body("Invalid Content-Length.", "bad_request"))
                return
        try:
            body = await _read_body(receive, config.forward_max_body_bytes)
        except _BodyTooLarge:
            await _send_too_large(send)
            return
        except _ClientDisconnected:
            return

        try:
            request = _build_forward_request(runtime, scope, body)
        except (httpx.InvalidURL, UnicodeError):
            await send_json(send, 400, json_body("Invalid request target.", "bad_request"))
            return
        client = runtime.primary_client.get_async()
        try:
            response = await client.send(request, stream=True)
        except httpx.TimeoutException:
            monitor.record_failure("timeout")
            LOGGER.warning("forward timed out path=%s", scope.get("path"))
            await send_primary_unavailable(send)
            return
        except httpx.HTTPError as exc:
            monitor.record_failure("connect_error")
            LOGGER.warning("forward failed path=%s error=%s", scope.get("path"), type(exc).__name__)
            await send_primary_unavailable(send)
            return

        try:
            served_by_primary = response.headers.get(SERVED_BY_HEADER) is not None
            if response.status_code in _UPSTREAM_UNAVAILABLE_STATUSES and not served_by_primary:
                # A proxy/tunnel in between answered, not our primary.
                monitor.record_failure(f"upstream_{response.status_code}")
                await send_primary_unavailable(send)
                return
            if response.status_code in (401, 403) and not served_by_primary:
                monitor.record_misconfigured("internal_auth_rejected")
                await send_primary_unavailable(send)
                return
            if served_by_primary:
                monitor.record_success()

            headers = [
                (key, value)
                for key, value in response.headers.raw
                if key.lower().decode("latin-1") not in _DROP_RESPONSE_HEADERS
                and not key.lower().startswith(b"access-control-")
            ]
            await send(
                {
                    "type": "http.response.start",
                    "status": response.status_code,
                    "headers": headers,
                }
            )
            try:
                async for chunk in _iter_raw_body(response):
                    if chunk:
                        await send({"type": "http.response.body", "body": chunk, "more_body": True})
            except httpx.HTTPError as exc:
                # Too late for a 503: abort so the client sees a broken response
                # rather than a silently truncated one.
                LOGGER.warning(
                    "forward stream interrupted path=%s error=%s",
                    scope.get("path"),
                    type(exc).__name__,
                )
                monitor.record_failure("stream_interrupted")
                raise
            await send({"type": "http.response.body", "body": b"", "more_body": False})
        finally:
            await response.aclose()


async def _iter_raw_body(response: httpx.Response):
    # In-process transports (tests) hand over an already-read body; network
    # transports stream it. Either way the bytes are passed on undecoded.
    if response.is_stream_consumed:
        yield response.content
        return
    async for chunk in response.aiter_raw():
        yield chunk


async def _send_too_large(send) -> None:
    await send_json(send, 413, json_body("Request body too large.", REQUEST_TOO_LARGE_CODE))


async def _read_body(receive, limit: int) -> bytes:
    chunks: list[bytes] = []
    size = 0
    while True:
        message = await receive()
        if message["type"] == "http.disconnect":
            raise _ClientDisconnected()
        chunk = message.get("body", b"")
        if chunk:
            size += len(chunk)
            if size > limit:
                raise _BodyTooLarge()
            chunks.append(chunk)
        if not message.get("more_body", False):
            return b"".join(chunks)


def _build_forward_request(runtime, scope, body: bytes) -> httpx.Request:
    config = runtime.config
    headers: list[tuple[bytes, bytes]] = []
    has_cf_ip = False
    incoming_proto = None
    host = None
    for key, value in scope["headers"]:
        name = key.lower()
        decoded = name.decode("latin-1")
        if decoded == "host":
            host = value
        if decoded == "x-forwarded-proto":
            incoming_proto = value.decode("latin-1").strip().lower()
        if decoded in _DROP_REQUEST_HEADERS:
            continue
        if name == b"cf-connecting-ip":
            has_cf_ip = True
        headers.append((key, value))

    proto = incoming_proto if incoming_proto in ("http", "https") else scope.get("scheme", "http")
    if host:
        headers.append((b"x-forwarded-host", host))
    headers.append((b"x-forwarded-proto", proto.encode("latin-1")))
    headers.append((FORWARDED_BY_HEADER.encode("ascii"), config.node_id.encode("ascii")))
    client_ip = _client_ip(scope)
    if client_ip:
        headers.append((CLIENT_IP_HEADER.encode("ascii"), client_ip.encode("ascii")))
        if not has_cf_ip:
            headers.append((b"cf-connecting-ip", client_ip.encode("latin-1")))
    # Ask for an unencoded body: this node's own compression middleware
    # negotiates with the end client.
    headers.append((b"accept-encoding", b"identity"))
    for name, value in runtime.primary_client.internal_headers().items():
        headers.append((name.encode("latin-1"), value.encode("latin-1")))

    # Build from exactly the decoded path we classified. Never let a second
    # interpretation of raw_path select a different upstream route.
    raw_path = quote(scope["path"]).encode("ascii")
    query = scope.get("query_string") or b""
    target = raw_path + (b"?" + query if query else b"")
    url = httpx.URL(config.primary_url).copy_with(raw_path=target)
    timeout = httpx.Timeout(config.primary_request_timeout, connect=config.primary_connect_timeout)
    return httpx.Request(
        scope.get("method", "GET"),
        url,
        headers=headers,
        content=body,
        extensions={"timeout": timeout.as_dict()},
    )


def _restore_forwarded_origin(scope, forwarded_ip: str | None = None) -> None:
    """Make a forwarded request look like it arrived at the primary directly."""
    if forwarded_ip and "%" not in forwarded_ip:
        try:
            scope["client"] = (str(ip_address(forwarded_ip)), 0)
        except ValueError:
            pass  # Keep the actual peer for a malformed/non-IP client.
    forwarded_host = None
    forwarded_proto = None
    for key, value in scope["headers"]:
        if key == b"x-forwarded-host":
            forwarded_host = value.decode("latin-1").strip()
        elif key == b"x-forwarded-proto":
            forwarded_proto = value.decode("latin-1").strip().lower()
    if forwarded_host and _HOST_PATTERN.fullmatch(forwarded_host):
        scope["headers"] = [
            (key, value) for key, value in scope["headers"] if key != b"host"
        ] + [(b"host", forwarded_host.encode("latin-1"))]
    if forwarded_proto in ("http", "https"):
        scope["scheme"] = forwarded_proto
