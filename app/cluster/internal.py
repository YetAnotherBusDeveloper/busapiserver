"""Shared constants and helpers for node-to-node communication."""

from __future__ import annotations

import hmac
import json

# Sent by a replica on every request to the primary (forwarded or internal).
INTERNAL_TOKEN_HEADER = "x-yabus-internal-token"
# Node id of the replica that forwarded a request. Its presence on a request
# arriving at a replica means a forwarding loop (or a spoof) and is refused.
FORWARDED_BY_HEADER = "x-yabus-forwarded-by"
# Added by the primary to every response for an internally authenticated
# request, so a replica can tell "the primary answered 503" from "something in
# between (proxy, tunnel) failed to reach it".
SERVED_BY_HEADER = "x-yabus-served-by"

INTERNAL_HEADERS = frozenset({INTERNAL_TOKEN_HEADER, FORWARDED_BY_HEADER, SERVED_BY_HEADER})
INTERNAL_HEADERS_BYTES = frozenset(name.encode("latin-1") for name in INTERNAL_HEADERS)

# RFC 9110 section 7.6.1 connection-specific headers, never forwarded.
HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)

PRIMARY_UNAVAILABLE_CODE = "primary_unavailable"
FORWARDING_LOOP_CODE = "forwarding_loop_detected"
REQUEST_TOO_LARGE_CODE = "request_body_too_large"
PRIMARY_UNAVAILABLE_RETRY_AFTER = 30


def token_matches(presented: str | None, expected: str) -> bool:
    """Constant-time comparison; an empty expected token never matches."""
    if not expected or not presented:
        return False
    return hmac.compare_digest(presented.encode("utf-8"), expected.encode("utf-8"))


def json_body(detail: str, code: str, **extra) -> bytes:
    payload = {"detail": detail, "code": code}
    payload.update(extra)
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def primary_unavailable_body() -> bytes:
    return json_body(
        "Account services are temporarily unavailable on this server. Public "
        "transit data keeps working; please retry shortly.",
        PRIMARY_UNAVAILABLE_CODE,
    )
