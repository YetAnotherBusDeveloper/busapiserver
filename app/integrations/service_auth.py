"""Service-client authentication (no database access, so replicas can use it).

A first-party service (the Discord bot) sends ``X-YABus-Service-Token``. The
server only knows SHA-256 digests of valid tokens (``Settings``), so a leaked
configuration does not leak the credential. This proves *which service* is
calling; it never proves which user -- that needs an approved link
(:mod:`app.integrations.links`).
"""

from __future__ import annotations

import hashlib
import hmac

from app.config import Settings

SERVICE_TOKEN_HEADER = "x-yabus-service-token"
DISCORD_USER_HEADER = "x-yabus-discord-user"

_DISCORD_CLIENT_ID = "discord-bot"


def hash_service_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def authenticate_service_token(settings: Settings, token: str | None) -> str | None:
    """Return the client id the token belongs to, or None."""
    cleaned = (token or "").strip()
    if not cleaned or len(cleaned) > 512:
        return None
    digest = hash_service_token(cleaned)
    matched = False
    for candidate in getattr(settings, "discord_bot_service_token_hashes", ()) or ():
        # Compare against every configured digest so timing does not reveal
        # which one (if any) matched.
        if hmac.compare_digest(digest, candidate.strip().lower()):
            matched = True
    return _DISCORD_CLIENT_ID if matched else None
