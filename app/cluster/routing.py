"""The single registry of which requests depend on app.db (primary-authoritative).

Every request a replica receives is classified by the first matching rule in
``ROUTE_RULES``:

``PRIMARY``     Reads or writes application data (app.db): accounts/auth, OAuth
                sessions and callbacks, device tokens, cloud favorites/sync,
                announcements/reactions, feedback, push subscriptions, admin,
                MCP OAuth. A replica forwards it to the primary verbatim; when
                the primary is unreachable it answers 503
                ``{"code": "primary_unavailable"}`` -- never 401.
``PUBLIC``      Public transit data, downloads and static pages. Served locally
                on every node. A bearer token is only used to pick the caller's
                rate-limit bucket; on a replica it is verified through the
                primary and treated as anonymous whenever that is impossible.
``NODE``        Node-local endpoints (health, service status, internal API).
``NODE_ADMIN``  Node-local data that requires an administrator (for example this
                node's ETA-observation collector). Served locally, but the admin
                credential must be freshly verified by the primary; if it cannot
                be, the replica answers 503 instead of guessing.

The primary serves every class locally; the registry only matters on replicas.

Adding an endpoint (e.g. the Discord bot account APIs)
------------------------------------------------------
1. If the endpoint touches app.db (accounts, linking, favorites, reminders,
   devices, remote trip tracking, notification dispatch, ...), place it under a
   prefix that already maps to ``PRIMARY`` -- ``/api/v1/account/``,
   ``/api/v1/auth/`` or ``/api/v1/admin/`` -- or add a ``RouteRule`` with
   ``Policy.PRIMARY`` *before* any broader ``PUBLIC`` rule that would match it.
   Nothing else is needed: the replica forwards it with its headers, cookies
   and body intact and the primary serves it from its own app.db.
2. Service-to-service callers (a bot authenticating with its own credential)
   go through the same forwarding; the internal cluster token is never exposed
   to or accepted from them.
3. Background jobs that write app data (reminder dispatch, notification
   fan-out) must run only where ``ClusterRuntime.is_app_data_authority`` is
   true, i.e. on the primary.
4. ``test_cluster_config.py`` fails for any registered route not covered by an
   explicit rule, so a new endpoint cannot silently fall through.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum


class Policy(str, Enum):
    PRIMARY = "primary"
    PUBLIC = "public"
    NODE = "node"
    NODE_ADMIN = "node_admin"


@dataclass(frozen=True)
class RouteRule:
    pattern: str
    policy: Policy
    # None = every method. Methods are matched case-insensitively.
    methods: frozenset[str] | None = None
    note: str = ""

    def compile(self) -> re.Pattern[str]:
        return _compile_pattern(self.pattern)


def _compile_pattern(pattern: str) -> re.Pattern[str]:
    """``/a/{x}`` matches one segment; a trailing ``/**`` matches the prefix itself
    and anything below it; anything else is an exact path."""
    if pattern.endswith("/**"):
        base = re.escape(pattern[:-3])
        base = re.sub(r"\\\{[^/]+?\\\}", r"[^/]+", base)
        return re.compile(rf"^{base}(?:/.*)?$")
    escaped = re.escape(pattern)
    escaped = re.sub(r"\\\{[^/]+?\\\}", r"[^/]+", escaped)
    return re.compile(rf"^{escaped}/?$" if pattern != "/" else r"^/$")


P = Policy.PRIMARY
PUB = Policy.PUBLIC

# Order matters: the first matching rule wins. Keep exceptions above prefixes.
ROUTE_RULES: tuple[RouteRule, ...] = (
    # --- node-local ---------------------------------------------------------
    RouteRule("/health/live", Policy.NODE),
    RouteRule("/health/deployment", Policy.NODE),
    RouteRule("/health/ready", Policy.NODE),
    RouteRule("/api/v1/service-status", Policy.NODE),
    RouteRule("/internal/**", Policy.NODE, note="node-to-node API, token protected"),
    RouteRule(
        "/api/v1/admin/eta-observations",
        Policy.NODE_ADMIN,
        note="per-node ETA collector status",
    ),
    # --- public exceptions inside otherwise primary-owned areas ------------
    RouteRule("/mcp/public", PUB, note="public MCP tools; transit data only"),
    RouteRule("/mcp/public/**", PUB),
    RouteRule("/api/v1/push/public-config", PUB, note="static client config"),
    RouteRule("/auth", PUB, note="static sign-in page; its API calls are forwarded"),
    RouteRule("/auth/complete", PUB, note="static page"),
    RouteRule("/announcements", PUB, note="static redirect to /admin/announcements"),
    RouteRule("/analytics", PUB, note="static redirect to /admin/analytics"),
    # --- primary-authoritative (app.db) ------------------------------------
    RouteRule("/auth/**", P),
    RouteRule("/account", P, note="page gated on a verified session"),
    RouteRule("/account/**", P),
    RouteRule("/admin/**", P),
    RouteRule("/api/v1/auth/**", P),
    RouteRule(
        "/api/v1/account/**",
        P,
        note="cloud sync, devices/push, trip requests, reminders, integration links",
    ),
    RouteRule("/api/v1/integrations/**", P, note="service clients (Discord bot): links, event outbox"),
    RouteRule("/api/v1/admin/**", P),
    RouteRule("/api/v1/analytics", P),
    RouteRule("/api/v1/analytics/**", P),
    RouteRule("/api/v1/announcements", P),
    RouteRule("/api/v1/announcements/**", P),
    RouteRule("/api/v1/feedback", P),
    RouteRule("/api/v1/feedback/**", P),
    RouteRule("/api/v1/push/**", P, note="device push tokens"),
    RouteRule("/mcp", P, note="personal MCP: OAuth access tokens in app.db"),
    RouteRule("/mcp/**", P),
    RouteRule("/.well-known/oauth-authorization-server", P),
    RouteRule("/.well-known/oauth-authorization-server/**", P),
    RouteRule("/.well-known/oauth-protected-resource/**", P),
    RouteRule("/authorize", P),
    RouteRule("/token", P),
    RouteRule("/register", P),
    RouteRule("/revoke", P),
    RouteRule("/oauth/**", P),
    # --- public transit data, downloads and pages ---------------------------
    RouteRule("/", PUB),
    RouteRule("/about", PUB),
    RouteRule("/bus/**", PUB),
    RouteRule("/robots.txt", PUB),
    RouteRule("/sitemap.xml", PUB),
    RouteRule("/sitemap-{page}.xml", PUB),
    RouteRule("/landing.css", PUB),
    RouteRule("/brand/**", PUB),
    RouteRule("/landing-assets/**", PUB),
    RouteRule("/info/**", PUB),
    RouteRule("/docs/**", PUB),
    RouteRule("/terms-of-service", PUB),
    RouteRule("/privacy-policy", PUB),
    RouteRule("/api/v1/terms-of-service", PUB),
    RouteRule("/api/v1/privacy-policy", PUB),
    RouteRule("/downloads/**", PUB),
    RouteRule("/api/v1/batchroutes/**", PUB),
    RouteRule("/api/v1/routes", PUB),
    RouteRule("/api/v1/routes/**", PUB),
    RouteRule("/api/v1/stops/**", PUB),
    RouteRule("/api/v1/cities/**", PUB),
    RouteRule("/api/v1/stations/**", PUB),
    RouteRule("/api/v1/database/**", PUB),
    RouteRule("/api/v1/holidays", PUB),
    RouteRule("/api/v1/metro/**", PUB),
    RouteRule("/api/v1/thsr/**", PUB),
    RouteRule("/api/v1/tra/**", PUB),
    RouteRule("/api/v1/bike/**", PUB),
    RouteRule("/api/v1/journeys", PUB),
    RouteRule("/api/v1/journeys/**", PUB),
)

# Unknown paths are served locally (they 404 there). Forwarding unknown paths
# would turn every scanner probe into primary traffic.
DEFAULT_POLICY = Policy.PUBLIC

_COMPILED: tuple[tuple[re.Pattern[str], RouteRule], ...] = tuple(
    (rule.compile(), rule) for rule in ROUTE_RULES
)


def match_rule(path: str, method: str = "GET") -> RouteRule | None:
    method = method.upper()
    for compiled, rule in _COMPILED:
        if rule.methods is not None and method not in rule.methods:
            continue
        if compiled.match(path):
            return rule
    return None


def classify(path: str, method: str = "GET") -> Policy:
    rule = match_rule(path, method)
    return rule.policy if rule is not None else DEFAULT_POLICY
