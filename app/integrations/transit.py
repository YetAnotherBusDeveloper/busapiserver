"""Static route lookups and YABus app links for integration features.

The app keys routes and stops by integers derived from the ids this server
publishes (``lib/core/bus_repository.dart``: ``_routeKeyForRouteId`` and
``_parseStopId``). Reproducing them here lets a push notification or a Discord
button open exactly the right route screen -- with boarding stop and
destination already chosen -- through the existing Android App Links / iOS
Universal Links, without the app needing anything new to parse.
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlencode

from app.config import Settings
from app.db import get_connection, load_route_static
from app.route_aliases import get_route_alias_index

from .common import IntegrationError

_FNV_OFFSET = 0x811C9DC5
_FNV_PRIME = 0x01000193
_MASK31 = 0x7FFFFFFF


def app_route_key(routeid: str) -> int:
    """``BusRepository._routeKeyForRouteId`` (FNV-1a folded to 31 bits)."""
    value = _FNV_OFFSET
    for code_unit in _utf16_code_units(routeid):
        value ^= code_unit
        value = (value * _FNV_PRIME) & _MASK31
    return value


def _utf16_code_units(text: str) -> list[int]:
    data = text.encode("utf-16-le")
    return [data[i] | (data[i + 1] << 8) for i in range(0, len(data), 2)]


_DART_INT = re.compile(r"[+-]?(?:0[xX][0-9a-fA-F]+|[0-9]+)")
_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1


def _dart_int_try_parse(text: str) -> int | None:
    """``int.tryParse`` on the Dart VM: decimal or 0x-hex, 64-bit, else None."""
    if not _DART_INT.fullmatch(text):
        return None
    negative = text.startswith("-")
    body = text.lstrip("+-")
    value = int(body[2:], 16) if body[:2].lower() == "0x" else int(body)
    value = -value if negative else value
    return value if _INT64_MIN <= value <= _INT64_MAX else None


def app_stop_id(raw: Any) -> int:
    """``BusRepository._parseStopId``: numeric ids as-is, others hashed."""
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    text = f"{raw if raw is not None else ''}".strip()
    parsed = _dart_int_try_parse(text)
    if parsed is not None:
        return parsed
    value = 17
    for code_unit in _utf16_code_units(text):
        value = (value * 31 + code_unit) & _MASK31
    return value


def app_provider(routeid: str) -> str:
    prefix = routeid[:3].lower()
    return "inter" if prefix == "int" else prefix


def app_route_path(
    routeid: str,
    *,
    pathid: int | None = None,
    stopid: Any = None,
    dest_stopid: Any = None,
    extra: dict[str, str] | None = None,
) -> str:
    """Path of ``AppRoutes.routeDetailPath`` (prefix with the app's public origin)."""
    query: dict[str, str] = {"routeId": routeid}
    if pathid is not None:
        query["pathId"] = str(pathid)
    if stopid is not None:
        query["stopId"] = str(app_stop_id(stopid))
    if dest_stopid is not None and pathid is not None:
        query["destinationPathId"] = str(pathid)
        query["destinationStopId"] = str(app_stop_id(dest_stopid))
    if extra:
        query.update(extra)
    return f"/route/{app_provider(routeid)}/{app_route_key(routeid)}?{urlencode(query)}"


def canonical_routeid(settings: Settings, routeid: str) -> str:
    cleaned = (routeid or "").strip()
    if not cleaned or len(cleaned) > 64:
        raise IntegrationError(422, "invalid_route", "A route id is required.")
    return get_route_alias_index(settings).canonical(cleaned)


def describe_route(settings: Settings, *, routeid: str) -> dict[str, Any]:
    """Validate a route id (aliases resolved) and return its display name."""
    canonical = canonical_routeid(settings, routeid)
    with get_connection(settings.db_path) as connection:
        static_route = load_route_static(connection, canonical)
    if static_route is None:
        raise IntegrationError(404, "route_not_found", f"Route {routeid} was not found.")
    return {"routeid": canonical, "route_name": static_route["name"]}


def describe_stops(
    settings: Settings, *, routeid: str, pathid: int, stopids: list[str]
) -> dict[str, Any]:
    """Validate a route direction and stops; return their display names/order."""
    canonical = canonical_routeid(settings, routeid)
    with get_connection(settings.db_path) as connection:
        static_route = load_route_static(connection, canonical)
    if static_route is None:
        raise IntegrationError(404, "route_not_found", f"Route {routeid} was not found.")
    path = static_route["paths"].get(pathid)
    if path is None:
        raise IntegrationError(404, "path_not_found", "That direction does not exist on this route.")
    # The bot sends only a stop ID. On a loop its selector matches the
    # first visit, and load_route_static returns stops in sequence order.
    stops_by_id = {}
    for stop in path["stops"]:
        stops_by_id.setdefault(str(stop["stopid"]), stop)
    resolved = []
    for stopid in stopids:
        stop = stops_by_id.get(str(stopid))
        if stop is None:
            raise IntegrationError(404, "stop_not_found", f"Stop {stopid} is not on this direction.")
        resolved.append({"stopid": str(stop["stopid"]), "name": stop["name"], "seq": stop["seq"]})
    return {
        "routeid": canonical,
        "route_name": static_route["name"],
        "pathid": pathid,
        "path_name": path["name"],
        "stops": resolved,
    }
