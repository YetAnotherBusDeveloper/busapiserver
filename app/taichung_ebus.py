"""Taichung realtime ETA fallback backed by the city's eBus GraphQL feed.

TDX is the primary source for every city's realtime bus data. When its
``Bus/EstimatedTimeOfArrival/City/Taichung`` collection answers 200 with zero
rows for the whole city (Taichung did this for ~25h in 2026-11/12), every
Taichung route goes blank for users even though nothing errored. This module
provides a secondary source — the same public GraphQL endpoint the official
台中Go app uses — so the realtime service can keep serving arrival times while
TDX is quiet.

Two verified facts drove the design (measured 2026-12-01):

* ``route(xno: Int, lang:"zh")`` returns **both directions** of a route as
  ``stations`` (``sid`` == our local ``stopid``) plus ``estimateTimes`` and
  ``buses``. ``xno`` is the integer ``id`` from ``routes()`` and is *not*
  always the display name (``105副 -> 1051``, ``300 -> 300``), so routes are
  resolved by name through ``routes()``.
* ``estimateTimes[].node.id`` is an internal eBus id, not our stopid; it is
  mapped back to ``sid`` via the ``stations`` edges.

The adapters below emit the exact TDX-shaped rows ``RealtimeService`` already
consumes, so the rest of the pipeline (ETA adjustment, dedupe, plate
observations, backfill, caching) needs no changes.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable
import threading
import time
import unicodedata

import requests

from app.logging_utils import get_logger
from app.request_budget import remaining_seconds, request_timeout


LOGGER = get_logger("taichung_ebus")

DEFAULT_EBUS_GRAPHQL_URL = "https://citybus.taichung.gov.tw/ebus/graphql"

# Source tag written onto every synthetic row. Must be registered in
# sync_realtime.ETA_SOURCES or the row is treated as native TDX data.
TAICHUNG_EBUS_SOURCE = "taichung_ebus"

ROUTE_INDEX_TTL_SECONDS = 3600.0
DEFAULT_CACHE_TTL_SECONDS = 20.0

# ``comeTime``/``etaTime`` are only ``HH:MM`` clock times. A scheduled time far
# in the future (next-day first bus) or one that already passed would turn into
# a misleading multi-hour ETA, so the schedule-based estimate is only trusted
# within this horizon; anything beyond is left blank (honest "no ETA").
MAX_SCHEDULE_ESTIMATE_SECONDS = 2 * 60 * 60

_TAIPEI_TZ = timezone.utc  # placeholder; replaced below
try:  # pragma: no cover - zoneinfo is stdlib on 3.9+
    from zoneinfo import ZoneInfo

    _TAIPEI_TZ = ZoneInfo("Asia/Taipei")
except Exception:  # pragma: no cover
    # Taiwan has no DST, so a fixed +08:00 offset is always correct. This is the
    # fallback when the platform has no tz database (e.g. Windows without tzdata)
    # — critically, it must NOT be UTC, or every scheduled ETA would be 8h off.
    _TAIPEI_TZ = timezone(timedelta(hours=8))


# Cache sentinel: distinguishes "no entry" from "entry whose value is None" (a
# route that genuinely does not exist). Without it a cached ``route: null``
# answer is re-read as a miss and re-fetched on every refresh.
_MISS = object()


@dataclass
class _CacheEntry:
    value: Any
    expires_at: float


class TaichungEbusError(RuntimeError):
    """Raised when the eBus GraphQL endpoint fails or answers with errors."""


class TaichungEbusClient:
    """Client for the Taichung eBus GraphQL feed (ETA + live bus positions)."""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_EBUS_GRAPHQL_URL,
        request_timeout: int = 30,
        cache_ttl_seconds: float = DEFAULT_CACHE_TTL_SECONDS,
    ) -> None:
        self.base_url = base_url
        self.request_timeout = request_timeout
        self.cache_ttl_seconds = cache_ttl_seconds
        self._session = requests.Session()
        self._cache: dict[str, _CacheEntry] = {}
        self._cache_lock = threading.Lock()

    def close(self) -> None:
        self._session.close()

    # -- public API -----------------------------------------------------

    def fetch_route_payload(self, xno: int) -> dict[str, Any] | None:
        """Raw payload for one route: {stations, estimateTimes, buses}."""
        cache_key = f"route:{xno}"
        cached = self._get_cached(cache_key)
        if cached is not _MISS:
            return cached

        query = (
            "{ route(xno:%d, lang:\"zh\"){ id name departure destination "
            "stations{edges{ sid goBack node{ id lat lon name } }} "
            "estimateTimes{edges{node{ id goBack orderNo xno comeTime comeBusId "
            "isSuspended etas{ etaTime busId countdownTime isLast } }}} "
            "buses{edges{ goBack node{ id lat lon dataTime status } }} } }"
            % int(xno)
        )
        try:
            data = self._graphql(query)
        except TaichungEbusError:
            raise
        except Exception as exc:  # network/parse
            raise TaichungEbusError(str(exc)) from exc

        route = (data or {}).get("route")
        if not isinstance(route, dict):
            self._put_cached(cache_key, None)
            return None
        # Remember when this snapshot was captured so a cache hit can keep the
        # countdowns counting down instead of jumping back on every rebuild.
        route["_fetched_at"] = time.time()
        self._put_cached(cache_key, route)
        return route

    def fetch_route_payloads(self, xnos: Iterable[int]) -> dict[int, dict[str, Any]]:
        """Fetch several routes, swallowing per-route failures.

        Returns ``{xno: route_payload}`` for the routes that answered; a route
        that errors is simply absent, so the caller keeps TDX's (blank) result
        for it instead of the whole fallback blowing up.
        """
        payloads: dict[int, dict[str, Any]] = {}
        for xno in dict.fromkeys(int(x) for x in xnos):
            # Stop cleanly once the shared request budget is spent, returning
            # what we already have. Raising here would discard every earlier
            # route's ETA for the sake of the one we had not reached yet.
            try:
                remaining_seconds()
            except requests.Timeout:
                LOGGER.info(
                    "taichung ebus budget exhausted; returning %d route(s) fetched so far",
                    len(payloads),
                )
                break
            try:
                route = self.fetch_route_payload(xno)
            except Exception as exc:
                LOGGER.warning("taichung ebus route fetch failed xno=%s error=%s", xno, exc)
                continue
            if route:
                payloads[xno] = route
        return payloads

    def route_name_to_xno(self) -> dict[str, int]:
        """Normalized display name -> eBus integer route id (cached ~1h)."""
        cached = self._get_cached("route_index")
        if cached is not _MISS:
            return cached

        query = '{ routes(lang:"zh"){ edges{ node{ id name } } } }'
        data = self._graphql(query)
        edges = (((data or {}).get("routes") or {}).get("edges")) or []
        index: dict[str, int] = {}
        for edge in edges:
            node = (edge or {}).get("node") or {}
            name = node.get("name")
            raw_id = node.get("id")
            try:
                xno = int(str(raw_id).strip())
            except (TypeError, ValueError):
                continue
            key = normalize_route_name(name)
            if key and key not in index:
                index[key] = xno
        self._put_cached("route_index", index, ttl=ROUTE_INDEX_TTL_SECONDS)
        return index

    # -- internals ------------------------------------------------------

    def _graphql(self, query: str) -> dict[str, Any]:
        params = {"date": _taipei_date()}
        headers = {
            "content-type": "application/json",
            "Accept": "application/json",
            "User-Agent": "busapiserver/1.0",
        }
        body = {"query": query}
        # TLS verification stays on. If a deployment lacks a trusted CA the
        # fetch fails and the fallback simply does not serve — never accept ETA
        # or position data from a server we could not authenticate.
        response = self._session.post(
            self.base_url,
            params=params,
            json=body,
            headers=headers,
            timeout=request_timeout(self.request_timeout),
        )

        remaining_seconds()
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise TaichungEbusError("unexpected eBus response type")
        if payload.get("errors"):
            raise TaichungEbusError(str(payload.get("errors"))[:300])
        data = payload.get("data")
        if not isinstance(data, dict):
            raise TaichungEbusError("eBus response missing data")
        return data

    def _get_cached(self, key: str) -> Any:
        now = time.monotonic()
        with self._cache_lock:
            entry = self._cache.get(key)
            if entry is not None and entry.expires_at > now:
                return entry.value
        return _MISS

    def _put_cached(self, key: str, value: Any, *, ttl: float | None = None) -> None:
        with self._cache_lock:
            self._cache[key] = _CacheEntry(
                value=value,
                expires_at=time.monotonic() + (self.cache_ttl_seconds if ttl is None else ttl),
            )


# ---------------------------------------------------------------------------
# Adapters: eBus payload -> TDX-shaped rows.
# ---------------------------------------------------------------------------


def normalize_route_name(name: Any) -> str:
    """Normalize a route display name so local names match eBus names.

    Handles full/half-width differences, stray spaces and the 臺/台 variant.
    """
    if name is None:
        return ""
    text = unicodedata.normalize("NFKC", str(name))
    text = text.replace("\u3000", "").replace(" ", "")
    text = text.replace("\u81fa", "\u53f0")  # 臺 -> 台
    return text.strip().upper()


def build_eta_items(
    routeid: str,
    static_route: dict[str, Any],
    payload: dict[str, Any] | None,
    *,
    now_ts: int | None = None,
) -> list[dict[str, Any]]:
    """Turn one eBus route payload into TDX-shaped ETA rows.

    Emits one row per (stop, direction). Prefers live ``etas`` countdowns and
    falls back to the scheduled ``comeTime`` (marked ``_estimated``) when no
    countdown is available. ``Direction`` is the local ``pathid``.
    """
    if not payload:
        return []
    now_ts = int(time.time()) if now_ts is None else now_ts
    fetched_at = _as_float(payload.get("_fetched_at"))
    reference_ts = int(fetched_at) if fetched_at is not None else now_ts
    reference_local = datetime.fromtimestamp(reference_ts, tz=_TAIPEI_TZ)
    elapsed = max(0, now_ts - reference_ts)
    source_time = _epoch_to_iso(reference_ts) if fetched_at is not None else None

    stations = _station_edges(payload)
    sid_by_node = {str(e.get("node", {}).get("id")): _as_stopid(e.get("sid")) for e in stations}
    goback_to_pathid = _map_goback_to_pathid(static_route, payload, sid_by_node)

    items: list[dict[str, Any]] = []
    for edge in _estimate_edges(payload):
        node = (edge or {}).get("node") or {}
        node_id = str(node.get("id"))
        stopid = sid_by_node.get(node_id)
        if not stopid:
            continue
        pathid = goback_to_pathid.get(_as_int(node.get("goBack")))
        if pathid is None:
            continue
        if node.get("isSuspended"):
            continue

        base = {
            "RouteUID": routeid,
            "SubRouteUID": routeid,
            "Direction": pathid,
            "StopID": stopid,
            "_source": TAICHUNG_EBUS_SOURCE,
        }
        if source_time is not None:
            base["SrcUpdateTime"] = source_time

        live = [e for e in (node.get("etas") or []) if isinstance(e, dict)]
        emitted_live = False
        for est in live:
            countdown = _as_int(est.get("countdownTime"))
            if countdown is None:
                countdown = _minutes_until_eta_time(est.get("etaTime"), reference_local)
                if countdown is None or not elapsed <= countdown <= MAX_SCHEDULE_ESTIMATE_SECONDS:
                    continue
            if countdown < 0:
                continue
            item = dict(base, EstimateTime=countdown)
            plate = _as_str(est.get("busId")) or _as_str(node.get("comeBusId"))
            if plate:
                item["PlateNumb"] = plate
            if countdown <= 0:
                item["VehicleStopStatus"] = 1  # arriving
            items.append(item)
            emitted_live = True

        if emitted_live:
            continue

        # No live countdown: use the scheduled comeTime as an estimate.
        come = _minutes_until_eta_time(node.get("comeTime"), reference_local)
        if come is None or not elapsed <= come <= MAX_SCHEDULE_ESTIMATE_SECONDS:
            continue
        item = dict(base)
        item["EstimateTime"] = come
        item["_estimated"] = True
        plate = _as_str(node.get("comeBusId"))
        if plate:
            item["PlateNumb"] = plate
        items.append(item)

    return items


def suspended_stops(payload: dict[str, Any]) -> tuple[set[str], bool]:
    """Resolve explicit suspensions by station and direction, including partial feeds."""
    suspended = set()
    for edge in _estimate_edges(payload):
        node = edge.get("node") or {}
        if node.get("isSuspended") is True and node.get("id") is not None:
            suspended.add((_as_int(node.get("goBack")), str(node["id"])))
    if not suspended:
        return set(), False

    stopped, unconfirmed = set(), set()
    for station in _station_edges(payload):
        sid = _as_stopid(station.get("sid"))
        node = station.get("node") or {}
        key = (_as_int(station.get("goBack")), str(node.get("id")))
        if sid and key[0] is not None and key in suspended:
            stopped.add(sid)
        else:
            unconfirmed.add(sid)
    # A shared stop ID can serve both directions. Keep its trip history if
    # either direction is still active or missing from the estimate response.
    return stopped - unconfirmed, bool(stopped) and not unconfirmed


def suspended_path_stops(
    static_route: dict[str, Any], payload: dict[str, Any],
) -> tuple[set[tuple[int, str]], bool]:
    """Map explicit suspensions to local (pathid, stopid) anchor keys."""
    stations = _station_edges(payload)
    sid_by_node = {str(e.get("node", {}).get("id")): _as_stopid(e.get("sid")) for e in stations}
    mapping = _map_goback_to_pathid(static_route, payload, sid_by_node)
    stopped: set[tuple[int, str]] = set()
    for edge in _estimate_edges(payload):
        node = edge.get("node") or {}
        if node.get("isSuspended") is not True:
            continue
        pathid = mapping.get(_as_int(node.get("goBack")))
        stopid = sid_by_node.get(str(node.get("id")))
        if pathid is not None and stopid:
            stopped.add((pathid, stopid))
    _, suspended = suspended_stops(payload)
    return stopped, suspended


def build_bus_items(
    routeid: str,
    static_route: dict[str, Any],
    payload: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Turn one eBus route payload's ``buses`` into TDX-shaped raw bus rows.

    Shaped for ``sync_realtime._build_buses_payload`` (PlateNumb / BusPosition /
    GPSTime), so no downstream change is needed.
    """
    if not payload:
        return []
    stations = _station_edges(payload)
    sid_by_node = {str(e.get("node", {}).get("id")): _as_stopid(e.get("sid")) for e in stations}
    goback_to_pathid = _map_goback_to_pathid(static_route, payload, sid_by_node)

    items: list[dict[str, Any]] = []
    buses = ((payload.get("buses") or {}).get("edges")) or []
    for edge in buses:
        node = (edge or {}).get("node") or {}
        plate = _as_str(node.get("id"))
        lat = _as_float(node.get("lat"))
        lon = _as_float(node.get("lon"))
        if not plate or lat is None or lon is None:
            continue
        pathid = goback_to_pathid.get(_as_int((edge or {}).get("goBack")))
        item: dict[str, Any] = {
            "PlateNumb": plate,
            "DutyStatus": 1,
            "BusPosition": {"PositionLat": lat, "PositionLon": lon},
            "BusStatus": _as_int(node.get("status")),
            "_source": TAICHUNG_EBUS_SOURCE,
        }
        if pathid is not None:
            item["Direction"] = pathid
        epoch = _as_int(node.get("dataTime"))
        if epoch is not None:
            item["GPSTime"] = datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
        items.append(item)
    return items


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _station_edges(payload: dict[str, Any]) -> list[dict[str, Any]]:
    edges = ((payload.get("stations") or {}).get("edges")) or []
    return [e for e in edges if isinstance(e, dict)]


def _estimate_edges(payload: dict[str, Any]) -> list[dict[str, Any]]:
    edges = ((payload.get("estimateTimes") or {}).get("edges")) or []
    return [e for e in edges if isinstance(e, dict)]


def _map_goback_to_pathid(
    static_route: dict[str, Any],
    payload: dict[str, Any],
    sid_by_node: dict[str, str],
) -> dict[int, int]:
    """Map eBus ``goBack`` (1/2) onto local ``pathid`` (0/1) by stop order.

    Both directions of a route share the same physical stops, so set overlap
    cannot tell them apart; only the stop *order* can. We compare each
    direction's ordered stop list (from ``estimateTimes.orderNo``) against each
    local path's ordered ``stopid`` list and keep the best (longest common
    subsequence) match.
    """
    paths = static_route.get("paths") or {}
    if not paths:
        return {}
    path_orders: dict[int, list[str]] = {}
    for pathid, meta in paths.items():
        ordered = sorted(
            (meta.get("stop_index") or {}).values(),
            key=lambda s: (_as_int(s.get("seq")) if _as_int(s.get("seq")) is not None else 10**9),
        )
        path_orders[_as_int(pathid) if _as_int(pathid) is not None else pathid] = [
            _as_stopid(s.get("stopid")) for s in ordered
        ]

    goback_orders: dict[int, list[str]] = defaultdict(list)
    for edge in _estimate_edges(payload):
        node = (edge or {}).get("node") or {}
        gb = _as_int(node.get("goBack"))
        sid = sid_by_node.get(str(node.get("id")))
        order_no = _as_int(node.get("orderNo"))
        if gb is None or not sid:
            continue
        goback_orders[gb].append((order_no if order_no is not None else 10**9, sid))

    sorted_pathids = sorted(path_orders)

    mapping: dict[int, int] = {}
    used: set[int] = set()
    scored: list[tuple[float, int, int]] = []
    for gb, pairs in goback_orders.items():
        seq = [sid for _, sid in sorted(pairs, key=lambda p: p[0])]
        for pathid, order in path_orders.items():
            score = _lcs_ratio(seq, order)
            scored.append((score, gb, pathid))
    # Assign greedily best-first so two directions do not grab the same path.
    for score, gb, pathid in sorted(scored, key=lambda s: s[0], reverse=True):
        if gb in mapping or pathid in used:
            continue
        if score <= 0:
            continue
        mapping[gb] = pathid
        used.add(pathid)
    # Fill any direction the LCS pass could not resolve — but never reuse a
    # pathid another direction already claimed. Blindly mapping goBack 2 to
    # ``sorted_pathids[1]`` put both directions on one path when goBack 1 had
    # already matched that path, blanking the real opposite direction.
    for gb in (1, 2):
        if gb in mapping:
            continue
        for candidate in sorted_pathids:
            if candidate not in used:
                mapping[gb] = candidate
                used.add(candidate)
                break
    return mapping


def _lcs_ratio(seq_a: list[str], seq_b: list[str]) -> float:
    """Length of the longest common subsequence over the longer list's length."""
    if not seq_a or not seq_b:
        return 0.0
    n, m = len(seq_a), len(seq_b)
    prev = [0] * (m + 1)
    for i in range(1, n + 1):
        cur = [0] * (m + 1)
        a = seq_a[i - 1]
        for j in range(1, m + 1):
            if a == seq_b[j - 1]:
                cur[j] = prev[j - 1] + 1
            else:
                cur[j] = max(prev[j], cur[j - 1])
        prev = cur
    return prev[m] / max(n, m)


def _minutes_until_eta_time(value: Any, now_local: datetime) -> int | None:
    """Seconds from now until an ``HH:MM`` local time, tolerating midnight.

    Never raises: a malformed time (e.g. ``"24:00"`` or ``"bogus"``) returns
    None so only that row is skipped, instead of taking down every other ETA on
    the route with a ValueError. ``24:00`` is accepted as the next midnight.
    """
    text = _as_str(value)
    if not text or ":" not in text:
        return None
    try:
        hh_str, mm_str = text.split(":", 1)
        hh = int(hh_str)
        mm = int(mm_str[:2])
    except (ValueError, IndexError):
        return None
    if hh < 0 or hh > 24 or mm < 0 or mm > 59:
        return None
    extra_day = 0
    if hh == 24:
        if mm != 0:
            return None
        hh = 0
        extra_day = 1
    try:
        target = now_local.replace(hour=hh, minute=mm, second=0, microsecond=0)
    except ValueError:
        return None
    if extra_day:
        target = target + timedelta(days=extra_day)
    delta = int((target - now_local).total_seconds())
    if delta < -3600:  # clearly in the past -> tomorrow
        delta += 86400
    return delta


def _epoch_to_iso(epoch: float) -> str:
    """Render an epoch as an ISO-8601 UTC timestamp downstream can parse."""
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()


def _taipei_date() -> str:
    return datetime.now(tz=_TAIPEI_TZ).strftime("%Y-%m-%d")


def _as_stopid(value: Any) -> str | None:
    text = _as_str(value)
    return text or None


def _as_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
