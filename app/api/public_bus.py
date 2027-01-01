"""Indexable bus directory. Rendering reads only the local transit snapshot."""

from __future__ import annotations

import json
import re
import sqlite3
import time
from collections import defaultdict
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote
from xml.etree import ElementTree as ET

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse
from jinja2 import Environment, FileSystemLoader, StrictUndefined

from app.config import CITY_PREFIX_TO_NAME
from app.db import connect_readonly, has_route_subroutes_table, load_route_static, resolve_db_path
from app.integrations.transit import app_route_path
from app.logging_utils import get_logger
from app.rate_limit import enforce_rate_limit
from app.sync_realtime import REALTIME_MAX_AGE_SECONDS

router = APIRouter(include_in_schema=False, dependencies=[Depends(enforce_rate_limit)])
LOGGER = get_logger("public_bus")
TEMPLATES = Environment(
    loader=FileSystemLoader(Path(__file__).resolve().parents[1] / "web" / "bus"),
    autoescape=True,
    undefined=StrictUndefined,
    trim_blocks=True,
    lstrip_blocks=True,
)
CACHE = {"Cache-Control": "public, max-age=300"}
SITEMAP_SIZE = 50_000
DIRECTORY = ("全台公車", "/bus")
REGIONS = {
    "TPE": "台北市",
    "NWT": "新北市",
    "KEE": "基隆市",
    "TAO": "桃園市",
    "HSZ": "新竹市",
    "HSQ": "新竹縣",
    "MIA": "苗栗縣",
    "TXG": "台中市",
    "CHA": "彰化縣",
    "NAN": "南投縣",
    "YUN": "雲林縣",
    "CYI": "嘉義市",
    "CYQ": "嘉義縣",
    "TNN": "台南市",
    "KHH": "高雄市",
    "PIF": "屏東縣",
    "ILA": "宜蘭縣",
    "HUA": "花蓮縣",
    "TTT": "台東縣",
    "PEN": "澎湖縣",
    "KIN": "金門縣",
    "LIE": "連江縣",
    "INT": "公路客運",
}
SLUGS = {prefix: name.lower() for prefix, name in CITY_PREFIX_TO_NAME.items()}
PREFIXES = {slug: prefix for prefix, slug in SLUGS.items()}


def _region(prefix: str) -> tuple[str, str]:
    name = REGIONS[prefix] + ("" if prefix == "INT" else "公車")
    return name, "/bus/" + SLUGS[prefix]


def _route_url(routeid: str) -> str:
    return _region(routeid[:3])[1] + "/" + quote(routeid, safe="")


def _valid_id(routeid: str) -> bool:
    return (
        routeid[:3] in REGIONS
        and bool(re.fullmatch(r"[\w.~-]{4,128}", routeid))
        and len(quote(routeid)) <= 512
    )


def _unavailable() -> HTTPException:
    return HTTPException(
        503, "公車路線資料更新中，請稍後再試。", headers={"Retry-After": "300", "Cache-Control": "no-store"}
    )


@contextmanager
def _snapshot(path: Path):
    # Never create an empty database while a replica is bootstrapping.
    try:
        db = connect_readonly(path)
        try:
            db.execute("BEGIN")
            if not db.execute("SELECT 1 FROM stops LIMIT 1").fetchone():
                raise _unavailable()
            yield db
        finally:
            db.close()
    except sqlite3.Error as error:
        LOGGER.warning("Transit snapshot unavailable: %s", error)
        raise _unavailable() from error


def _route_order(route: dict) -> tuple:
    # Sort 2 before 10 and 紅2 before 紅10 without changing route identity.
    parts = re.split(r"(\d+)", route["name"].casefold())
    return tuple((len(s.lstrip("0")), s.lstrip("0")) if i % 2 else s for i, s in enumerate(parts))


def _catalog(request: Request) -> dict[str, list[dict]]:
    path = resolve_db_path(request.app.state.settings.db_path)
    try:
        stat = path.stat()
    except OSError as error:
        raise _unavailable() from error
    # Atomic primary swaps and replica generation changes invalidate immediately.
    return _read_catalog(path, stat.st_ino, stat.st_mtime_ns, int(time.monotonic() // 300))


@lru_cache(maxsize=2)
def _read_catalog(path: Path, inode: int, mtime: int, interval: int) -> dict[str, list[dict]]:
    """Read one representative direction per route, with indexed terminal lookups."""
    groups = defaultdict(list)
    with _snapshot(path) as db:
        rows = db.execute("""
            SELECT r.routeid, r.name,
                (SELECT name FROM stops WHERE routeid = r.routeid AND pathid = p.pathid
                 ORDER BY seq LIMIT 1) AS origin,
                (SELECT name FROM stops WHERE routeid = r.routeid AND pathid = p.pathid
                 ORDER BY seq DESC LIMIT 1) AS destination
            FROM routes r
            JOIN paths p ON p.routeid = r.routeid AND p.pathid = (
                SELECT d.pathid FROM paths d WHERE d.routeid = r.routeid
                AND EXISTS (SELECT 1 FROM stops WHERE routeid = r.routeid
                            AND pathid = d.pathid LIMIT 1 OFFSET 1)
                ORDER BY d.pathid LIMIT 1
            )
            WHERE trim(r.name) <> ''
            ORDER BY r.routeid
        """)
        for row in rows:
            uid = row["routeid"]
            if _valid_id(uid):
                groups[uid[:3]].append(dict(row, url=_route_url(uid)))
    if not groups:
        raise _unavailable()
    for routes in groups.values():
        routes.sort(key=_route_order)
    return {prefix: groups[prefix] for prefix in REGIONS if prefix in groups}


def _page(request: Request, template: str, crumbs: list, title: str, description: str, **context):
    settings = request.app.state.settings
    origin = settings.auth_public_base_url
    crumbs = [("YABus", "/"), DIRECTORY, *crumbs]
    structured = {
        "@context": "https://schema.org",
        "@type": "BreadcrumbList",
        "itemListElement": [
            {"@type": "ListItem", "position": i, "name": name, "item": origin + path}
            for i, (name, path) in enumerate(crumbs, 1)
        ],
    }
    html = TEMPLATES.get_template(template).render(
        title=title + "｜YABus",
        description=description,
        canonical=origin + crumbs[-1][1],
        origin=origin,
        app_url=settings.app_public_base_url,
        crumbs=crumbs,
        structured=structured,
        **context,
    )
    return HTMLResponse(html, headers=CACHE)


@router.api_route("/bus", methods=["GET", "HEAD"])
def directory(request: Request):
    cities = [(*_region(prefix), len(routes)) for prefix, routes in _catalog(request).items()]
    return _page(
        request,
        "directory.html",
        [],
        "全台公車路線查詢與公路客運",
        "依縣市瀏覽公車與公路客運路線，查詢去回程站牌、班次與即時到站時間。",
        cities=cities,
    )


@router.api_route("/bus/{city}", methods=["GET", "HEAD"])
def city_routes(request: Request, city: str):
    prefix = PREFIXES.get(city)
    if not prefix or not (routes := _catalog(request).get(prefix)):
        raise HTTPException(404, "找不到這個地區。")
    name, path = _region(prefix)
    return _page(
        request,
        "city.html",
        [(name, path)],
        name + "路線與站牌查詢",
        f"瀏覽{name}的 {len(routes)} 條路線，依路線名稱或起訖站找車，查看沿途站牌與即時到站時間。",
        name=name,
        routes=routes,
    )


_DAYS = {"mon": "一", "tue": "二", "wed": "三", "thu": "四", "fri": "五", "sat": "六", "sun": "日"}


def _service_days(days: dict) -> str:
    weekdays = "".join(label for key, label in _DAYS.items() if days.get(key) in (1, "1"))
    labels = {"一二三四五六日": "週一至週日", "一二三四五": "週一至週五", "六日": "週六、日"}
    text = labels.get(weekdays, "週" + "、".join(weekdays) if weekdays else "")
    if days.get("holiday") in (1, "1"):
        return text + ("、" if text else "") + "國定假日"
    return text


def _clock(value) -> str:
    # Keep after-midnight service times (e.g. 25:10) as published.
    if isinstance(value, str) and re.fullmatch(r"\d{1,2}:[0-5]\d(?::[0-5]\d)?", value):
        hour, minute, *_ = value.split(":")
        return f"{hour.zfill(2)}:{minute}"
    return ""


def _schedules(db: sqlite3.Connection, routeid: str, paths: dict) -> dict:
    """Only label a departure as such if it matches this direction's first stop."""
    groups = defaultdict(lambda: defaultdict(set))
    for row in db.execute(
        """
        SELECT direction, kind, service_days, payload FROM route_schedules WHERE routeid = ?
    """,
        (routeid,),
    ):
        path = paths.get(row["direction"])
        if not path:
            continue
        try:
            days = _service_days(json.loads(row["service_days"]))
            data = json.loads(row["payload"])
            if not days:
                continue
            if row["kind"] == "frequency":
                start, end = _clock(data.get("start")), _clock(data.get("end"))
                if not start or not end:
                    continue
                label = f"{start}–{end}"
                low, high = data.get("min_headway"), data.get("max_headway")
                if isinstance(low, int) and isinstance(high, int) and 0 < low <= high:
                    interval = str(low) if low == high else f"{low}–{high}"
                    label += f"（約 {interval} 分一班）"
                kind = "行駛時段"
            elif row["kind"] == "timetable":
                first = min(data.get("stop_times") or [], key=lambda st: int(st["seq"]))
                if str(first["stopid"]) != path["stops"][0]["stopid"]:
                    continue
                label = _clock(first.get("departure"))
                kind = "起站發車"
            else:
                continue
            if label:
                groups[row["direction"]][(days, kind)].add(label)
        except (ValueError, KeyError, TypeError, AttributeError):
            continue
    return {
        pid: [(days, kind, sorted(values)) for (days, kind), values in sorted(rows.items())]
        for pid, rows in groups.items()
    }


@router.api_route("/bus/{city}/{routeid}", methods=["GET", "HEAD"])
def route_detail(request: Request, city: str, routeid: str):
    settings = request.app.state.settings
    if not _valid_id(routeid) or PREFIXES.get(city) != routeid[:3]:
        raise HTTPException(404, "找不到這條路線。")
    with _snapshot(settings.db_path) as db:
        # Resolve aliases inside the same read transaction as the stop list.
        uid = routeid
        if has_route_subroutes_table(db):
            alias = db.execute(
                "SELECT routeid FROM route_subroutes WHERE subroute_uid = ?", (routeid,)
            ).fetchone()
            if alias:
                uid = alias["routeid"]
        route = load_route_static(db, uid)
        if not route or not _valid_id(uid) or not route["name"].strip():
            raise HTTPException(404, "找不到這條路線。")
        paths = {k: p for k, p in route["paths"].items() if len(p["stops"]) >= 2}
        if not paths:
            raise HTTPException(404, "找不到這條路線的站序。")
        if uid != routeid:
            return RedirectResponse(_route_url(uid), status_code=301)
        operators = [
            row[0]
            for row in db.execute(
                """
            SELECT o.name FROM route_operators ro JOIN operators o USING (operator_id)
            WHERE ro.routeid = ? ORDER BY ro.seq
        """,
                (uid,),
            )
            if row[0]
        ]
        schedules = _schedules(db, uid, paths)
    region = _region(uid[:3])
    stops = next(iter(paths.values()))["stops"]
    endpoints = f"{stops[0]['name']} → {stops[-1]['name']}"
    name = route["name"]
    heading = f"{region[0]} {name}" + (" 路" if name.isdecimal() and uid[:3] != "INT" else "")
    features = "站牌、時刻表與即時到站" if schedules else "站牌與即時到站"
    return _page(
        request,
        "route.html",
        [region, (name, _route_url(uid))],
        f"{heading}（{endpoints}）{features}",
        f"查詢{heading}（{endpoints}）的沿途{features}。"
        + ("營運業者：" + "、".join(operators) + "。" if operators else ""),
        heading=heading,
        paths=paths.values(),
        operators=operators,
        schedules=schedules,
        route_link=app_route_path(uid),
        realtime_url=f"/api/v1/routes/{quote(uid, safe='')}/realtime",
        max_age=REALTIME_MAX_AGE_SECONDS,
    )


@router.api_route("/robots.txt", methods=["GET", "HEAD"])
def robots(request: Request):
    origin = request.app.state.settings.auth_public_base_url
    return PlainTextResponse(
        f"User-agent: *\nAllow: /\nDisallow: /downloads/\n\nSitemap: {origin}/sitemap.xml\n",
        headers=CACHE,
    )


def _sitemap(request: Request, page: int | None = None):
    origin = request.app.state.settings.auth_public_base_url
    paths = ["/", "/about", "/privacy-policy", "/terms-of-service", "/bus"]
    for prefix, routes in _catalog(request).items():
        paths.append(_region(prefix)[1])
        paths.extend(route["url"] for route in routes)
    count = (len(paths) + SITEMAP_SIZE - 1) // SITEMAP_SIZE
    if page is not None and (page < 1 or page > count or count == 1):
        raise HTTPException(404, "Sitemap not found")
    if page is None and count > 1:
        paths = [f"/sitemap-{i}.xml" for i in range(1, count + 1)]
        root, child = "sitemapindex", "sitemap"
    else:
        start = ((page or 1) - 1) * SITEMAP_SIZE
        paths = paths[start : start + SITEMAP_SIZE]
        root, child = "urlset", "url"
    xml = ET.Element(root, xmlns="http://www.sitemaps.org/schemas/sitemap/0.9")
    for path in paths:
        ET.SubElement(ET.SubElement(xml, child), "loc").text = origin + path
    return Response(
        ET.tostring(xml, encoding="utf-8", xml_declaration=True), media_type="application/xml", headers=CACHE
    )


@router.api_route("/sitemap.xml", methods=["GET", "HEAD"])
def sitemap(request: Request):
    return _sitemap(request)


@router.api_route("/sitemap-{page:int}.xml", methods=["GET", "HEAD"])
def sitemap_part(request: Request, page: int):
    return _sitemap(request, page)
