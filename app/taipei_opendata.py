"""Taipei City public ETA snapshot, used only on a temporary TDX outage.

臺北市公共運輸處「臺北市預估到站時間(公車)」, OGDL 1.0.
https://data.taipei/dataset/detail?id=f11a5af0-7b37-48ef-98cc-f6f102ed43c6
"""
from __future__ import annotations

import gzip
import io
import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from app.request_budget import remaining_seconds, request_budget, request_timeout
from app.route_aliases import RouteAliasIndex

TAIPEI_SOURCE = "taipei_opendata"
_URL = "https://tcgbusfs.blob.core.windows.net/blobbus/GetEstimateTime.gz"
_ZONE = timezone(timedelta(hours=8))
_MAX_GZIP = 1 << 20
_MAX_JSON = 8 << 20


@dataclass(frozen=True)
class TaipeiEstimates:
    captured: datetime
    seconds: dict[tuple[str, int, str], int]

    @property
    def attribution(self) -> str:
        return (f"臺北市公共運輸處 {self.captured.year}「臺北市預估到站時間(公車)」"
                "依政府資料開放授權條款第1版釋出，請遵循條款利用：https://data.gov.tw/license")

    def route_items(self, route: dict[str, Any], aliases: RouteAliasIndex) -> list[dict[str, Any]]:
        # This feed has the *main* RouteID, never a SubRouteUID. Do not
        # derive a route via trailing digits, names or directionless stops.
        items = []
        age = int(time.time()) - int(self.captured.timestamp())
        for direction, path in route["paths"].items():
            uid = aliases.exact_route_uid(route["routeid"], direction)
            if uid is None or not uid.startswith("TPE"):
                continue
            for stop in path["stop_index"]:
                eta = self.seconds.get((uid, direction, stop))
                if eta is None or eta < age:
                    continue
                items.append({
                    "Direction": direction, "StopID": stop, "EstimateTime": eta,
                    "SrcUpdateTime": self.captured.isoformat(), "_source": TAIPEI_SOURCE,
                })
        return items


def _download() -> TaipeiEstimates:
    with requests.get(_URL, timeout=request_timeout(2.0), stream=True, allow_redirects=False,
                      headers={"User-Agent": "busapiserver/1.0", "Accept-Encoding": "identity"}) as response:
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError("expected the complete city ETA feed")
        data = bytearray()
        for chunk in response.iter_content(64 * 1024):
            remaining_seconds()
            data.extend(chunk)
            if len(data) > _MAX_GZIP:
                raise ValueError("oversized Taipei gzip")
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
        raw = stream.read(_MAX_JSON + 1)
    if len(raw) > _MAX_JSON:
        raise ValueError("oversized Taipei ETA payload")
    payload = json.loads(raw)
    info = payload["EssentialInfo"]
    if info["Location"]["name"] not in ("台北市", "臺北市"):
        raise ValueError("unexpected city in Taipei ETA snapshot")
    captured = datetime.strptime(info["UpdateTime"], "%Y/%m/%d %H:%M:%S")
    rows = payload["BusInfo"]
    if not isinstance(rows, list):
        raise ValueError("invalid Taipei ETA rows")
    seconds = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        direction = str(row.get("GoBack"))
        # 2/3 are service states, not directions. Negative ETAs are also
        # status codes; never turn them into arrivals or pick a nearby stop.
        if direction not in ("0", "1"):
            continue
        route, stop, eta = (str(row.get(k)) for k in ("RouteID", "StopID", "EstimateTime"))
        if not all(v.isascii() and v.isdecimal() and len(v) <= 10 for v in (route, stop, eta)):
            continue
        key = ("TPE" + route, int(direction), stop)
        value = int(eta)
        if seconds.setdefault(key, value) != value:
            seconds[key] = -1  # conflicting rows do not establish a countdown
    return TaipeiEstimates(captured.replace(tzinfo=_ZONE), seconds)


class TaipeiOpenData:
    """One snapshot per service, serialized by the existing Taipei refresh lock."""

    def __init__(self) -> None:
        self._next_fetch = 0.0
        self._data: TaipeiEstimates | None = None

    def current(self, max_age: int) -> TaipeiEstimates | None:
        if time.monotonic() >= self._next_fetch:
            # A failed download must not cause a per-route retry storm.
            self._next_fetch = time.monotonic() + 20
            self._data = None
            with request_budget(2.0):
                data = _download()
                remaining_seconds()
                self._data = data
        data = self._data
        if data is None or not 0 <= time.time() - data.captured.timestamp() <= max_age:
            return None
        return data
