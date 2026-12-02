from __future__ import annotations

import unittest
from datetime import datetime

from datetime import timedelta, timezone
from unittest.mock import patch

import requests

from app.taichung_ebus import (
    TAICHUNG_EBUS_SOURCE,
    TaichungEbusClient,
    TaichungEbusError,
    _minutes_until_eta_time,
    build_bus_items,
    build_eta_items,
    normalize_route_name,
    suspended_stops,
)


def _static_route(paths_stopids: dict[int, list[str]]) -> dict:
    paths = {}
    for pathid, stopids in paths_stopids.items():
        stop_index = {
            stopid: {"seq": seq, "stopid": stopid, "name": stopid}
            for seq, stopid in enumerate(stopids, start=1)
        }
        paths[pathid] = {
            "pathid": pathid,
            "name": f"Path {pathid}",
            "stops": list(stop_index.values()),
            "stop_index": stop_index,
        }
    return {"routeid": "TXG1", "name": "1", "paths": paths}


def _payload(stations, estimates, buses=None) -> dict:
    return {
        "stations": {"edges": stations},
        "estimateTimes": {"edges": estimates},
        "buses": {"edges": buses or []},
    }


def _station(sid: str, node_id: str, goback: int) -> dict:
    return {"sid": sid, "goBack": goback, "node": {"id": node_id, "name": sid}}


def _estimate(node_id: str, goback: int, order: int, **kw) -> dict:
    node = {"id": node_id, "goBack": goback, "orderNo": order, "isSuspended": False}
    node.update(kw)
    return {"node": node}


class NormalizeRouteNameTests(unittest.TestCase):
    def test_normalizes_width_space_and_tai_variant(self) -> None:
        self.assertEqual(normalize_route_name("１０５副"), "105副")
        self.assertEqual(normalize_route_name("臺中 1"), "台中1")
        self.assertEqual(normalize_route_name("  300 "), "300")
        self.assertEqual(normalize_route_name(None), "")


class BuildEtaItemsTests(unittest.TestCase):
    def test_partial_suspension_preserves_an_unconfirmed_direction(self) -> None:
        payload = _payload(
            [_station("A", "a1", 1), _station("B", "b1", 1), _station("B", "b2", 2)],
            [_estimate("a1", 1, 1, isSuspended=True), _estimate("b1", 1, 2, isSuspended=True)],
        )
        self.assertEqual(suspended_stops(payload), ({"A"}, False))
        payload["estimateTimes"]["edges"].append(_estimate("b2", 2, 1, isSuspended=True))
        self.assertEqual(suspended_stops(payload), ({"A", "B"}, True))
        self.assertEqual(suspended_stops({}), (set(), False))

    def test_maps_stop_ids_and_directions_with_live_countdowns(self) -> None:
        static = _static_route({0: ["A", "B", "C"], 1: ["C", "B", "A"]})
        payload = _payload(
            stations=[
                _station("A", "nA", 1), _station("B", "nB", 1), _station("C", "nC", 1),
                _station("C", "mC", 2), _station("B", "mB", 2), _station("A", "mA", 2),
            ],
            estimates=[
                _estimate("nA", 1, 1, etas=[{"countdownTime": 30, "busId": "BUS1"}]),
                _estimate("nB", 1, 2, etas=[{"countdownTime": 90, "busId": "BUS1"}]),
                _estimate("mC", 2, 1, etas=[{"countdownTime": 0, "busId": "BUS2"}]),
            ],
        )
        items = build_eta_items("TXG1", static, payload, now_ts=1_000_000)

        by_key = {(i["Direction"], i["StopID"]): i for i in items}
        # goBack 1 -> path 0 (A,B,C order), goBack 2 -> path 1 (C,B,A order)
        self.assertIn((0, "A"), by_key)
        self.assertIn((0, "B"), by_key)
        self.assertIn((1, "C"), by_key)
        self.assertEqual(by_key[(0, "A")]["EstimateTime"], 30)
        self.assertEqual(by_key[(0, "A")]["PlateNumb"], "BUS1")
        self.assertEqual(by_key[(0, "A")]["_source"], TAICHUNG_EBUS_SOURCE)
        # countdown 0 -> arriving
        self.assertEqual(by_key[(1, "C")]["VehicleStopStatus"], 1)

    def test_uses_scheduled_come_time_when_no_countdown(self) -> None:
        static = _static_route({0: ["A", "B"]})
        now_ts = int(datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=8))).timestamp())
        payload = _payload(
            stations=[_station("A", "nA", 1), _station("B", "nB", 1)],
            estimates=[
                _estimate("nA", 1, 1, comeTime="12:10", comeBusId="BUS9"),
                _estimate("nB", 1, 2, comeTime="12:20"),
            ],
        )
        items = build_eta_items("TXG1", static, payload, now_ts=now_ts)
        by_stop = {i["StopID"]: i for i in items}
        self.assertEqual(by_stop["A"]["EstimateTime"], 600)
        self.assertTrue(by_stop["A"]["_estimated"])
        self.assertEqual(by_stop["B"]["EstimateTime"], 1200)

    def test_drops_far_future_scheduled_times(self) -> None:
        static = _static_route({0: ["A"]})
        now_ts = int(datetime(2026, 12, 1, 23, 50, 0, tzinfo=timezone(timedelta(hours=8))).timestamp())
        # 00:10 is 20 min away (rolls over midnight) -> kept
        payload = _payload(
            stations=[_station("A", "nA", 1)],
            estimates=[_estimate("nA", 1, 1, comeTime="00:10")],
        )
        items = build_eta_items("TXG1", static, payload, now_ts=now_ts)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["EstimateTime"], 1200)

        # A time ~23h ahead (next-day first bus) exceeds the horizon -> dropped
        payload_far = _payload(
            stations=[_station("A", "nA", 1)],
            estimates=[_estimate("nA", 1, 1, comeTime="22:00")],
        )
        self.assertEqual(build_eta_items("TXG1", static, payload_far, now_ts=now_ts), [])

    def test_skips_suspended_and_unknown_stops(self) -> None:
        static = _static_route({0: ["A"]})
        payload = _payload(
            stations=[_station("A", "nA", 1)],
            estimates=[
                {"node": {"id": "nA", "goBack": 1, "orderNo": 1, "isSuspended": True,
                          "etas": [{"countdownTime": 30}]}},
                _estimate("ZZZ", 1, 2, etas=[{"countdownTime": 30}]),
            ],
        )
        self.assertEqual(build_eta_items("TXG1", static, payload, now_ts=1_000_000), [])

    def test_empty_or_none_payload_returns_empty(self) -> None:
        static = _static_route({0: ["A"]})
        self.assertEqual(build_eta_items("TXG1", static, None), [])
        self.assertEqual(build_eta_items("TXG1", static, {}), [])

    def test_live_countdown_carries_fetch_reference_time(self) -> None:
        # A cached payload keeps its original _fetched_at; the emitted row must
        # carry SrcUpdateTime so downstream subtracts elapsed time instead of
        # replaying the same countdown with a fresh reference (backwards jump).
        static = _static_route({0: ["A"]})
        base_ts = 1_000_000
        payload = _payload(
            stations=[_station("A", "nA", 1)],
            estimates=[_estimate("nA", 1, 1, etas=[{"countdownTime": 45, "busId": "B1"}])],
        )
        payload["_fetched_at"] = base_ts
        item = build_eta_items("TXG1", static, payload, now_ts=base_ts + 16)[0]
        self.assertEqual(item["EstimateTime"], 45)
        self.assertEqual(item["SrcUpdateTime"], datetime.fromtimestamp(base_ts, tz=timezone.utc).isoformat())
        # Served 16s after capture, the pipeline can recover the true 29s.
        src_ts = datetime.fromisoformat(item["SrcUpdateTime"]).timestamp()
        self.assertEqual(item["EstimateTime"] - int((base_ts + 16) - src_ts), 29)

    def test_eta_time_far_ahead_is_capped_and_does_not_drop_route(self) -> None:
        static = _static_route({0: ["A", "B"]})
        noon = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=8)))
        payload = _payload(
            stations=[_station("A", "nA", 1), _station("B", "nB", 1)],
            estimates=[
                # 10:00 at noon is ~22h ahead: an etaTime with no cap used to
                # leak as 79,200s. It must be dropped, but only this row.
                _estimate("nA", 1, 1, etas=[{"etaTime": "10:00"}]),
                _estimate("nB", 1, 2, etas=[{"countdownTime": 30, "busId": "B1"}]),
            ],
        )
        items = build_eta_items("TXG1", static, payload, now_ts=int(noon.timestamp()))
        by_stop = {i["StopID"]: i for i in items}
        self.assertNotIn("A", by_stop)
        self.assertEqual(by_stop["B"]["EstimateTime"], 30)

    def test_come_time_24_00_is_safe_and_capped(self) -> None:
        static = _static_route({0: ["A"]})
        noon = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=8)))
        payload = _payload(
            stations=[_station("A", "nA", 1)],
            estimates=[_estimate("nA", 1, 1, comeTime="24:00")],
        )
        # No ValueError; 12h ahead exceeds the horizon so it is simply dropped.
        self.assertEqual(build_eta_items("TXG1", static, payload, now_ts=int(noon.timestamp())), [])


class BuildBusItemsTests(unittest.TestCase):
    def test_maps_plate_position_and_direction(self) -> None:
        static = _static_route({0: ["A", "B"], 1: ["B", "A"]})
        payload = _payload(
            stations=[_station("A", "nA", 1), _station("B", "mB", 2)],
            estimates=[],
            buses=[{
                "goBack": 1,
                "node": {"id": "KKA-1234", "lat": 24.1, "lon": 120.6,
                         "dataTime": "1764550336", "status": 0},
            }],
        )
        items = build_bus_items("TXG1", static, payload)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["PlateNumb"], "KKA-1234")
        self.assertEqual(items[0]["BusPosition"], {"PositionLat": 24.1, "PositionLon": 120.6})
        self.assertEqual(items[0]["Direction"], 0)

    def test_opposite_directions_never_share_a_pathid(self) -> None:
        # goBack 1's stop order matches pathid 1; goBack 2 has no order to score
        # by. The old default mapped goBack 2 to sorted_pathids[1] == 1 as well,
        # putting both directions on one path. It must take the unused pathid 0.
        static = _static_route({0: ["A", "B", "C"], 1: ["C", "B", "A"]})
        payload = _payload(
            stations=[
                _station("C", "nC", 1), _station("B", "nB", 1), _station("A", "nA", 1),
                _station("A", "mA", 2), _station("B", "mB", 2), _station("C", "mC", 2),
            ],
            estimates=[
                _estimate("nC", 1, 1), _estimate("nB", 1, 2), _estimate("nA", 1, 3),
            ],
            buses=[{"goBack": 2, "node": {
                "id": "BUS-2", "lat": 24.1, "lon": 120.6, "dataTime": "1764550336", "status": 0,
            }}],
        )
        items = build_bus_items("TXG1", static, payload)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["PlateNumb"], "BUS-2")
        self.assertNotEqual(items[0]["Direction"], 1)
        self.assertEqual(items[0]["Direction"], 0)


class MinutesUntilEtaTimeTests(unittest.TestCase):
    def test_parses_and_handles_midnight(self) -> None:
        now = datetime(2026, 12, 1, 23, 50, 0, tzinfo=timezone(timedelta(hours=8)))
        self.assertEqual(_minutes_until_eta_time("00:10", now), 1200)
        self.assertEqual(_minutes_until_eta_time("23:55", now), 300)
        self.assertIsNone(_minutes_until_eta_time("bogus", now))
        self.assertIsNone(_minutes_until_eta_time(None, now))

    def test_accepts_24_00_and_rejects_invalid_without_raising(self) -> None:
        now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=8)))
        # "24:00" means the coming midnight, never a ValueError.
        self.assertEqual(_minutes_until_eta_time("24:00", now), 12 * 3600)
        self.assertIsNone(_minutes_until_eta_time("24:30", now))
        self.assertIsNone(_minutes_until_eta_time("25:00", now))


class _FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._payload


class TaichungEbusClientTests(unittest.TestCase):
    def test_route_index_normalizes_and_caches(self) -> None:
        client = TaichungEbusClient()
        calls = {"n": 0}

        def fake_graphql(query):
            calls["n"] += 1
            return {"routes": {"edges": [
                {"node": {"id": "1", "name": "1"}},
                {"node": {"id": "1051", "name": "105副"}},
                {"node": {"id": "300", "name": "300"}},
            ]}}

        client._graphql = fake_graphql  # type: ignore[assignment]
        index = client.route_name_to_xno()
        self.assertEqual(index[normalize_route_name("105副")], 1051)
        self.assertEqual(index[normalize_route_name("300")], 300)
        # Second call served from cache, no extra upstream call.
        client.route_name_to_xno()
        self.assertEqual(calls["n"], 1)

    def test_fetch_route_payload_caches_and_returns_none_for_missing(self) -> None:
        client = TaichungEbusClient()
        calls = {"n": 0}

        def fake_graphql(query):
            calls["n"] += 1
            if "xno:999" in query:
                return {"route": None}
            return {"route": {"id": "1", "stations": {"edges": []}}}

        client._graphql = fake_graphql  # type: ignore[assignment]
        self.assertIsNotNone(client.fetch_route_payload(1))
        self.assertIsNotNone(client.fetch_route_payload(1))
        self.assertEqual(calls["n"], 1)  # cached
        self.assertIsNone(client.fetch_route_payload(999))

    def test_fetch_route_payloads_swallows_per_route_errors(self) -> None:
        client = TaichungEbusClient()

        def fake_fetch(xno):
            if xno == 2:
                raise TaichungEbusError("boom")
            return {"id": str(xno)}

        client.fetch_route_payload = fake_fetch  # type: ignore[assignment]
        result = client.fetch_route_payloads([1, 2, 3])
        self.assertEqual(set(result), {1, 3})

    def test_fetch_route_payloads_keeps_earlier_routes_when_budget_runs_out(self) -> None:
        # One exhausted budget must not discard the routes already fetched.
        client = TaichungEbusClient()
        client.fetch_route_payload = lambda xno: {"id": str(xno)}  # type: ignore[assignment]
        calls = {"n": 0}

        def fake_remaining():
            calls["n"] += 1
            if calls["n"] > 2:
                raise requests.Timeout("Upstream request budget exhausted")
            return 1.0

        with patch("app.taichung_ebus.remaining_seconds", side_effect=fake_remaining):
            result = client.fetch_route_payloads([1, 2, 3])
        self.assertEqual(set(result), {1, 2})

    def test_cached_route_not_found_is_not_refetched(self) -> None:
        client = TaichungEbusClient()
        calls = {"n": 0}

        def fake_graphql(query):
            calls["n"] += 1
            return {"route": None}

        client._graphql = fake_graphql  # type: ignore[assignment]
        self.assertIsNone(client.fetch_route_payload(999))
        self.assertIsNone(client.fetch_route_payload(999))
        # The null result is cached (not re-read as a miss): one upstream call.
        self.assertEqual(calls["n"], 1)

    def test_graphql_raises_on_error_payload(self) -> None:
        client = TaichungEbusClient()
        client._session.post = lambda *a, **k: _FakeResponse(  # type: ignore[assignment]
            {"errors": [{"message": "bad"}]}
        )
        with self.assertRaises(TaichungEbusError):
            client._graphql("{ x }")

    def test_graphql_raises_on_http_error(self) -> None:
        client = TaichungEbusClient()
        client._session.post = lambda *a, **k: _FakeResponse({}, status_code=500)  # type: ignore[assignment]
        with self.assertRaises(RuntimeError):
            client._graphql("{ x }")


if __name__ == "__main__":
    unittest.main()
