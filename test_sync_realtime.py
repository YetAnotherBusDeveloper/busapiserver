from __future__ import annotations

import tempfile
import threading
import time
import unittest
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import ANY, Mock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from requests import Timeout

from app.api import routes
from app.config import Settings
from app.db import get_connection, init_db
from app.realtime_health import EmptyRealtimeMonitor
from app.request_budget import remaining_seconds
from app.sync_realtime import (
    REALTIME_MAX_AGE_SECONDS,
    TAICHUNG_MAX_CONDITIONAL_BATCHES,
    LastNativePlateState,
    RealtimeService,
    RouteBusesService,
    _extract_and_store_eta_travel_times,
)
from app.tdx_client import TDXJSONResponse


class _FakeTDXClient:
    def __init__(self) -> None:
        self.eta_payload_by_route: dict[str, list[dict]] = {}
        self.buses_payload_by_route: dict[str, list[dict]] = {}
        self.near_stop_payload_by_route: dict[str, list[dict]] = {}
        self.near_stop_requests: list[tuple[str, list[str]]] = []

    def fetch_realtime_near_stop_batch(self, city: str, routeids: list[str]) -> TDXJSONResponse:
        self.near_stop_requests.append((city, list(routeids)))
        payload: list[dict] = []
        for routeid in routeids:
            payload.extend(self.near_stop_payload_by_route.get(routeid, []))
        return TDXJSONResponse(payload=payload, status_code=200, last_modified=None)

    def fetch_estimated_time_of_arrival_batch(
        self,
        city: str,
        routeids: list[str],
        *,
        if_modified_since: str | None = None,
    ) -> TDXJSONResponse:
        payload: list[dict] = []
        for routeid in routeids:
            payload.extend(self.eta_payload_by_route.get(routeid, []))
        return TDXJSONResponse(payload=payload, status_code=200, last_modified=None)

    def fetch_estimated_time_of_arrival(self, city: str, routeid: str) -> list[dict]:
        return list(self.eta_payload_by_route.get(routeid, []))

    def fetch_realtime_by_frequency_batch(
        self,
        city: str,
        routeids: list[str],
        *,
        if_modified_since: str | None = None,
    ) -> TDXJSONResponse:
        payload: list[dict] = []
        for routeid in routeids:
            payload.extend(self.buses_payload_by_route.get(routeid, []))
        return TDXJSONResponse(payload=payload, status_code=200, last_modified=None)

    def fetch_realtime_by_frequency(self, city: str, routeid: str) -> list[dict]:
        return list(self.buses_payload_by_route.get(routeid, []))


class _FakeNtpcOpenDataClient:
    def __init__(self) -> None:
        self.eta_payload_by_route: dict[str, list[dict]] = {}
        self.requested_routeids: list[list[str]] = []

    def fetch_estimated_time_of_arrival_by_subroute(
        self,
        routeids: list[str],
    ) -> dict[str, list[dict]]:
        self.requested_routeids.append(list(routeids))
        return {
            routeid: list(self.eta_payload_by_route.get(routeid, []))
            for routeid in routeids
        }


class _FakeTaichungEbusClient:
    def __init__(self) -> None:
        self.payload_by_xno: dict[int, dict] = {}
        self.name_to_xno: dict[str, int] = {}
        self.requested_xnos: list[list[int]] = []

    def route_name_to_xno(self) -> dict[str, int]:
        return dict(self.name_to_xno)

    def fetch_route_payload(self, xno: int) -> dict | None:
        return self.payload_by_xno.get(xno)

    def fetch_route_payloads(self, xnos) -> dict[int, dict]:
        requested = [int(x) for x in xnos]
        self.requested_xnos.append(requested)
        return {xno: self.payload_by_xno[xno] for xno in requested if xno in self.payload_by_xno}


class _FakeEtaCollector:
    def __init__(self) -> None:
        self.submitted: list[tuple[str, list[dict]]] = []

    def wants(self, city: str) -> bool:
        return True

    def submit(self, city: str, routeid: str, items: list[dict], *, truncated: bool = False) -> None:
        self.submitted.append((routeid, list(items)))


class RealtimeBackfillTests(unittest.TestCase):
    def _gps_time(self, epoch_seconds: float) -> str:
        from datetime import datetime, timezone

        return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).isoformat()

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "bus.db"
        self.download_db_path = Path(self.temp_dir.name) / "downloads" / "bus.db"
        self.download_db_path.parent.mkdir(parents=True, exist_ok=True)
        self.app_db_path = Path(self.temp_dir.name) / "app.db"
        init_db(self.db_path)
        self.settings = Settings(
            project_dir=Path(self.temp_dir.name),
            db_path=self.db_path,
            download_db_path=self.download_db_path,
            tdx_client_id="test",
            tdx_client_secret="test",
            tdx_base_url="https://example.invalid",
            tdx_token_url="https://example.invalid/token",
            tdx_cities=("Taichung", "NewTaipei"),
            tdx_request_timeout=30,
            tdx_token_refresh_skew=300,
            tdx_retry_attempts=1,
            tdx_retry_backoff=1.0,
            tdx_min_request_interval=0.0,
            realtime_cache_ttl=5,
            realtime_track_ttl=30,
            cors_origins=(),
            auth_public_base_url="https://bus.example.invalid",
            auth_state_ttl_seconds=600,
            auth_snowflake_node_id=0,
            discord_oauth_client_id=None,
            discord_oauth_client_secret=None,
            google_oauth_client_id=None,
            google_oauth_client_secret=None,
            google_native_oauth_client_ids=(),
            app_db_path=self.app_db_path,
        )
        self.client = _FakeTDXClient()
        self.ntpc_client = _FakeNtpcOpenDataClient()
        self._seed_route("TXG307")

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _seed_route(self, routeid: str) -> None:
        with get_connection(self.db_path) as connection:
            with connection:
                connection.execute(
                    "INSERT INTO routes (routeid, name, name_en) VALUES (?, ?, ?)",
                    (routeid, "307", "307"),
                )
                connection.execute(
                    "INSERT INTO paths (routeid, pathid, name, name_en) VALUES (?, ?, ?, ?)",
                    (routeid, 0, "Outbound", "Outbound"),
                )
                stops = [
                    (routeid, 0, 1, "STOP1", "Stop 1", "Stop 1", 24.1000, 120.6500),
                    (routeid, 0, 2, "STOP2", "Stop 2", "Stop 2", 24.1006, 120.6500),
                    (routeid, 0, 3, "STOP3", "Stop 3", "Stop 3", 24.1012, 120.6500),
                ]
                connection.executemany(
                    """
                    INSERT INTO stops (routeid, pathid, seq, stopid, name, name_en, lat, lon)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    stops,
                )
                path_points = [
                    (routeid, 0, 1, 24.1000, 120.6500),
                    (routeid, 0, 2, 24.1006, 120.6500),
                    (routeid, 0, 3, 24.1012, 120.6500),
                ]
                connection.executemany(
                    "INSERT INTO path_points (routeid, pathid, seq, lat, lon) VALUES (?, ?, ?, ?, ?)",
                    path_points,
                )
                travel_times = [
                    (routeid, 0, 1, 2, 60.0, 4, "eta"),
                    (routeid, 0, 2, 3, 90.0, 4, "eta"),
                ]
                connection.executemany(
                    """
                    INSERT INTO stop_travel_times
                        (routeid, direction, from_seq, to_seq, avg_seconds, sample_count, source)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    travel_times,
                )

    def _build_services(
        self,
        *,
        taichung_client=None,
        eta_observations=None,
    ) -> tuple[RealtimeService, RouteBusesService]:
        route_buses_service = RouteBusesService(self.settings, self.client)
        realtime_service = RealtimeService(
            self.settings,
            self.client,
            route_buses_service=route_buses_service,
            ntpc_opendata_client=self.ntpc_client,
            taichung_ebus_client=taichung_client,
            eta_observations=eta_observations,
        )
        return realtime_service, route_buses_service

    def test_waiting_batch_requests_recheck_the_city_cache(self) -> None:
        service, _ = self._build_services()
        city_lock = threading.Lock()
        ready = threading.Barrier(3)

        def wait_for_both_callers(city):
            ready.wait(timeout=5)
            return city_lock

        with patch.object(service, "_get_city_refresh_lock", side_effect=wait_for_both_callers), \
             patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          wraps=self.client.fetch_estimated_time_of_arrival_batch) as fetch, \
             ThreadPoolExecutor(max_workers=2) as executor:
            with city_lock:
                first = executor.submit(service.get_batch_snapshots, ["TXG307"])
                second = executor.submit(service.get_batch_snapshots, ["TXG307"])
                ready.wait(timeout=5)
            self.assertIn("TXG307", first.result(timeout=5))
            self.assertIn("TXG307", second.result(timeout=5))
        self.assertEqual(fetch.call_count, 1)

    def test_eta_reference_and_source_time_survive_cache_and_304(self) -> None:
        source_time = datetime.fromisoformat("2026-10-10T08:00:00+08:00").timestamp()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": "2026-10-10T08:00:00+08:00",
        }]
        service, _ = self._build_services()
        with patch("app.sync_realtime.time.time", return_value=source_time + 35):
            first = service.get_snapshot("TXG307")
        stop = first["paths"][0]["stops"][0]
        self.assertEqual(stop["eta"], 85)
        self.assertEqual(stop["updated_at"], source_time)
        self.assertEqual(stop["eta_reference_at"], source_time + 35)
        with patch("app.sync_realtime.time.time", return_value=source_time + 50), \
             patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          return_value=TDXJSONResponse(None, 304, None)):
            second = service.get_snapshot("TXG307")
        self.assertEqual(second["paths"], first["paths"])
        self.assertEqual(service._cache["TXG307"].fetched_at, source_time + 35)

    def test_eta_refreshes_report_item_counts_to_the_empty_feed_monitor(self) -> None:
        monitor = Mock()
        service = RealtimeService(self.settings, self.client, empty_feed_monitor=monitor)

        service.get_snapshot("TXG307")
        monitor.record.assert_called_once_with("Taichung", ["TXG307"], 0, fallback_covered_routeids=set())

        # Rows that no longer map onto the route leave users just as blank.
        monitor.reset_mock()
        service._cache.clear()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG999", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": datetime.now().astimezone().isoformat(),
        }]
        service.get_snapshot("TXG307")
        monitor.record.assert_called_once_with("Taichung", ["TXG307"], 0, fallback_covered_routeids=set())

        monitor.reset_mock()
        service._cache.clear()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": datetime.now().astimezone().isoformat(),
        }]
        service.get_batch_snapshots(["TXG307"])
        monitor.record.assert_called_once_with("Taichung", ["TXG307"], 1, fallback_covered_routeids=set())

        monitor.reset_mock()
        service._cache["TXG307"].expires_at = 0
        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          return_value=TDXJSONResponse(None, 304, None)):
            service.get_snapshot("TXG307")
        monitor.record.assert_not_called()

    def test_repeated_failures_cannot_extend_stale_snapshot_lifetime(self) -> None:
        service, _ = self._build_services()
        with patch("app.sync_realtime.time.time", return_value=1000):
            service.get_snapshot("TXG307")
        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          side_effect=RuntimeError("offline")):
            for now in (1010, 1040, 1089):
                with patch("app.sync_realtime.time.time", return_value=now):
                    self.assertTrue(service.get_snapshot("TXG307")["stale"])
                    self.assertIn("TXG307", service.get_batch_snapshots(["TXG307"]))
            with patch("app.sync_realtime.time.time", return_value=1091):
                with self.assertRaises(RuntimeError):
                    service.get_snapshot("TXG307")
                self.assertEqual(service.get_batch_snapshots(["TXG307"]), {})

    def test_prefer_cached_returns_before_slow_refresh_and_coalesces_it(self) -> None:
        now = datetime.now().astimezone().isoformat()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": now,
        }]
        service, _ = self._build_services()
        service.get_snapshot("TXG307")
        service._cache["TXG307"].expires_at = 0
        self.client.eta_payload_by_route["TXG307"][0]["EstimateTime"] = 240

        started = threading.Event()
        release = threading.Event()
        original = self.client.fetch_estimated_time_of_arrival_batch

        def blocked_eta(*args, **kwargs):
            started.set()
            if not release.wait(3):
                raise TimeoutError("test refresh was not released")
            return original(*args, **kwargs)

        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch", side_effect=blocked_eta) as fetch, \
             ThreadPoolExecutor(max_workers=1) as executor:
            try:
                preview = executor.submit(service.get_snapshot, "TXG307", prefer_cached=True)
                self.assertTrue(preview.result(timeout=1)["stale"])
                self.assertTrue(started.wait(1))
                self.assertTrue(service.get_snapshot("TXG307", prefer_cached=True)["stale"])
                self.assertEqual(fetch.call_count, 1)
            finally:
                release.set()

            deadline = time.monotonic() + 3
            while service._background_refreshing_cities and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertFalse(service._background_refreshing_cities)
        self.assertGreater(service.get_snapshot("TXG307")["paths"][0]["stops"][0]["eta"], 220)

    def test_prefer_cached_does_not_reuse_old_eta_source(self) -> None:
        old_time = datetime.fromtimestamp(time.time() - 95).astimezone().isoformat()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": old_time,
        }]
        service, _ = self._build_services()
        service.get_snapshot("TXG307")
        service._cache["TXG307"].expires_at = 0
        self.client.eta_payload_by_route["TXG307"][0].update({
            "EstimateTime": 240, "UpdateTime": datetime.now().astimezone().isoformat(),
        })

        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          wraps=self.client.fetch_estimated_time_of_arrival_batch) as fetch:
            refreshed = service.get_snapshot("TXG307", prefer_cached=True)
            try:
                fetch.assert_called_once()
                self.assertFalse(refreshed.get("stale", False))
                self.assertGreater(refreshed["paths"][0]["stops"][0]["eta"], 220)
            finally:
                deadline = time.monotonic() + 3
                while service._eta_first_loads and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertFalse(service._eta_first_loads)

    def test_prefer_cached_does_not_extend_snapshot_lifetime(self) -> None:
        now = datetime.now().astimezone().isoformat()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": now,
        }]
        service, _ = self._build_services()
        service.get_snapshot("TXG307")
        service._cache["TXG307"].expires_at = 0
        service._cache["TXG307"].fetched_at -= 91
        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          wraps=self.client.fetch_estimated_time_of_arrival_batch) as fetch:
            refreshed = service.get_snapshot("TXG307", prefer_cached=True)
            try:
                fetch.assert_called_once()
                self.assertFalse(refreshed.get("stale", False))
            finally:
                deadline = time.monotonic() + 3
                while service._eta_first_loads and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertFalse(service._eta_first_loads)

    @patch("app.sync_realtime.time.time", return_value=1_800_000_000)
    def test_cold_route_returns_eta_before_deferred_travel_time_write(self, clock) -> None:
        now = self._gps_time(clock.return_value)
        self.client.eta_payload_by_route["TXG307"] = [
            {
                "SubRouteUID": "TXG307", "Direction": 0, "StopID": stopid,
                "EstimateTime": eta, "UpdateTime": now, "PlateNumb": "ABC-1234",
            }
            for stopid, eta in (("STOP1", 120), ("STOP2", 180))
        ]
        service, _ = self._build_services()
        scheduled: list = []

        snapshot = service.get_snapshot(
            "TXG307",
            schedule_travel_time_update=scheduled.append,
        )
        self.assertEqual(snapshot["paths"][0]["stops"][0]["eta"], 120)
        self.assertEqual(len(scheduled), 1)
        with get_connection(self.db_path) as connection:
            before = connection.execute(
                "SELECT sample_count FROM stop_travel_times WHERE routeid = ? "
                "AND from_seq = 1 AND to_seq = 2 AND source = 'eta'",
                ("TXG307",),
            ).fetchone()["sample_count"]
        self.assertEqual(before, 4)

        scheduled[0]()
        with get_connection(self.db_path) as connection:
            after = connection.execute(
                "SELECT sample_count FROM stop_travel_times WHERE routeid = ? "
                "AND from_seq = 1 AND to_seq = 2 AND source = 'eta'",
                ("TXG307",),
            ).fetchone()["sample_count"]
        self.assertEqual(after, 5)

    def test_cold_native_eta_precedes_slow_vehicle_fetch_without_duplicate_eta_calls(self) -> None:
        now = datetime.now().astimezone().isoformat()
        self.client.eta_payload_by_route["TXG307"] = [
            {
                "SubRouteUID": "TXG307", "Direction": 0, "StopID": stopid,
                "EstimateTime": eta, "UpdateTime": now, "PlateNumb": "ABC-1234",
            }
            for stopid, eta in (("STOP1", 120), ("STOP2", 180))
        ]
        self.client.buses_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "PlateNumb": "ABC-1234", "Direction": 0,
            "BusPosition": {"PositionLat": 24.1, "PositionLon": 120.65},
        }]
        service, buses_service = self._build_services()
        started = threading.Event()
        release = threading.Event()
        original = self.client.fetch_realtime_by_frequency_batch

        def blocked_buses(*args, **kwargs):
            started.set()
            if not release.wait(3):
                raise TimeoutError("test bus source was not released")
            return original(*args, **kwargs)

        with patch.object(self.client, "fetch_realtime_by_frequency_batch", side_effect=blocked_buses), \
             patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          wraps=self.client.fetch_estimated_time_of_arrival_batch) as fetch_eta, \
             ThreadPoolExecutor(max_workers=2) as executor:
            try:
                early = executor.submit(service.get_snapshot, "TXG307", prefer_cached=True)
                preview = early.result(timeout=1)
                self.assertTrue(preview["partial"])
                # UpdateTime is real "now", so the adjusted ETA may lose a
                # second of processing drift under load; the point is that the
                # cold native ETA is already there before buses complete.
                self.assertIn(preview["paths"][0]["stops"][0]["eta"], (119, 120))
                self.assertTrue(started.wait(1))
                self.assertEqual(service.get_snapshot("TXG307", prefer_cached=True), preview)
                self.assertEqual(fetch_eta.call_count, 1)
                self.assertNotIn("TXG307", buses_service._cache)
                self.assertNotIn("TXG307", service._last_native_plate_states)
                with get_connection(self.db_path) as connection:
                    count = connection.execute(
                        "SELECT sample_count FROM stop_travel_times WHERE routeid = ? "
                        "AND from_seq = 1 AND to_seq = 2 AND source = 'eta'",
                        ("TXG307",),
                    ).fetchone()["sample_count"]
                self.assertEqual(count, 4)
            finally:
                release.set()

            deadline = time.monotonic() + 3
            while service._eta_first_loads and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertFalse(service._eta_first_loads)

        final = service.get_snapshot("TXG307")
        self.assertNotIn("partial", final)
        self.assertIn("TXG307", buses_service._cache)
        self.assertIn("TXG307", service._last_native_plate_states)
        with get_connection(self.db_path) as connection:
            count = connection.execute(
                "SELECT sample_count FROM stop_travel_times WHERE routeid = ? "
                "AND from_seq = 1 AND to_seq = 2 AND source = 'eta'",
                ("TXG307",),
            ).fetchone()["sample_count"]
        self.assertEqual(count, 5)

    @patch("app.sync_realtime.time.time", return_value=1_800_000_000)
    def test_eta_first_failure_before_eta_is_retryable(self, clock) -> None:
        service, _ = self._build_services()
        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          side_effect=RuntimeError("upstream offline")):
            with self.assertRaisesRegex(RuntimeError, "upstream offline"):
                service.get_snapshot("TXG307", prefer_cached=True)

        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": self._gps_time(clock.return_value),
        }]
        retried = service.get_snapshot("TXG307", prefer_cached=True)
        self.assertEqual(retried["paths"][0]["stops"][0]["eta"], 120)
        deadline = time.monotonic() + 3
        while service._eta_first_loads and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertFalse(service._eta_first_loads)

    def test_eta_first_waits_when_source_timestamp_is_missing(self) -> None:
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120,
        }]
        service, _ = self._build_services()
        result = service.get_snapshot("TXG307", prefer_cached=True)
        self.assertNotIn("partial", result)
        self.assertEqual(result["paths"][0]["stops"][0]["eta"], 120)

    def test_failed_background_refresh_keeps_original_source_lifetime(self) -> None:
        now = datetime.now().astimezone().isoformat()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": now,
        }]
        service, _ = self._build_services()
        service.get_snapshot("TXG307")
        original_fetched_at = service._cache["TXG307"].fetched_at
        service._cache["TXG307"].expires_at = 0

        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          side_effect=RuntimeError("offline")) as fetch:
            self.assertTrue(service.get_snapshot("TXG307", prefer_cached=True)["stale"])
            deadline = time.monotonic() + 3
            while service._background_refreshing_cities and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertFalse(service._background_refreshing_cities)
            fetch.assert_called_once()
            self.assertEqual(service._cache["TXG307"].fetched_at, original_fetched_at)
            service._cache["TXG307"].fetched_at -= 91
            with self.assertRaises(RuntimeError):
                service.get_snapshot("TXG307", prefer_cached=True)

    def test_only_opted_in_route_realtime_requests_prefer_cached_data(self) -> None:
        app = FastAPI()
        service = Mock()
        service.get_snapshot.return_value = {"paths": []}
        app.state.realtime_service = service
        app.include_router(routes.router)
        with TestClient(app) as client:
            self.assertEqual(client.get("/api/v1/routes/TXG307/realtime").status_code, 200)
            service.get_snapshot.assert_called_with("TXG307")
            self.assertEqual(client.get("/api/v1/routes/TXG307/realtime?prefer_cached=true").status_code, 200)
            service.get_snapshot.assert_called_with(
                "TXG307", prefer_cached=True, schedule_travel_time_update=ANY,
            )

    def test_old_source_data_is_retained_and_flagged_stale(self) -> None:
        source_time = datetime.fromisoformat("2026-10-10T08:00:00+08:00").timestamp()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 0, "UpdateTime": "2026-10-10T08:00:00+08:00",
        }]
        service, _ = self._build_services()
        with patch("app.sync_realtime.time.time", return_value=source_time + 91):
            snapshot = service.get_snapshot("TXG307")
        self.assertTrue(snapshot["stale"])
        self.assertEqual(snapshot["paths"][0]["stops"][0]["eta"], -1)


    def test_vehicle_failure_preserves_successful_eta_without_seeding_map_cache(self) -> None:
        source_time = datetime.fromisoformat("2026-10-10T08:00:00+08:00").timestamp()
        self.client.eta_payload_by_route["TXG307"] = [{
            "SubRouteUID": "TXG307", "Direction": 0, "StopID": "STOP1",
            "EstimateTime": 120, "UpdateTime": "2026-10-10T08:00:00+08:00",
        }]
        for mode in ("single", "batch"):
            with self.subTest(mode=mode):
                service, buses = self._build_services()
                with patch("app.sync_realtime.time.time", return_value=source_time + 10), \
                     patch.object(self.client, "fetch_realtime_by_frequency_batch",
                                  side_effect=TimeoutError("GPS feed unavailable")):
                    snapshot = (service.get_snapshot("TXG307") if mode == "single"
                                else service.get_batch_snapshots(["TXG307"])["TXG307"])
                self.assertEqual(snapshot["paths"][0]["stops"][0]["eta"], 110)
                self.assertNotIn("TXG307", buses._cache)

    def test_batch_only_refreshes_routes_still_missing_after_lock(self) -> None:
        self._seed_route("TXG308")
        service, _ = self._build_services()
        snapshot = service.get_snapshot("TXG307")
        service._cache.clear()

        def concurrent_refresh(city):
            service._set_cached("TXG307", snapshot)
            return threading.Lock()

        with patch.object(service, "_get_city_refresh_lock", side_effect=concurrent_refresh), \
             patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          wraps=self.client.fetch_estimated_time_of_arrival_batch) as fetch:
            result = service.get_batch_snapshots(["TXG307", "TXG308"])
        self.assertEqual(set(result), {"TXG307", "TXG308"})
        self.assertEqual(fetch.call_args.args[1], ["TXG308"])

    def test_realtime_supplies_map_cache_for_single_batch_and_fallback(self) -> None:
        for mode in ("single", "batch", "fallback"):
            for has_buses in (False, True):
                with self.subTest(mode=mode, has_buses=has_buses):
                    service, buses_service = self._build_services()
                    self.client.buses_payload_by_route["TXG307"] = [{
                        "SubRouteUID": "TXG307", "PlateNumb": "AAA-1234",
                        "Direction": 0, "BusPosition": {"PositionLat": 24.1, "PositionLon": 120.65},
                    }] if has_buses else []
                    if mode == "single":
                        service.get_snapshot("TXG307")
                    elif mode == "batch":
                        service.get_batch_snapshots(["TXG307"])
                    else:
                        service._get_single_route_snapshot(
                            "TXG307", service._load_static_route("TXG307"), force_refresh=False,
                        )
                    with patch.object(self.client, "fetch_realtime_by_frequency_batch") as fetch:
                        buses = buses_service.get_buses("TXG307")
                    fetch.assert_not_called()
                    self.assertEqual(len(buses), int(has_buses))

    def test_eta_304_and_failure_do_not_extend_vehicle_cache(self) -> None:
        service, buses_service = self._build_services()
        service.get_snapshot("TXG307")
        original_expiry = buses_service._cache["TXG307"].expires_at
        for response in (TDXJSONResponse([], 304, None), RuntimeError("offline")):
            with self.subTest(response=type(response).__name__):
                service._cache["TXG307"].expires_at = 0
                kwargs = {"side_effect": response} if isinstance(response, Exception) else {"return_value": response}
                with patch.object(self.client, "fetch_estimated_time_of_arrival_batch", **kwargs), \
                     patch.object(self.client, "fetch_realtime_by_frequency_batch") as fetch:
                    service.get_snapshot("TXG307")
                fetch.assert_not_called()
                self.assertEqual(buses_service._cache["TXG307"].expires_at, original_expiry)

    def test_uses_ntpc_eta_fallback_when_new_taipei_tdx_eta_is_empty(self) -> None:
        routeid = "NWT157491"
        self._seed_route(routeid)
        self.client.eta_payload_by_route[routeid] = []
        self.client.buses_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "NTPC-ETA",
                "BusPosition": {"PositionLat": 25.0, "PositionLon": 121.0},
                "GPSTime": "2026-06-22T10:00:05+08:00",
            },
        ]
        self.ntpc_client.eta_payload_by_route[routeid] = [
            {
                "routeid": "16468",
                "stopid": "STOP2",
                "estimatetime": "45",
                "goback": "0",
            },
            {
                "routeid": "16468",
                "stopid": "STOP3",
                "estimatetime": "-1",
                "goback": "0",
            },
        ]

        realtime_service, _ = self._build_services()
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = next(path for path in snapshot["paths"] if path["pathid"] == 0)
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertEqual(stops["STOP2"]["eta"], 45)
        self.assertEqual(
            stops["STOP2"]["etas"],
            [
                {
                    "plate": None,
                    "eta": 45,
                    "is_arriving": False,
                    "source": "ntpc_opendata",
                    "estimated": False,
                }
            ],
        )
        self.assertNotIn("STOP3", stops)

    def test_eta_first_waits_for_vehicle_dependent_ntpc_fallback(self) -> None:
        routeid = "NWT157491"
        self._seed_route(routeid)
        self.client.buses_payload_by_route[routeid] = [{
            "RouteUID": routeid,
            "SubRouteUID": routeid,
            "Direction": 0,
            "PlateNumb": "NTPC-ETA",
            "BusPosition": {"PositionLat": 25.0, "PositionLon": 121.0},
        }]
        self.ntpc_client.eta_payload_by_route[routeid] = [{
            "routeid": "16468", "stopid": "STOP2", "estimatetime": "45", "goback": "0",
        }]
        service, _ = self._build_services()

        result = service.get_snapshot(routeid, prefer_cached=True)

        self.assertNotIn("partial", result)
        self.assertEqual(result["paths"][0]["stops"][0]["eta"], 45)

    def test_skips_ntpc_eta_fallback_when_tdx_has_no_realtime_buses(self) -> None:
        routeid = "NWT157491"
        self._seed_route(routeid)
        self.client.eta_payload_by_route[routeid] = []
        self.client.buses_payload_by_route[routeid] = []
        self.ntpc_client.eta_payload_by_route[routeid] = [
            {
                "routeid": "16468",
                "stopid": "STOP2",
                "estimatetime": "0",
                "goback": "0",
            },
        ]

        realtime_service, _ = self._build_services()
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = next(path for path in snapshot["paths"] if path["pathid"] == 0)
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertNotIn("STOP2", stops)
        self.assertEqual(self.ntpc_client.requested_routeids, [])

    def test_ntpc_eta_fallback_does_not_override_native_tdx_eta(self) -> None:
        routeid = "NWT157491"
        self._seed_route(routeid)
        self.client.eta_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "StopID": "STOP1",
                "EstimateTime": 120,
                "UpdateTime": "2026-06-22T10:00:00+08:00",
            }
        ]
        self.ntpc_client.eta_payload_by_route[routeid] = [
            {
                "routeid": "16468",
                "stopid": "STOP2",
                "estimatetime": "45",
                "goback": "0",
            },
        ]

        realtime_service, _ = self._build_services()
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = next(path for path in snapshot["paths"] if path["pathid"] == 0)
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertIn("STOP1", stops)
        self.assertNotIn("STOP2", stops)
        self.assertEqual(self.ntpc_client.requested_routeids, [])

    def _taichung_payload(self) -> dict:
        def station(sid: str, node_id: str) -> dict:
            return {"sid": sid, "goBack": 1, "node": {"id": node_id, "name": sid}}

        def estimate(node_id: str, order: int, countdown: int, bus: str) -> dict:
            return {"node": {
                "id": node_id, "goBack": 1, "orderNo": order, "isSuspended": False,
                "etas": [{"countdownTime": countdown, "busId": bus}],
            }}

        return {
            "stations": {"edges": [
                station("STOP1", "n1"), station("STOP2", "n2"), station("STOP3", "n3"),
            ]},
            "estimateTimes": {"edges": [
                estimate("n1", 1, 45, "TB-0001"),
                estimate("n2", 2, 120, "TB-0001"),
            ]},
            "buses": {"edges": []},
        }

    def _taichung_client(self) -> _FakeTaichungEbusClient:
        client = _FakeTaichungEbusClient()
        client.name_to_xno = {"307": 307}
        client.payload_by_xno = {307: self._taichung_payload()}
        return client

    def test_uses_taichung_ebus_fallback_when_tdx_eta_empty(self) -> None:
        routeid = "TXG307"
        self.client.eta_payload_by_route[routeid] = []
        taichung = self._taichung_client()

        realtime_service, _ = self._build_services(taichung_client=taichung)
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = next(path for path in snapshot["paths"] if path["pathid"] == 0)
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertEqual(stops["STOP1"]["eta"], 45)
        self.assertEqual(stops["STOP2"]["eta"], 120)
        self.assertEqual(stops["STOP1"]["etas"][0]["source"], "taichung_ebus")
        self.assertEqual(taichung.requested_xnos, [[307]])

    def test_taichung_ebus_fallback_does_not_override_native_tdx_eta(self) -> None:
        routeid = "TXG307"
        self.client.eta_payload_by_route[routeid] = [{
            "RouteUID": routeid,
            "SubRouteUID": routeid,
            "Direction": 0,
            "StopID": "STOP1",
            "EstimateTime": 120,
            "UpdateTime": "2026-06-22T10:00:00+08:00",
        }]
        taichung = self._taichung_client()

        realtime_service, _ = self._build_services(taichung_client=taichung)
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = next(path for path in snapshot["paths"] if path["pathid"] == 0)
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertIn("STOP1", stops)
        self.assertEqual(stops["STOP1"]["etas"][0]["source"], "tdx")
        self.assertEqual(taichung.requested_xnos, [])

    def test_taichung_ebus_fallback_skips_when_disabled(self) -> None:
        routeid = "TXG307"
        object.__setattr__(self.settings, "taichung_fallback_enabled", False)
        self.client.eta_payload_by_route[routeid] = []
        taichung = self._taichung_client()

        realtime_service, _ = self._build_services(taichung_client=taichung)
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = next(path for path in snapshot["paths"] if path["pathid"] == 0)
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertNotIn("STOP1", stops)
        self.assertEqual(taichung.requested_xnos, [])

    def test_taichung_fallback_does_not_feed_eta_observations(self) -> None:
        routeid = "TXG307"
        self.client.eta_payload_by_route[routeid] = []
        taichung = self._taichung_client()
        collector = _FakeEtaCollector()

        realtime_service, _ = self._build_services(
            taichung_client=taichung, eta_observations=collector,
        )
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        # The fallback did run (snapshot has eBus rows)...
        path = next(path for path in snapshot["paths"] if path["pathid"] == 0)
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertEqual(stops["STOP1"]["eta"], 45)
        # ...but none of its synthetic rows reached the observation store.
        for _routeid, items in collector.submitted:
            for item in items:
                self.assertNotEqual(item.get("_source"), "taichung_ebus")

    def _taichung_payload_with_countdown(self, countdown: int) -> dict:
        return {
            "stations": {"edges": [
                {"sid": "STOP1", "goBack": 1, "node": {"id": "n1", "name": "STOP1"}},
                {"sid": "STOP2", "goBack": 1, "node": {"id": "n2", "name": "STOP2"}},
            ]},
            "estimateTimes": {"edges": [
                {"node": {"id": "n1", "goBack": 1, "orderNo": 1, "isSuspended": False,
                          "etas": [{"countdownTime": countdown, "busId": "TB-0001"}]}},
            ]},
            "buses": {"edges": []},
        }

    def test_tdx_304_still_refreshes_taichung_fallback(self) -> None:
        routeid = "TXG307"
        self.client.eta_payload_by_route[routeid] = []
        taichung = self._taichung_client()
        realtime_service, _ = self._build_services(taichung_client=taichung)

        first = realtime_service.get_snapshot(routeid, force_refresh=True)
        first_stop = next(
            s for p in first["paths"] if p["pathid"] == 0 for s in p["stops"] if s["stopid"] == "STOP1"
        )
        self.assertEqual(first_stop["eta"], 45)

        # eBus now reports 6s; TDX answers "not modified" (304).
        taichung.payload_by_xno[307] = self._taichung_payload_with_countdown(6)
        realtime_service._cache[routeid].expires_at = 0
        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          return_value=TDXJSONResponse(None, 304, None)):
            second = realtime_service.get_snapshot(routeid)
        second_stop = next(
            s for p in second["paths"] if p["pathid"] == 0 for s in p["stops"] if s["stopid"] == "STOP1"
        )
        self.assertEqual(second_stop["eta"], 6)

    def test_http_returns_requested_ebus_eta_before_other_route_times_out(self) -> None:
        self._seed_named_taichung_route(308)
        taichung = self._taichung_client()
        taichung.name_to_xno["308"] = 308
        taichung.payload_by_xno[307]["_fetched_at"] = 1_800_000_000
        object.__setattr__(self.settings, "realtime_request_budget_seconds", 1.5)
        service, _ = self._build_services(taichung_client=taichung)
        service._track_route("Taichung", "TXG308")
        other_started = threading.Event()
        other_timed_out = threading.Event()
        fetch = taichung.fetch_route_payloads

        def fetch_with_slow_route(xnos):
            if 308 not in xnos:
                return fetch(xnos)
            other_started.set()
            threading.Event().wait(remaining_seconds())
            other_timed_out.set()
            raise Timeout("slow route exhausted the shared budget")

        app = FastAPI()
        app.state.realtime_service = service
        app.include_router(routes.router)
        with patch.object(taichung, "fetch_route_payloads", side_effect=fetch_with_slow_route), \
             patch("app.sync_realtime.time.time", return_value=1_800_000_000), TestClient(app) as client:
            try:
                response = client.get("/api/v1/routes/TXG307/realtime?prefer_cached=true")
                self.assertEqual(response.status_code, 200)
                self.assertTrue(response.json()["partial"])
                self.assertEqual(response.json()["paths"][0]["stops"][0]["eta"], 45)
                self.assertTrue(other_started.wait(1))
                self.assertFalse(other_timed_out.is_set())
            finally:
                # Let the detached refresh finish before closing the test DB.
                with service._get_city_refresh_lock("Taichung"):
                    pass
            self.assertTrue(other_timed_out.is_set())
            final = service.get_snapshot("TXG307")
            self.assertNotIn("partial", final)
            self.assertEqual(final["paths"][0]["stops"][0]["eta"], 45)

    def test_304_leaves_newer_vehicle_cache_untouched(self) -> None:
        taichung = self._taichung_client()
        service, buses_service = self._build_services(taichung_client=taichung)
        now = 1_800_000_000
        fleet = [{"id": plate, "direction": 0, "lat": 24.1, "lon": 120.65, "time": now}
                 for plate in ("TDX-A", "TDX-B")]
        with patch("app.sync_realtime.time.time", return_value=now):
            service.get_snapshot("TXG307")
            buses_service.seed_cache("TXG307", fleet)
            seeded = buses_service._cache["TXG307"]
            service._cache["TXG307"].expires_at = 0
            taichung.payload_by_xno[307]["buses"]["edges"] = [{
                "goBack": 1, "node": {"id": "EBUS-C", "lat": 24.1, "lon": 120.65, "dataTime": now - 60},
            }]
            with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                              return_value=TDXJSONResponse(None, 304, None)):
                service.get_snapshot("TXG307")
            self.assertEqual(buses_service.get_buses("TXG307"), fleet)
            self.assertIs(buses_service._cache["TXG307"], seeded)

    def test_304_marks_failed_fallback_stale_but_clears_suspended_eta(self) -> None:
        taichung = self._taichung_client()
        service, _ = self._build_services(taichung_client=taichung)
        first = service.get_snapshot("TXG307")
        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          return_value=TDXJSONResponse(None, 304, None)):
            service._cache["TXG307"].expires_at = 0
            before = service._cache["TXG307"].fetched_at
            with patch.object(taichung, "fetch_route_payloads", side_effect=Timeout("offline")):
                failed = service.get_snapshot("TXG307")
            self.assertTrue(failed["stale"])
            self.assertEqual(failed["paths"], first["paths"])
            self.assertEqual(service._cache["TXG307"].fetched_at, before)

            for edge in taichung.payload_by_xno[307]["estimateTimes"]["edges"]:
                edge["node"]["isSuspended"] = True
            service._cache["TXG307"].expires_at = 0
            suspended = service.get_batch_snapshots(["TXG307"])["TXG307"]
            self.assertFalse(suspended["stale"])
            self.assertEqual(suspended["paths"][0]["stops"], [])

    def _seed_named_taichung_route(self, xno: int) -> None:
        routeid = f"TXG{xno}"
        self._seed_route(routeid)
        with get_connection(self.db_path) as connection, connection:
            connection.execute("UPDATE routes SET name = ? WHERE routeid = ?", (str(xno), routeid))

    def test_confirmed_suspension_clears_gps_backfill_history(self) -> None:
        routeid = "TXG307"
        now = 1_800_000_000
        for mode in ("city", "batch", "single"):
            with self.subTest(mode=mode), patch("app.sync_realtime.time.time", return_value=now):
                ebus = self._taichung_client()
                service, fleet = self._build_services(taichung_client=ebus)
                self.client.buses_payload_by_route[routeid] = [{
                    "SubRouteUID": routeid, "Direction": 0, "PlateNumb": "TB-0001",
                    "BusPosition": {"PositionLat": 24.1, "PositionLon": 120.65},
                    "GPSTime": self._gps_time(now),
                }]

                def refresh():
                    if mode == "batch":
                        return service.get_batch_snapshots([routeid])[routeid]
                    if mode == "single":
                        with patch("app.sync_realtime.guess_city_from_routeid", return_value=None):
                            return service.get_snapshot(routeid, force_refresh=True)
                    return service.get_snapshot(routeid, force_refresh=True)

                self.assertEqual(refresh()["paths"][0]["stops"][0]["eta"], 45)
                for edge in ebus.payload_by_xno[307]["estimateTimes"]["edges"]:
                    edge["node"]["isSuspended"] = True
                service._cache[routeid].expires_at = 0
                self.assertEqual(refresh()["paths"][0]["stops"], [])
                self.assertEqual([bus["id"] for bus in fleet.get_buses(routeid)], ["TB-0001"])
                # A subsequent fallback outage must not resurrect this trip.
                ebus.payload_by_xno.clear()
                service._cache[routeid].expires_at = 0
                self.assertEqual(refresh()["paths"][0]["stops"], [])

    def test_partial_suspension_clears_only_affected_direction_anchors(self) -> None:
        routeid = "TXG307"
        service, _ = self._build_services(taichung_client=self._taichung_client())
        static_route = {"paths": {
            0: {"stop_index": {"A": {"stopid": "A", "seq": 1}, "B": {"stopid": "B", "seq": 2}}},
            1: {"stop_index": {"B": {"stopid": "B", "seq": 1}, "A": {"stopid": "A", "seq": 2}}},
        }}
        payload = {
            "stations": {"edges": [
                {"sid": sid, "goBack": gb, "node": {"id": node}}
                for sid, gb, node in [("A", 1, "a1"), ("B", 1, "b1"), ("B", 2, "b2"), ("A", 2, "a2")]
            ]},
            "estimateTimes": {"edges": [
                {"node": {"id": "a1", "goBack": 1, "orderNo": 1, "isSuspended": True}},
                {"node": {"id": "b1", "goBack": 1, "orderNo": 2, "isSuspended": True}},
                {"node": {"id": "b2", "goBack": 2, "orderNo": 1, "etas": [{"countdownTime": 30}]}},
                {"node": {"id": "a2", "goBack": 2, "orderNo": 2, "etas": [{"countdownTime": 60}]}},
            ]},
        }
        now = int(time.time())
        service._last_native_plate_states[routeid] = {
            (0, "STOPPED"): LastNativePlateState("STOPPED", 0, "A", 1, now, False),
            (1, "ACTIVE"): LastNativePlateState("ACTIVE", 1, "A", 2, now, False),
        }
        items, suspended = service._adapt_taichung_eta(routeid, static_route, payload)
        self.assertFalse(suspended)
        self.assertEqual({item["Direction"] for item in items}, {1})
        self.assertEqual(set(service._last_native_plate_states[routeid]), {(1, "ACTIVE")})

    def test_confirmed_suspension_is_published_before_optional_gps(self) -> None:
        ebus = self._taichung_client()
        payload = ebus.payload_by_xno[307]
        payload["estimateTimes"]["edges"] = [
            {"node": {"id": edge["node"]["id"], "goBack": 1, "isSuspended": True}}
            for edge in payload["stations"]["edges"]
        ]
        service, _ = self._build_services(taichung_client=ebus)
        events = []
        fetch_gps = self.client.fetch_realtime_by_frequency_batch

        def gps(*args):
            events.append("gps")
            return fetch_gps(*args)

        def publish(snapshot):
            self.assertEqual(snapshot["paths"][0]["stops"], [])
            events.append("eta")

        with patch.object(self.client, "fetch_realtime_by_frequency_batch", side_effect=gps):
            service._refresh_city_cache(
                "Taichung", "TXG307", service._load_static_route("TXG307"),
                force_refresh=True, on_eta_ready=publish,
            )
        self.assertEqual(events, ["eta", "gps"])

    def test_fallback_serves_requested_route_before_cap(self) -> None:
        self._seed_named_taichung_route(308)
        object.__setattr__(self.settings, "taichung_ebus_max_routes_per_refresh", 1)
        taichung = self._taichung_client()
        taichung.name_to_xno["308"] = 308
        taichung.payload_by_xno[308] = self._taichung_payload()
        service, _ = self._build_services(taichung_client=taichung)

        service._track_route("Taichung", "TXG307")
        first = service.get_snapshot("TXG308")
        self.assertEqual(first["paths"][0]["stops"][0]["eta"], 45)
        taichung.payload_by_xno[308] = self._taichung_payload_with_countdown(6)
        service._cache["TXG308"].expires_at = 0
        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                          return_value=TDXJSONResponse(None, 304, None)):
            second = service.get_snapshot("TXG308")
        self.assertEqual(second["paths"][0]["stops"][0]["eta"], 6)
        self.assertEqual(taichung.requested_xnos, [[308], [308]])

    def test_repeated_304s_advance_the_known_empty_feed_alert(self) -> None:
        taichung = self._taichung_client()
        for xno in (308, 309):
            self._seed_named_taichung_route(xno)
            taichung.name_to_xno[str(xno)] = xno
            taichung.payload_by_xno[xno] = self._taichung_payload()
        object.__setattr__(self.settings, "realtime_empty_alert_after_seconds", 30)
        object.__setattr__(self.settings, "realtime_alert_discord_webhook_url", "https://example.invalid/alerts")
        events = []
        now = 1_800_000_000
        monitor = EmptyRealtimeMonitor(self.settings, notify=events.append, clock=lambda: now)
        service, _ = self._build_services(taichung_client=taichung)
        service.empty_feed_monitor = monitor
        routeids = ["TXG307", "TXG308", "TXG309"]
        with patch.object(self.client, "fetch_estimated_time_of_arrival_batch", side_effect=[
            TDXJSONResponse([], 200, "Tue, 15 Jan 2030 08:00:00 GMT"),
            *[TDXJSONResponse(None, 304, None)] * 5,
        ]) as fetch:
            for elapsed in range(0, 60, 10):
                now = 1_800_000_000 + elapsed
                with patch("app.sync_realtime.time.time", return_value=now):
                    service.get_batch_snapshots(routeids)
                self.assertEqual(len(events), int(elapsed >= 30))
        self.assertEqual(fetch.call_count, 6)
        self.assertIsNotNone(fetch.call_args.kwargs["if_modified_since"])
        self.assertTrue(events[0].served_by_fallback)
        self.assertEqual(events[0].fallback_route_count, 3)

    def test_cached_ebus_observation_teaches_travel_time_only_once(self) -> None:
        taichung = self._taichung_client()
        service, _ = self._build_services(taichung_client=taichung)
        now = 1_800_000_000
        payload = taichung.payload_by_xno[307]
        payload["_fetched_at"] = now
        for elapsed, status, expected in ((0, 200, 5), (16, 200, 5), (22, 304, 5), (30, 304, 6)):
            if elapsed == 30:
                payload["_fetched_at"] = now + elapsed
            with patch("app.sync_realtime.time.time", return_value=now + elapsed), \
                 patch.object(self.client, "fetch_estimated_time_of_arrival_batch",
                              return_value=TDXJSONResponse([] if status == 200 else None, status, None)):
                snapshot = service.get_batch_snapshots(["TXG307"])["TXG307"]
            self.assertEqual(snapshot["paths"][0]["stops"][0]["eta"], 45 - (elapsed if elapsed != 30 else 0))
            with get_connection(self.db_path) as connection:
                row = connection.execute(
                    "SELECT sample_count, avg_seconds FROM stop_travel_times WHERE routeid='TXG307' "
                    "AND direction=0 AND from_seq=1 AND to_seq=2 AND source='eta'",
                ).fetchone()
            self.assertEqual(row["sample_count"], expected)
            self.assertEqual(row["avg_seconds"], (60 * 4 + 75 * (expected - 4)) / expected)

    def test_missing_batch_state_is_taichung_only_bounded_and_expires(self) -> None:
        service, _ = self._build_services(taichung_client=self._taichung_client())
        taichung_routes = {"TXG307": {}}
        now = 1_800_000_000
        with patch("app.sync_realtime.time.time", return_value=now):
            service._remember_tdx_missing("NewTaipei", "nwt", {"NWT307": {}}, {})
            self.assertFalse(service._tdx_missing_routes)
            for index in range(TAICHUNG_MAX_CONDITIONAL_BATCHES + 1):
                service._remember_tdx_missing("Taichung", str(index), taichung_routes, {})
            self.assertEqual(len(service._tdx_missing_routes), TAICHUNG_MAX_CONDITIONAL_BATCHES)
            self.assertIsNone(service._known_tdx_missing("Taichung", "0"))
            self.assertEqual(service._known_tdx_missing("Taichung", "1"), {"TXG307"})
        with patch("app.sync_realtime.time.time", return_value=now + REALTIME_MAX_AGE_SECONDS):
            self.assertIsNone(service._known_tdx_missing("Taichung", "1"))
            self.assertFalse(service._tdx_missing_routes)

    def test_single_route_ebus_positions_seed_map_when_tdx_gps_fails(self) -> None:
        routeid = "TXG307"
        self.client.eta_payload_by_route[routeid] = []

        def gps_timeout(city, rid):
            raise RuntimeError("gps timeout")

        self.client.fetch_realtime_by_frequency = gps_timeout  # type: ignore[assignment]
        taichung = self._taichung_client()
        taichung.payload_by_xno[307] = {
            "stations": {"edges": [
                {"sid": "STOP1", "goBack": 1, "node": {"id": "n1", "name": "STOP1"}},
            ]},
            "estimateTimes": {"edges": [
                {"node": {"id": "n1", "goBack": 1, "orderNo": 1, "isSuspended": False,
                          "etas": [{"countdownTime": 30, "busId": "TB-0001"}]}},
            ]},
            "buses": {"edges": [
                {"goBack": 1, "node": {"id": "TB-0001", "lat": 24.1, "lon": 120.6,
                                       "dataTime": "1764550336", "status": 0}},
            ]},
        }
        service, buses_service = self._build_services(taichung_client=taichung)
        static_route = service._load_static_route(routeid)
        service._get_single_route_snapshot(routeid, static_route, force_refresh=True)

        cached = buses_service._get_cached(routeid)
        self.assertIsNotNone(cached)
        self.assertTrue(any(bus.get("id") == "TB-0001" for bus in cached))

    def test_estimated_rows_do_not_teach_segment_travel_times(self) -> None:
        service, _ = self._build_services()
        static_route = service._load_static_route("TXG307")
        snapshot = {
            "routeid": "TXG307", "updated_at": 0, "eta_reference_at": 0,
            "paths": [{"pathid": 0, "stops": [
                {"stopid": "STOP1", "etas": [
                    {"plate": "P1", "eta": 10, "is_arriving": False,
                     "source": "taichung_ebus", "estimated": True}]},
                {"stopid": "STOP2", "etas": [
                    {"plate": "P1", "eta": 610, "is_arriving": False,
                     "source": "taichung_ebus", "estimated": True}]},
            ]}],
        }
        _extract_and_store_eta_travel_times(snapshot, static_route, self.db_path)

        with get_connection(self.db_path) as connection:
            row = connection.execute(
                "SELECT avg_seconds, sample_count FROM stop_travel_times "
                "WHERE routeid=? AND direction=0 AND from_seq=1 AND to_seq=2 AND source='eta'",
                ("TXG307",),
            ).fetchone()
        # Seeded 60s / 4 samples must be untouched by the estimated (600s) pair.
        self.assertEqual(row["avg_seconds"], 60.0)
        self.assertEqual(row["sample_count"], 4)

    def test_does_not_backfill_on_first_seen_bus_only_snapshot(self) -> None:
        routeid = "TXG307"
        self.client.eta_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "StopID": "STOP1",
                "EstimateTime": 120,
                "UpdateTime": "2026-06-22T10:00:00+08:00",
                "PlateNumb": "AAA-0001",
                "VehicleStopStatus": 0,
            }
        ]
        self.client.buses_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "AAA-0001",
                "BusPosition": {"PositionLat": 24.1000, "PositionLon": 120.6500},
                "GPSTime": "2026-06-22T10:00:00+08:00",
            },
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "BBB-0002",
                "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                "GPSTime": "2026-06-22T10:00:05+08:00",
            },
        ]

        realtime_service, _ = self._build_services()
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertNotIn("STOP2", stops)
        self.assertNotIn("STOP3", stops)

    def test_backfills_missing_bus_into_buses_and_etas_after_eta_disappears(self) -> None:
        routeid = "TXG307"
        realtime_service, _ = self._build_services()
        base_time = 1_700_000_000.0
        with patch("app.sync_realtime.time.time", return_value=base_time):
            self.client.eta_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "StopID": "STOP2",
                    "EstimateTime": 30,
                    "UpdateTime": "2026-06-22T10:00:00+08:00",
                    "PlateNumb": "BBB-0002",
                    "VehicleStopStatus": 1,
                }
            ]
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "BBB-0002",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time - 5),
                },
            ]
            realtime_service.get_snapshot(routeid, force_refresh=True)

        with patch("app.sync_realtime.time.time", return_value=base_time + 10):
            self.client.eta_payload_by_route[routeid] = []
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "BBB-0002",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time + 5),
                },
            ]
            snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertIn("STOP2", stops)
        self.assertIn("STOP3", stops)
        anchor_stop = stops["STOP2"]
        downstream_stop = stops["STOP3"]

        self.assertEqual(
            anchor_stop["buses"],
            [{"id": "BBB-0002", "type": "normal", "source": "backfill_buses"}],
        )
        self.assertIn(
            {
                "plate": "BBB-0002",
                "eta": 0,
                "is_arriving": True,
                "source": "backfill_buses",
                "estimated": True,
            },
            anchor_stop["etas"],
        )
        self.assertEqual(anchor_stop["eta"], 0)
        self.assertIn(
            {
                "plate": "BBB-0002",
                "eta": 90,
                "is_arriving": False,
                "source": "backfill_buses",
                "estimated": True,
            },
            downstream_stop["etas"],
        )

    def test_does_not_backfill_from_gps_without_previous_native_eta_plate(self) -> None:
        routeid = "TXG307"
        base_time = 1_700_000_000.0
        self.client.eta_payload_by_route[routeid] = []
        self.client.buses_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "ZZZ-9999",
                "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                "GPSTime": self._gps_time(base_time - 5),
            },
        ]

        realtime_service, _ = self._build_services()
        with patch("app.sync_realtime.time.time", return_value=base_time):
            snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        self.assertEqual(path["stops"], [])

    def test_does_not_backfill_multiple_gps_only_buses_on_same_path(self) -> None:
        routeid = "TXG307"
        base_time = 1_700_000_000.0
        self.client.eta_payload_by_route[routeid] = []
        self.client.buses_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "GPS-0001",
                "BusPosition": {"PositionLat": 24.1000, "PositionLon": 120.6500},
                "GPSTime": self._gps_time(base_time - 5),
            },
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "GPS-0002",
                "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                "GPSTime": self._gps_time(base_time - 5),
            },
        ]

        realtime_service, _ = self._build_services()
        with patch("app.sync_realtime.time.time", return_value=base_time):
            snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        self.assertEqual(path["stops"], [])

    def test_backfill_requires_eta_to_disappear_from_previous_snapshot(self) -> None:
        routeid = "TXG307"
        realtime_service, _ = self._build_services()
        base_time = 1_700_000_000.0

        with patch("app.sync_realtime.time.time", return_value=base_time):
            self.client.eta_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "StopID": "STOP2",
                    "EstimateTime": 45,
                    "UpdateTime": "2026-06-22T10:00:00+08:00",
                    "PlateNumb": "BBB-0002",
                    "VehicleStopStatus": 0,
                }
            ]
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "BBB-0002",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time - 5),
                },
            ]
            realtime_service.get_snapshot(routeid, force_refresh=True)

        with patch("app.sync_realtime.time.time", return_value=base_time + 10):
            self.client.eta_payload_by_route[routeid] = []
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "BBB-0002",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time + 5),
                },
            ]
            snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertIn("STOP2", stops)
        stop2 = stops["STOP2"]
        self.assertEqual(stop2["buses"], [{"id": "BBB-0002", "type": "normal", "source": "backfill_buses"}])

    def test_backfill_expires_after_disappearance_window(self) -> None:
        routeid = "TXG307"
        realtime_service, _ = self._build_services()
        base_time = 1_700_000_000.0

        with patch("app.sync_realtime.time.time", return_value=base_time):
            self.client.eta_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "StopID": "STOP2",
                    "EstimateTime": 45,
                    "UpdateTime": "2026-06-22T10:00:00+08:00",
                    "PlateNumb": "BBB-0002",
                    "VehicleStopStatus": 0,
                }
            ]
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "BBB-0002",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time - 5),
                },
            ]
            realtime_service.get_snapshot(routeid, force_refresh=True)

        with patch("app.sync_realtime.time.time", return_value=base_time + 200.0):
            self.client.eta_payload_by_route[routeid] = []
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "BBB-0002",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time + 195),
                },
            ]
            snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        for stop in path["stops"]:
            self.assertEqual(stop["buses"], [])
            self.assertEqual(stop["etas"], [])

    def test_does_not_backfill_vehicle_last_seen_at_terminal_stop(self) -> None:
        routeid = "TXG307"
        realtime_service, _ = self._build_services()

        self.client.eta_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "StopID": "STOP3",
                "EstimateTime": 10,
                "UpdateTime": "2026-06-22T10:00:00+08:00",
                "PlateNumb": "TER-0001",
                "VehicleStopStatus": 1,
            }
        ]
        self.client.buses_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "TER-0001",
                "BusPosition": {"PositionLat": 24.1012, "PositionLon": 120.6500},
                "GPSTime": "2026-06-22T10:00:05+08:00",
            },
        ]
        realtime_service.get_snapshot(routeid, force_refresh=True)

        self.client.eta_payload_by_route[routeid] = []
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        for stop in path["stops"]:
            self.assertEqual(stop["buses"], [])
            self.assertEqual(stop["etas"], [])

    @patch("app.sync_realtime.time.time", return_value=datetime.fromisoformat("2026-06-22T10:00:05+08:00").timestamp())
    def test_does_not_duplicate_native_plate(self, _clock) -> None:
        routeid = "TXG307"
        self.client.eta_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "StopID": "STOP2",
                "EstimateTime": 30,
                "UpdateTime": "2026-06-22T10:00:00+08:00",
                "PlateNumb": "CCC-0003",
                "VehicleStopStatus": 1,
            }
        ]
        self.client.buses_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "CCC-0003",
                "BusPosition": {"PositionLat": 24.1006, "PositionLon": 120.6500},
                "GPSTime": "2026-06-22T10:00:05+08:00",
            },
        ]

        realtime_service, _ = self._build_services()
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        stop2 = next(stop for stop in path["stops"] if stop["stopid"] == "STOP2")
        self.assertEqual(stop2["buses"], [{"id": "CCC-0003", "type": "normal", "source": "tdx"}])
        self.assertEqual(len([eta for eta in stop2["etas"] if eta["plate"] == "CCC-0003"]), 1)

    def test_backfills_future_stops_when_travel_time_missing(self) -> None:
        routeid = "TXG307"
        with get_connection(self.db_path) as connection:
            with connection:
                connection.execute(
                    "DELETE FROM stop_travel_times WHERE routeid = ?",
                    (routeid,),
                )

        realtime_service, _ = self._build_services()
        self.client.eta_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "StopID": "STOP2",
                "EstimateTime": 20,
                "UpdateTime": "2026-06-22T10:00:00+08:00",
                "PlateNumb": "DDD-0004",
                "VehicleStopStatus": 1,
            }
        ]
        base_time = 1_700_000_000.0
        with patch("app.sync_realtime.time.time", return_value=base_time):
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "DDD-0004",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time - 5),
                },
            ]
            realtime_service.get_snapshot(routeid, force_refresh=True)

        with patch("app.sync_realtime.time.time", return_value=base_time + 10):
            self.client.eta_payload_by_route[routeid] = []
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "DDD-0004",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time + 5),
                },
            ]
            snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)
        path = snapshot["paths"][0]
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertIn("STOP2", stops)
        stop2 = stops["STOP2"]

        self.assertEqual(stop2["buses"], [{"id": "DDD-0004", "type": "normal", "source": "backfill_buses"}])
        self.assertEqual(
            stop2["etas"],
            [
                {
                    "plate": "DDD-0004",
                    "eta": 0,
                    "is_arriving": True,
                    "source": "backfill_buses",
                    "estimated": True,
                }
            ],
        )
        self.assertEqual(stop2["eta"], 0)
        self.assertIn("STOP3", stops)
        stop3 = stops["STOP3"]
        self.assertEqual(
            stop3["buses"],
            [],
        )
        self.assertEqual(len(stop3["etas"]), 1)
        self.assertEqual(stop3["etas"][0]["plate"], "DDD-0004")
        self.assertEqual(stop3["etas"][0]["source"], "backfill_buses")
        self.assertTrue(stop3["etas"][0]["estimated"])
        self.assertGreater(stop3["etas"][0]["eta"], 0)
        self.assertEqual(stop3["eta"], stop3["etas"][0]["eta"])

    def test_backfills_future_stops_when_travel_time_table_missing(self) -> None:
        routeid = "TXG307"
        realtime_service, _ = self._build_services()
        base_time = 1_700_000_000.0
        with patch("app.sync_realtime.time.time", return_value=base_time):
            self.client.eta_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "StopID": "STOP2",
                    "EstimateTime": 20,
                    "UpdateTime": "2026-06-22T10:00:00+08:00",
                    "PlateNumb": "NO-TABLE",
                    "VehicleStopStatus": 1,
                }
            ]
            self.client.buses_payload_by_route[routeid] = [
                {
                    "RouteUID": routeid,
                    "SubRouteUID": routeid,
                    "Direction": 0,
                    "PlateNumb": "NO-TABLE",
                    "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                    "GPSTime": self._gps_time(base_time - 5),
                },
            ]
            realtime_service.get_snapshot(routeid, force_refresh=True)

        with get_connection(self.db_path) as connection:
            with connection:
                connection.execute("DROP TABLE stop_travel_times")

        self.client.eta_payload_by_route[routeid] = []
        self.client.buses_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "NO-TABLE",
                "BusPosition": {"PositionLat": 24.10062, "PositionLon": 120.6500},
                "GPSTime": self._gps_time(base_time - 5),
            },
        ]

        with patch("app.sync_realtime.time.time", return_value=base_time + 10):
            snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)

        path = snapshot["paths"][0]
        stops = {stop["stopid"]: stop for stop in path["stops"]}
        self.assertEqual(
            stops["STOP2"]["buses"],
            [{"id": "NO-TABLE", "type": "normal", "source": "backfill_buses"}],
        )
        self.assertIn("STOP3", stops)
        self.assertGreater(stops["STOP3"]["eta"], 0)

    def test_skips_bus_that_is_too_far_from_any_stop(self) -> None:
        routeid = "TXG307"
        self.client.eta_payload_by_route[routeid] = []
        self.client.buses_payload_by_route[routeid] = [
            {
                "RouteUID": routeid,
                "SubRouteUID": routeid,
                "Direction": 0,
                "PlateNumb": "EEE-0005",
                "BusPosition": {"PositionLat": 24.1100, "PositionLon": 120.6500},
                "GPSTime": "2026-06-22T10:00:05+08:00",
            },
        ]

        realtime_service, _ = self._build_services()
        snapshot = realtime_service.get_snapshot(routeid, force_refresh=True)
        path = snapshot["paths"][0]

        for stop in path["stops"]:
            self.assertEqual(stop["buses"], [])
            self.assertEqual(stop["etas"], [])
            self.assertIsNone(stop["eta"])


class NearStopPlateTests(unittest.TestCase):
    """雙北 ETA rows name no vehicle; the plate comes from RealTimeNearStop."""

    ROUTEID = "NWT157639"
    BASE_TIME = 1_700_000_000.0

    # Borrowed rather than inherited, so the backfill tests are not run twice.
    _gps_time = RealtimeBackfillTests._gps_time
    _seed_route = RealtimeBackfillTests._seed_route
    _build_services = RealtimeBackfillTests._build_services
    tearDown = RealtimeBackfillTests.tearDown

    def setUp(self) -> None:
        RealtimeBackfillTests.setUp(self)
        self._seed_route(self.ROUTEID)

    def _eta(self, stopid: str, seconds: int) -> dict:
        # 雙北 shape: RouteUID and Direction, never a plate.
        return {
            "RouteUID": self.ROUTEID,
            "Direction": 0,
            "StopID": stopid,
            "EstimateTime": seconds,
            "StopStatus": 0,
            "UpdateTime": self._gps_time(self.BASE_TIME),
        }

    def _near(self, plate: str, stopid: str, seq: int, event: int, *, age: float = 5, **extra) -> dict:
        return {
            "PlateNumb": plate,
            "RouteUID": "NWT16591",
            "SubRouteUID": self.ROUTEID,
            "Direction": 0,
            "StopID": stopid,
            "StopSequence": seq,
            "DutyStatus": 1,
            "BusStatus": 0,
            "A2EventType": event,
            "GPSTime": self._gps_time(self.BASE_TIME - age),
            "UpdateTime": self._gps_time(self.BASE_TIME),
            **extra,
        }

    def _position(self, plate: str, *, age: float = 5) -> dict:
        return {
            "RouteUID": "NWT16591",
            "SubRouteUID": self.ROUTEID,
            "Direction": 0,
            "PlateNumb": plate,
            "BusPosition": {"PositionLat": 24.1003, "PositionLon": 120.6500},
            "GPSTime": self._gps_time(self.BASE_TIME - age),
        }

    def _plates(self, *, mode: str = "single", routeid: str | None = None) -> dict[str, list[str]]:
        routeid = routeid or self.ROUTEID
        service, _ = self._build_services()
        with patch("app.sync_realtime.time.time", return_value=self.BASE_TIME):
            if mode == "single":
                snapshot = service.get_snapshot(routeid, force_refresh=True)
            elif mode == "batch":
                snapshot = service.get_batch_snapshots([routeid])[routeid]
            else:
                snapshot = service._get_single_route_snapshot(
                    routeid, service._load_static_route(routeid), force_refresh=True,
                )
        self.snapshot = snapshot
        return {
            stop["stopid"]: [bus["id"] for bus in stop["buses"]]
            for path in snapshot["paths"]
            for stop in path["stops"]
            if stop["buses"]
        }

    def test_bus_is_named_on_the_stop_it_is_at_or_heading_for(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [
            self._eta("STOP1", 900), self._eta("STOP2", 0), self._eta("STOP3", 120),
        ]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [
            self._near("EAL-3008", "STOP2", 2, 1),   # at STOP2, whose ETA agrees
            self._near("KKA-8001", "STOP1", 1, 0),   # left STOP1
        ]
        for mode in ("single", "batch", "fallback"):
            with self.subTest(mode=mode):
                self.assertEqual(self._plates(mode=mode), {"STOP2": ["EAL-3008", "KKA-8001"]})
                stop = next(s for s in self.snapshot["paths"][0]["stops"] if s["stopid"] == "STOP2")
                self.assertEqual(
                    stop["buses"][0], {"id": "EAL-3008", "type": "normal", "source": "tdx"},
                )
                # The ETA itself is still the feed's, and still names nobody.
                self.assertEqual((stop["eta"], [eta["plate"] for eta in stop["etas"]]), (0, [None]))

    def test_stale_arrived_flag_yields_to_the_stops_own_eta(self) -> None:
        # Still flagged "arrived" at STOP1, but STOP1 already shows the next bus.
        self.client.eta_payload_by_route[self.ROUTEID] = [
            self._eta("STOP1", 893), self._eta("STOP2", 11),
        ]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [
            self._near("KKA-0160", "STOP1", 1, 1, age=28),
        ]
        self.assertEqual(self._plates(), {"STOP2": ["KKA-0160"]})

    def test_arrived_flag_without_an_eta_is_believed_only_while_recent(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP3", 300)]
        self.client.buses_payload_by_route[self.ROUTEID] = [self._position("OLD-0001")]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [
            self._near("NEW-0001", "STOP1", 1, 1, age=30),
            self._near("OLD-0001", "STOP1", 1, 1, age=31),
            self._near("OLD-0000", "STOP1", 1, 1, age=200),
        ]
        self.client.buses_payload_by_route[self.ROUTEID].append(self._position("OLD-0000"))
        self.assertEqual(
            self._plates(), {"STOP1": ["NEW-0001"], "STOP2": ["OLD-0000", "OLD-0001"]},
        )
        # A stop that exists only because a bus is on it must not age the route.
        self.assertFalse(self.snapshot["stale"])

    def test_bus_is_dropped_once_nothing_has_been_heard_from_it(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP2", 60)]
        self.client.buses_payload_by_route[self.ROUTEID] = [
            self._position("MOVING-1", age=90),
            self._position("GHOST-01", age=91),
        ]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [
            # Held between two stops: the event is old, the position is not.
            self._near("MOVING-1", "STOP1", 1, 0, age=400),
            self._near("GHOST-01", "STOP1", 1, 0, age=400),
            self._near("NO-GPS-1", "STOP1", 1, 0, age=91),
        ]
        self.assertEqual(self._plates(), {"STOP2": ["MOVING-1"]})

    def test_rows_that_cannot_be_placed_are_left_out(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP2", 60)]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [
            self._near("ENDED-01", "STOP3", 3, 0),                 # left the last stop
            self._near("OFFDUTY1", "STOP1", 1, 0, DutyStatus=2),
            self._near("UNKNOWN1", "NOPE", 1, 0),
            self._near("RETURN-1", "STOP1", 1, 0, Direction=1),    # no such path
            self._near("-1", "STOP1", 1, 0),
        ]
        self.assertEqual(self._plates(), {})

    def test_last_stop_keeps_a_bus_that_is_still_there(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP3", 0)]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [self._near("EAL-1295", "STOP3", 3, 1)]
        self.assertEqual(self._plates(), {"STOP3": ["EAL-1295"]})

    def test_newest_event_wins_and_a_plate_is_listed_once(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP2", 60), self._eta("STOP3", 200)]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [
            self._near("EAL-3008", "STOP2", 2, 0, age=5),
            self._near("EAL-3008", "STOP1", 1, 0, age=70),
        ]
        self.assertEqual(self._plates(), {"STOP3": ["EAL-3008"]})

    def test_feed_sequence_is_ignored_where_the_path_disagrees(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP2", 60)]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [self._near("EAL-3008", "STOP1", 2, 0)]
        self.assertEqual(self._plates(), {"STOP2": ["EAL-3008"]})

    def test_only_rows_of_the_requested_route_are_used(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP2", 60)]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [
            self._near("VARIANT1", "STOP1", 1, 0, SubRouteUID="NWT159336"),
        ]
        self.assertEqual(self._plates(), {})

    def test_cities_whose_eta_names_the_vehicle_are_not_asked(self) -> None:
        self.client.eta_payload_by_route["TXG307"] = [
            dict(self._eta("STOP2", 60), RouteUID="TXG307", SubRouteUID="TXG307", PlateNumb="AAA-1234"),
        ]
        self.client.near_stop_payload_by_route["TXG307"] = [
            self._near("ZZZ-9999", "STOP1", 1, 0, SubRouteUID="TXG307"),
        ]
        for mode in ("single", "batch", "fallback"):
            with self.subTest(mode=mode):
                self.assertEqual(self._plates(mode=mode, routeid="TXG307"), {"STOP2": ["AAA-1234"]})
        self.assertEqual(self.client.near_stop_requests, [])

    def test_empty_city_list_turns_it_off(self) -> None:
        import dataclasses

        self.settings = dataclasses.replace(self.settings, tdx_near_stop_cities=())
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP2", 60)]
        self.client.near_stop_payload_by_route[self.ROUTEID] = [self._near("EAL-3008", "STOP1", 1, 0)]
        self.assertEqual(self._plates(), {})
        self.assertEqual(self.client.near_stop_requests, [])

    def test_near_stop_failure_costs_the_plates_not_the_eta(self) -> None:
        self.client.eta_payload_by_route[self.ROUTEID] = [self._eta("STOP2", 60)]
        for mode in ("single", "batch", "fallback"):
            with self.subTest(mode=mode), patch.object(
                self.client, "fetch_realtime_near_stop_batch", side_effect=Timeout("slow"),
            ):
                self.assertEqual(self._plates(mode=mode), {})
                stops = {s["stopid"]: s["eta"] for s in self.snapshot["paths"][0]["stops"]}
                self.assertEqual(stops, {"STOP2": 60})


if __name__ == "__main__":
    unittest.main()
