from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import eta_accuracy
from app.api.routes import router
from app.db import get_connection, init_db
from app.eta_accuracy import (
    MAX_GAP_SECONDS,
    SETTLE_SECONDS,
    Arrival,
    band_errors,
    bin_middle,
    bin_of,
    find_arrivals,
    percentile,
    summarise,
)
from app.eta_observations import EtaObservationCollector, EtaObservationConfig, EtaObservationStore, prepare_snapshot
from app.rate_limit import reset_rate_limit_state
from test_eta_observations import T0, iso, query, wait_for


def obs(seq, at, eta, *, arriving=False, shown=None, plate="KKA-001", sub="TXG300", direction=0):
    """One observation row as find_arrivals takes it."""
    return (sub, direction, seq, plate, at, eta, arriving, eta if shown is None else shown)


def tdx(seq, eta, *, at, plate="KKA-001", arriving=False, direction=0, sub="TXG300"):
    """One raw TDX N1 row with a single bus listed at the stop."""
    return {
        "SubRouteUID": sub, "RouteUID": sub, "Direction": direction, "StopSequence": seq,
        "StopUID": f"TXG{seq:04d}", "StopStatus": 0, "PlateNumb": plate, "EstimateTime": eta,
        "SrcUpdateTime": iso(at), "UpdateTime": iso(at + 19),
        "Estimates": [{
            "PlateNumb": plate, "EstimateTime": eta, "IsLastBus": False,
            "VehicleStopStatus": 1 if arriving else 0,
        }],
    }


def trip(*, stops=10, start=T0, every=120, bias=60, poll=30, direction=0, plate="KKA-001", lag=10):
    """Snapshots of one bus reaching stop k at start + k * every.

    Every ETA is ``bias`` seconds longer than the truth and is received ``lag``
    seconds after its upstream time. The bus is flagged at a stop in the one
    snapshot taken as it gets there.
    """
    snapshots = []
    end = start + stops * every
    for t in range(start, end + 1, poll):
        rows = []
        for k in range(1, stops + 1):
            arrive = start + k * every
            if abs(t - arrive) < poll / 2:
                rows.append(tdx(k, 0, at=t, plate=plate, arriving=True, direction=direction))
            elif arrive > t:
                rows.append(tdx(k, arrive - t + bias, at=t, plate=plate, direction=direction))
        if rows:
            snapshots.append((t, rows))
    return snapshots, lag


class FindArrivalsTests(unittest.TestCase):
    def test_flag_is_timed_at_the_middle_of_the_gap_it_fell_in(self) -> None:
        rows = [
            obs(5, T0, 300), obs(6, T0, 400),
            obs(5, T0 + 30, 200), obs(6, T0 + 30, 300),
            obs(5, T0 + 60, 100), obs(6, T0 + 60, 200),
            obs(5, T0 + 90, 0, arriving=True), obs(6, T0 + 90, 90),
        ]
        stop5 = [arrival for arrival in find_arrivals(rows) if arrival.seq == 5]
        self.assertEqual(stop5, [Arrival("TXG300", 0, 5, "KKA-001", T0 + 75, (
            (T0, 300, 300), (T0 + 30, 200, 200), (T0 + 60, 100, 100),
        ))])

    def test_flag_after_too_long_a_gap_is_not_an_arrival(self) -> None:
        rows = [obs(5, T0, 200), obs(5, T0 + MAX_GAP_SECONDS + 1, 0, arriving=True)]
        self.assertEqual(find_arrivals(rows), [])
        rows = [obs(5, T0, 200), obs(5, T0 + MAX_GAP_SECONDS, 0, arriving=True)]
        self.assertEqual([a.arrived_at for a in find_arrivals(rows)], [T0 + MAX_GAP_SECONDS / 2])

    def test_flag_with_no_earlier_sighting_is_not_an_arrival(self) -> None:
        self.assertEqual(find_arrivals([obs(5, T0, 0, arriving=True)]), [])

    def test_bus_listed_only_beyond_the_stop_has_passed_it(self) -> None:
        rows = [
            obs(5, T0, 150), obs(6, T0, 250),
            obs(5, T0 + 30, 100), obs(6, T0 + 30, 200),
            obs(6, T0 + 60, 120), obs(7, T0 + 60, 220),
        ]
        stop5 = [arrival for arrival in find_arrivals(rows) if arrival.seq == 5]
        self.assertEqual([(a.arrived_at, len(a.predictions)) for a in stop5], [(T0 + 45, 2)])

    def test_pass_needs_a_short_last_eta_and_a_short_gap(self) -> None:
        far = [obs(5, T0, eta_accuracy.PASS_MAX_ETA_SECONDS + 1), obs(6, T0 + 30, 200)]
        self.assertEqual(find_arrivals(far), [])
        near = [obs(5, T0, eta_accuracy.PASS_MAX_ETA_SECONDS), obs(6, T0 + 30, 200)]
        self.assertEqual([a.arrived_at for a in find_arrivals(near)], [T0 + 15])
        slow = [obs(5, T0, 100), obs(6, T0 + MAX_GAP_SECONDS + 1, 200)]
        self.assertEqual(find_arrivals(slow), [])
        just = [obs(5, T0, 100), obs(6, T0 + MAX_GAP_SECONDS, 200)]
        self.assertEqual([a.arrived_at for a in find_arrivals(just)], [T0 + MAX_GAP_SECONDS / 2])

    def test_bus_that_leaves_the_feed_has_not_arrived(self) -> None:
        self.assertEqual(find_arrivals([obs(5, T0, 100), obs(5, T0 + 30, 70)]), [])

    def test_stop_missing_while_the_bus_is_still_short_of_it_keeps_the_visit(self) -> None:
        rows = [
            obs(4, T0, 50), obs(5, T0, 150),
            obs(4, T0 + 30, 20),  # stop 5 missing for one snapshot
            obs(5, T0 + 60, 90), obs(4, T0 + 60, 0, arriving=True),
            obs(5, T0 + 90, 0, arriving=True),
        ]
        stop5 = [arrival for arrival in find_arrivals(rows) if arrival.seq == 5]
        self.assertEqual(stop5[0].arrived_at, T0 + 75)
        self.assertEqual([at for at, *_ in stop5[0].predictions], [T0, T0 + 60])

    def test_dwelling_at_a_stop_is_one_arrival(self) -> None:
        rows = [obs(5, T0, 100)] + [obs(5, T0 + 30 * i, 0, arriving=True) for i in range(1, 8)]
        self.assertEqual(len(find_arrivals(rows)), 1)

    def test_flag_flicker_right_after_arriving_is_not_a_second_visit(self) -> None:
        rows = [
            obs(5, T0, 100), obs(5, T0 + 30, 0, arriving=True),
            obs(5, T0 + 60, 70), obs(6, T0 + 60, 150),  # still "approaching" for a moment
            obs(6, T0 + 90, 100),
        ]
        self.assertEqual([a.seq for a in find_arrivals(rows)], [5])

    def test_next_loop_is_a_new_visit_with_its_own_predictions(self) -> None:
        later = T0 + 3600
        rows = [
            obs(5, T0, 100), obs(5, T0 + 30, 0, arriving=True),
            obs(5, later, 200), obs(5, later + 30, 0, arriving=True),
        ]
        self.assertEqual(
            [(a.arrived_at, a.predictions) for a in find_arrivals(rows)],
            [(T0 + 15, ((T0, 100, 100),)), (later + 15, ((later, 200, 200),))],
        )

    def test_predictions_before_a_long_silence_are_dropped(self) -> None:
        resume = T0 + eta_accuracy.VISIT_BREAK_SECONDS + 1
        rows = [obs(5, T0, 1000), obs(5, resume, 100), obs(5, resume + 30, 0, arriving=True)]
        self.assertEqual([a.predictions for a in find_arrivals(rows)], [((resume, 100, 100),)])
        resume = T0 + eta_accuracy.VISIT_BREAK_SECONDS
        rows = [obs(5, T0, 1000), obs(5, resume, 100), obs(5, resume + 30, 0, arriving=True)]
        self.assertEqual(len(find_arrivals(rows)[0].predictions), 2)

    def test_buses_without_a_plate_cannot_be_followed(self) -> None:
        rows = [obs(5, T0, 100, plate=None), obs(5, T0 + 30, 0, arriving=True, plate=None)]
        self.assertEqual(find_arrivals(rows), [])

    def test_each_bus_and_direction_is_followed_separately(self) -> None:
        rows = [
            obs(5, T0, 100, plate="A"), obs(5, T0, 300, plate="B"), obs(5, T0, 100, direction=1),
            obs(5, T0 + 30, 0, arriving=True, plate="A"), obs(5, T0 + 30, 270, plate="B"),
            obs(5, T0 + 30, 0, arriving=True, direction=1),
        ]
        self.assertEqual(
            sorted((a.plate, a.direction) for a in find_arrivals(rows)), [("A", 0), ("KKA-001", 1)],
        )

    def test_a_row_repeated_by_later_snapshots_is_one_observation(self) -> None:
        rows = [
            obs(5, T0, 100, shown=90), obs(5, T0, 100, shown=60),  # same upstream row, received twice
            obs(5, T0 + 30, 0, arriving=True),
        ]
        self.assertEqual(find_arrivals(rows)[0].predictions, ((T0, 100, 90),))


class ScoringTests(unittest.TestCase):
    def test_band_errors_average_per_band_and_late_is_positive(self) -> None:
        arrival = Arrival("S", 0, 5, "P", T0 + 400, (
            (T0, 500, 480),        # 300-600 band: arrival - implied = 400 - 500 = -100
            (T0 + 100, 200, 190),  # 180-300: 300 - 200 = +100
            (T0 + 160, 150, 170),  # 60-180 by shown: 240 - 150 = +90
            (T0 + 200, 100, 110),  # 60-180: 200 - 100 = +100
            (T0 + 380, 30, 20),    # under a minute: no band
        ))
        self.assertEqual(band_errors(arrival), [(60, 180, 95), (180, 300, 100), (300, 600, -100)])

    def test_predictions_made_too_long_before_the_arrival_are_not_scored(self) -> None:
        lead = eta_accuracy.MAX_LEAD_SECONDS
        arrival = Arrival("S", 0, 5, "P", T0 + lead, ((T0, 900, 900),))
        self.assertEqual(band_errors(arrival), [(600, 1200, lead - 900)])
        arrival = Arrival("S", 0, 5, "P", T0 + lead + 1, ((T0, 900, 900),))
        self.assertEqual(band_errors(arrival), [])

    def test_errors_are_binned_and_read_back_as_the_middle_of_the_bin(self) -> None:
        self.assertEqual([bin_of(e) for e in (-75, -71, -80, -1, 0, 9, 15)], [-8, -8, -8, -1, 0, 0, 1])
        self.assertEqual([bin_middle(b) for b in (-8, -1, 0, 1)], [-75, -5, 5, 15])

    def test_percentile_interpolates_between_ranks(self) -> None:
        single = [(-100, 1), (-20, 1), (0, 1), (30, 1), (200, 1)]
        self.assertEqual(percentile(single, 0.5), 0)
        self.assertAlmostEqual(percentile(single, 0.1), -68)
        self.assertAlmostEqual(percentile(single, 0.9), 132)
        self.assertEqual(percentile([(7, 1)], 0.9), 7)
        repeated = [(10, 3), (20, 1)]  # 10, 10, 10, 20
        self.assertEqual(percentile(repeated, 0.5), 10)
        self.assertAlmostEqual(percentile(repeated, 0.9), 17)

    def test_summary_takes_arrivals_from_the_day_counts_and_keeps_directions_apart(self) -> None:
        bins = [
            (0, 60, 180, -10, 1), (0, 60, 180, -2, 1), (0, 60, 180, 0, 1), (0, 60, 180, 3, 1), (0, 60, 180, 20, 1),
            (0, 180, 300, -9, 2),
            (1, 300, 600, 4, 1),
        ]
        # Six arrivals one way: one of them only had a 3-5 minute prediction.
        self.assertEqual(summarise(bins, [(0, 6), (1, 1)]), [
            {"pathid": 0, "arrivals": 6, "bands": [
                {"min_seconds": 60, "max_seconds": 180, "arrivals": 5, "p10": -63, "p50": 5, "p90": 137},
                {"min_seconds": 180, "max_seconds": 300, "arrivals": 2, "p10": -85, "p50": -85, "p90": -85},
            ]},
            {"pathid": 1, "arrivals": 1, "bands": [
                {"min_seconds": 300, "max_seconds": 600, "arrivals": 1, "p10": 45, "p50": 45, "p90": 45},
            ]},
        ])


class _StoreCase(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.dir = Path(self.temp_dir.name)
        self.db = self.dir / "eta_observations.db"
        self.now = T0
        self._closers = []

    def tearDown(self) -> None:
        for close in self._closers:
            close()
        self.temp_dir.cleanup()

    def config(self, **overrides) -> EtaObservationConfig:
        values = dict(db_path=self.db, cities=frozenset({"Taichung"}), min_free_bytes=0,
                      flush_interval=0.02, maintenance_interval=3600.0, accuracy_interval=3600.0)
        values.update(overrides)
        return EtaObservationConfig(**values)

    def store(self, **overrides) -> EtaObservationStore:
        store = EtaObservationStore(self.config(**overrides), clock=lambda: self.now)
        self._closers.append(store.close)
        return store

    def write(self, store, snapshots, *, routeid="TXG300", lag=10, truncated=False) -> None:
        store.write([
            prepare_snapshot("Taichung", routeid, rows, observed_at=t + lag, truncated=truncated)
            for t, rows in snapshots
        ])

    def build(self, store) -> dict[str, int]:
        return store.build_accuracy(budget_seconds=60, lease_seconds=180)

    def bins(self):
        return query(
            self.db,
            "SELECT direction, band_min, error_bin, SUM(arrivals) FROM eta_accuracy_bins"
            " GROUP BY 1, 2, 3 ORDER BY 1, 2, 3",
        )

    def arrivals(self) -> int:
        return query(self.db, "SELECT COALESCE(SUM(arrivals), 0) FROM eta_accuracy_days")[0][0]


class BuildTests(_StoreCase):
    def test_trip_is_scored_against_what_riders_were_shown(self) -> None:
        store = self.store()
        snapshots, lag = trip(stops=4, bias=60)
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        counts = self.build(store)
        self.assertEqual((counts["windows"], counts["arrivals"]), (1, 4))
        # Flag seen on arrival, previous sighting 30 s before: timed 15 s
        # early. Every ETA said 60 s too much: each error is -75, bin -8.
        # Bands follow the ETA as received, 10 s after its upstream time: the
        # longest stop k was shown is 120k + 60 - 10 s, so stop 1 is only in
        # 1-3 minutes, stop 2 reaches 3-5 and stops 3 and 4 reach 5-10.
        self.assertEqual(self.bins(), [(0, 60, -8, 4), (0, 180, -8, 3), (0, 300, -8, 2)])
        self.assertEqual(self.arrivals(), 4)
        self.assertEqual(
            query(self.db, "SELECT DISTINCT routeid, city, direction, day FROM eta_accuracy_bins"),
            [("TXG300", "Taichung", 0, T0 // 86400)],
        )

    def test_nothing_is_scanned_until_it_has_settled(self) -> None:
        store = self.store()
        snapshots, lag = trip(stops=4)
        self.write(store, snapshots, lag=lag)
        self.now = (T0 - 1) + eta_accuracy.WINDOW_MIN_SECONDS + SETTLE_SECONDS - 1
        self.assertEqual(self.build(store)["windows"], 0)
        self.now += 1
        self.assertEqual(self.build(store)["windows"], 1)

    def test_windows_store_every_arrival_exactly_once(self) -> None:
        store = self.store()
        snapshots, lag = trip(stops=40, every=120, bias=0)  # arrivals T0+120 ... T0+4800
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 4190 + SETTLE_SECONDS
        self.assertEqual(self.build(store)["windows"], 1)
        # Stops 1-35. Stop 35 is timed at T0+4185, inside this window, from a
        # flag at T0+4200 just after it: reading a little past the end finds it.
        self.assertEqual(self.arrivals(), 35)
        self.assertEqual(query(self.db, "SELECT scanned_until FROM eta_accuracy_progress"), [(T0 + 4190,)])
        self.assertEqual(self.build(store)["windows"], 0)  # not enough settled time yet
        self.now = T0 + 4190 + eta_accuracy.WINDOW_MIN_SECONDS + SETTLE_SECONDS
        self.assertEqual(self.build(store)["windows"], 1)
        self.assertEqual(self.arrivals(), 40)
        # Stops 6-40 were shown 10-20 minutes at some point. For stops 36-40
        # that was before this window began; looking back is what keeps them.
        self.assertEqual(self.bins()[-1], (0, 600, -2, 35))
        self.build(store)
        self.assertEqual(self.arrivals(), 40)

    def test_a_window_stores_only_the_arrivals_inside_it(self) -> None:
        store = self.store()
        snapshots, lag = trip(stops=4)  # arrivals timed at T0+105, +225, +345, +465
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 100
        self.build(store)
        with store.open() as connection:
            connection.execute("UPDATE eta_accuracy_progress SET scanned_until = ?", (T0 + 300,))
        result = eta_accuracy.build_window(
            store.open(), source="tdx", city="Taichung", routeid="TXG300", start=T0 + 300, now=T0 + 6 * 3600,
        )
        self.assertEqual(result["arrivals"], 2)  # stops 3 and 4
        self.assertEqual(self.arrivals(), 2)

    def test_a_window_someone_else_already_stored_is_dropped(self) -> None:
        store = self.store()
        snapshots, lag = trip(stops=4)
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        self.build(store)
        before = (self.bins(), self.arrivals())
        result = eta_accuracy.build_window(
            store.open(), source="tdx", city="Taichung", routeid="TXG300", start=T0 - 1, now=self.now,
        )
        self.assertEqual(result["windows"], 0)
        self.assertEqual((self.bins(), self.arrivals()), before)

    def test_a_window_never_moves_progress_backwards(self) -> None:
        store = self.store()
        snapshots, lag = trip(stops=4)
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 100
        self.build(store)  # finds the route; nothing has settled yet
        progress = query(self.db, "SELECT scanned_until FROM eta_accuracy_progress")
        self.assertEqual(progress, [(T0 - 1,)])
        result = eta_accuracy.build_window(
            store.open(), source="tdx", city="Taichung", routeid="TXG300", start=T0 - 1, now=self.now,
        )
        self.assertEqual(result["windows"], 0)
        self.assertEqual(query(self.db, "SELECT scanned_until FROM eta_accuracy_progress"), progress)

    def test_truncated_snapshots_cannot_fake_a_pass(self) -> None:
        store = self.store()
        t = T0
        full = [
            (t, [tdx(5, 150, at=t), tdx(6, 250, at=t), tdx(7, 350, at=t)]),
            (t + 60, [tdx(5, 90, at=t + 60), tdx(6, 190, at=t + 60), tdx(7, 290, at=t + 60)]),
            (t + 90, [tdx(5, 0, at=t + 90, arriving=True), tdx(6, 160, at=t + 90), tdx(7, 260, at=t + 90)]),
        ]
        self.write(store, full)
        # Cut short: only stop 7 made it, as if the bus were past 5 and 6.
        self.write(store, [(t + 30, [tdx(7, 320, at=t + 30)])], truncated=True)
        self.now = T0 + 6 * 3600
        self.build(store)
        # Only stop 5, timed at t+75 from its flag: both predictions -75 s.
        # Read as a pass at t+15, its error would have been -135.
        self.assertEqual(self.bins(), [(0, 60, -8, 1)])

    def test_routes_are_kept_apart_and_each_has_its_own_progress(self) -> None:
        store = self.store()
        for routeid in ("TXG300", "TXG73"):
            snapshots, lag = trip(stops=3)
            self.write(store, snapshots, routeid=routeid, lag=lag)
        self.now = T0 + 6 * 3600
        self.assertEqual(self.build(store)["windows"], 2)
        self.assertEqual(
            query(self.db, "SELECT routeid, SUM(arrivals) FROM eta_accuracy_days GROUP BY routeid"),
            [("TXG300", 3), ("TXG73", 3)],
        )

    def test_out_of_budget_stops_before_the_next_route(self) -> None:
        store = self.store()
        for routeid in ("TXG300", "TXG73"):
            snapshots, lag = trip(stops=3)
            self.write(store, snapshots, routeid=routeid, lag=lag)
        self.now = T0 + 6 * 3600
        self.assertEqual(store.build_accuracy(budget_seconds=0, lease_seconds=180)["windows"], 0)
        self.assertEqual(self.build(store)["windows"], 2)

    def test_one_builder_at_a_time_until_its_lease_runs_out(self) -> None:
        first, second = self.store(), self.store()
        snapshots, lag = trip(stops=3)
        self.write(first, snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        self.assertEqual(first.build_accuracy(budget_seconds=60, lease_seconds=180)["lease_held_elsewhere"], 0)
        self.assertEqual(second.build_accuracy(budget_seconds=60, lease_seconds=180)["lease_held_elsewhere"], 1)
        self.assertEqual(first.build_accuracy(budget_seconds=60, lease_seconds=180)["lease_held_elsewhere"], 0)
        self.now += 179
        self.assertEqual(second.build_accuracy(budget_seconds=60, lease_seconds=180)["lease_held_elsewhere"], 1)
        self.now += 1
        self.assertEqual(second.build_accuracy(budget_seconds=60, lease_seconds=180)["lease_held_elsewhere"], 0)
        self.assertEqual(first.build_accuracy(budget_seconds=60, lease_seconds=180)["lease_held_elsewhere"], 1)

    def test_retention_expires_arrivals_and_forgotten_routes(self) -> None:
        store = self.store(retention_seconds=86400)
        snapshots, lag = trip(stops=3)
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        self.build(store)
        self.assertGreater(len(self.bins()), 0)
        self.now = T0 + 2 * 86400
        store.maintain()
        self.assertEqual((self.bins(), self.arrivals()), ([], 0))
        self.assertEqual(query(self.db, "SELECT COUNT(*) FROM eta_accuracy_progress"), [(0,)])

    def test_schema_for_arrivals_has_no_place_for_a_person(self) -> None:
        self.store().open()
        columns = {
            name.lower()
            for table in ("eta_accuracy_bins", "eta_accuracy_days", "eta_accuracy_progress", "eta_accuracy_lease")
            for _, name, *_ in query(self.db, f"PRAGMA table_info({table})")
        }
        for banned in ("account", "user", "device", "ip", "token", "agent", "session", "principal"):
            self.assertFalse([c for c in columns if banned in c.split("_")], banned)


class CollectorAccuracyTests(_StoreCase):
    def collector(self, **overrides) -> EtaObservationCollector:
        free = overrides.pop("free_bytes", None)
        collector = EtaObservationCollector(self.config(**overrides), clock=lambda: self.now, free_bytes=free)
        self._closers.append(collector.close)
        return collector

    def test_arrivals_are_built_on_the_writer_thread_and_reported(self) -> None:
        snapshots, lag = trip(stops=3)
        self.write(self.store(), snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        collector = self.collector(accuracy_interval=0.05)
        collector.start()
        self.assertTrue(wait_for(lambda: collector.status()["accuracy_windows"] == 1))
        status = collector.status()
        self.assertEqual((status["accuracy_arrivals"], status["last_accuracy_at"]), (3, self.now))
        self.assertGreater(status["accuracy_samples"], 0)
        self.assertEqual(status["accuracy_failures"], 0)

    def test_paused_collection_builds_nothing(self) -> None:
        snapshots, lag = trip(stops=3)
        self.write(self.store(), snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        collector = self.collector(accuracy_interval=0.01, min_free_bytes=10, free_bytes=lambda path: 0)
        collector.start()
        self.assertTrue(wait_for(lambda: collector.status()["paused_reason"] == "low_disk_space"))
        self.assertFalse(wait_for(lambda: collector.status()["last_accuracy_at"] is not None, timeout=0.3))
        self.assertEqual(self.bins(), [])

    def test_failed_build_is_counted_and_never_raises(self) -> None:
        collector = self.collector(accuracy_interval=0.01)
        boom = sqlite3.OperationalError("disk I/O error")
        collector._store.build_accuracy = lambda **kwargs: (_ for _ in ()).throw(boom)
        collector.start()
        self.assertTrue(wait_for(lambda: collector.status()["accuracy_failures"] > 0))
        self.assertEqual(collector.status()["state"], "running")
        self.assertIn("disk I/O error", collector.status()["last_error"])

    def test_answers_are_reused_for_a_while(self) -> None:
        snapshots, lag = trip(stops=3)
        store = self.store()
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        collector = self.collector()
        empty = collector.route_accuracy("Taichung", "TXG300")
        self.assertEqual(empty["paths"], [])
        self.build(store)
        self.assertIs(collector.route_accuracy("Taichung", "TXG300"), empty)
        fresh = self.collector(accuracy_cache_seconds=0).route_accuracy("Taichung", "TXG300")
        self.assertEqual([path["arrivals"] for path in fresh["paths"]], [3])

    def test_old_arrivals_fall_out_of_the_answer(self) -> None:
        snapshots, lag = trip(stops=3)
        store = self.store()
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        self.build(store)
        collector = self.collector(retention_seconds=86400, accuracy_cache_seconds=0)
        self.assertEqual(len(collector.route_accuracy("Taichung", "TXG300")["paths"]), 1)
        self.now = T0 + 2 * 86400  # their whole day is now out of the window
        self.assertEqual(collector.route_accuracy("Taichung", "TXG300")["paths"], [])

    def test_answer_does_not_create_a_missing_file(self) -> None:
        answer = self.collector().route_accuracy("Taichung", "TXG300")
        self.assertEqual(answer["paths"], [])
        self.assertFalse(self.db.exists())


class EndpointTests(_StoreCase):
    def setUp(self) -> None:
        super().setUp()
        reset_rate_limit_state()
        self.bus_db = self.dir / "bus.db"
        init_db(self.bus_db)
        with get_connection(self.bus_db) as connection:
            with connection:
                for routeid in ("TXG300", "TPE100"):
                    connection.execute(
                        "INSERT INTO routes (routeid, name, name_en) VALUES (?, ?, ?)", (routeid, "300", "300"),
                    )
        app = FastAPI()
        app.state.settings = SimpleNamespace(db_path=self.bus_db)
        self.collector = EtaObservationCollector(self.config(accuracy_cache_seconds=0), clock=lambda: self.now)
        app.state.eta_observations = self.collector
        app.include_router(router)
        self.app = app
        self.client = TestClient(app)

    def seed(self) -> None:
        # One snapshot holds both directions, as upstream sends them.
        merged: dict[int, list] = {}
        for direction, bias in ((0, 60), (1, -30)):
            snapshots, lag = trip(stops=4, bias=bias, direction=direction, plate=f"KKA-00{direction}")
            for t, rows in snapshots:
                merged.setdefault(t, []).extend(rows)
        store = self.store()
        self.write(store, sorted(merged.items()), lag=lag)
        self.now = T0 + 6 * 3600
        self.build(store)

    def test_answer_follows_the_documented_shape(self) -> None:
        self.seed()
        response = self.client.get("/api/v1/routes/TXG300/eta-accuracy")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(
            (body["routeid"], body["generated_at"], body["window_days"]), ("TXG300", self.now, 30),
        )
        self.assertEqual([path["pathid"] for path in body["paths"]], [0, 1])
        early, late = body["paths"]
        self.assertEqual(early["arrivals"], 4)
        self.assertEqual(early["bands"][0], {
            "min_seconds": 60, "max_seconds": 180, "arrivals": 4, "p10": -75, "p50": -75, "p90": -75,
        })
        self.assertEqual({band["p50"] for band in late["bands"]}, {15})  # 30 s late, timed 15 s early
        for path in body["paths"]:
            for band in path["bands"]:
                self.assertLess(band["min_seconds"], band["max_seconds"])
                self.assertLessEqual(band["p10"], band["p50"])
                self.assertLessEqual(band["p50"], band["p90"])

    def test_buses_with_no_direction_are_left_out(self) -> None:
        snapshots, lag = trip(stops=3, direction=None)
        store = self.store()
        self.write(store, snapshots, lag=lag)
        self.now = T0 + 6 * 3600
        self.build(store)
        self.assertEqual(query(self.db, "SELECT DISTINCT direction FROM eta_accuracy_bins"), [(255,)])
        self.assertEqual(self.client.get("/api/v1/routes/TXG300/eta-accuracy").json()["paths"], [])

    def test_route_with_nothing_seen_yet_has_no_paths(self) -> None:
        response = self.client.get("/api/v1/routes/TXG300/eta-accuracy")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["paths"], [])

    def test_not_collected_is_404(self) -> None:
        self.assertEqual(self.client.get("/api/v1/routes/TPE100/eta-accuracy").status_code, 404)
        self.assertEqual(self.client.get("/api/v1/routes/TXG999/eta-accuracy").status_code, 404)
        self.app.state.eta_observations = None
        self.assertEqual(self.client.get("/api/v1/routes/TXG300/eta-accuracy").status_code, 404)

    def test_unreadable_store_is_503_so_clients_ask_again(self) -> None:
        self.db.mkdir()
        response = self.client.get("/api/v1/routes/TXG300/eta-accuracy")
        self.assertEqual(response.status_code, 503)


if __name__ == "__main__":
    unittest.main()
