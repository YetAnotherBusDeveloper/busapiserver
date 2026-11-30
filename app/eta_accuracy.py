"""How accurate the shown ETAs were, worked out from the stored observations.

Two halves, both reading the file ``app/eta_observations.py`` writes:

* ``build_window`` runs on the observation writer's thread. A window at a
  time, it follows every bus through the stored snapshots, finds when it
  reached each stop, and takes for each shown-ETA band the mean error of that
  bus's predictions for that stop in the band: one value per arrival and band.
  It keeps only how many arrivals had each error, per route, direction, day,
  band and ``BIN_SECONDS`` of error; a busy route seen all day long has a few
  thousand arrivals a day, and a month of them one by one would be slow to
  read and heavy to keep.
* ``load_route_accuracy`` answers ``GET /api/v1/routes/{routeid}/eta-accuracy``
  from those counts: per direction and band, the number of arrivals and the
  10th, 50th and 90th percentile error.

An error is the actual arrival minus the arrival a prediction implied (its
upstream time plus ``EstimateTime``), in seconds: positive means the bus came
later than shown. A bus is followed by its plate, so rows without one are of no
use here; a feed that never carries plates yields nothing.

When a bus reached a stop:

* the first time it is flagged as arriving there (``VehicleStopStatus`` 1):
  somewhere between its previous observation and this one, so the midpoint,
  provided they are at most ``MAX_GAP_SECONDS`` apart;
* otherwise, when the stop drops off its list and every stop it is still listed
  at lies beyond it: between the last observation listing the stop and the
  next one, under the same gap limit, and only if the last ETA was short
  (``PASS_MAX_ETA_SECONDS``). A bus is listed at every stop ahead of it, so
  seeing it only beyond the stop means it went past; one that disappears while
  still far out has not.

Arrivals without a usable time are skipped rather than guessed: fewer
arrivals, never wrong ones.
"""

from __future__ import annotations

import math
import sqlite3
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from statistics import fmean
from typing import Any, Iterable
from urllib.parse import quote


# Shown-ETA bands, [min, max) seconds. Under a minute the rider is at the stop
# already; past twenty minutes few riders plan by the number.
BANDS: tuple[tuple[int, int], ...] = ((60, 180), (180, 300), (300, 600), (600, 1200))
ARRIVING_VEHICLE_STOP_STATUS = 1
# An arrival is timed by the gap it fell in; wider than this and it is skipped.
MAX_GAP_SECONDS = 120
# A stop that drops off a bus's list while its ETA was longer than this was
# not passed; the bus left the feed.
PASS_MAX_ETA_SECONDS = 240
# A bus cannot be back at a stop this soon, so anything that looks like it is
# the same visit (dwelling, flags flickering) and is ignored.
REVISIT_SECONDS = 600
# Predictions separated from the next by more than this are dropped: across a
# gap that long the bus may have passed the stop unseen.
VISIT_BREAK_SECONDS = 900
# Predictions made longer than this before the arrival are not scored.
MAX_LEAD_SECONDS = 3600
# Only snapshots at least this old are scanned, so late writes still count.
SETTLE_SECONDS = 600
# A route is scanned once at least this much settled time has built up...
WINDOW_MIN_SECONDS = 3600
# ...and at most this much at once, which bounds memory and time per step.
WINDOW_MAX_SECONDS = 3 * 3600
# direction stored when upstream gave none; it matches no pathid.
UNKNOWN_DIRECTION = 255
# Errors are counted in bins this wide and read back as the bin's middle, so a
# percentile is off by at most half of it. Riders are shown whole minutes.
BIN_SECONDS = 10
DAY_SECONDS = 86400


@dataclass(frozen=True)
class Arrival:
    subroute: str
    direction: int
    seq: int
    plate: str
    arrived_at: float
    # (upstream time, EstimateTime, shown) of every prediction for this visit.
    # ``shown`` is what a rider saw: EstimateTime counted down to when this
    # server received it. It picks the band; the error uses the other two.
    predictions: tuple[tuple[int, int, int], ...]


def find_arrivals(rows: Iterable[tuple]) -> list[Arrival]:
    """Arrivals in ``rows`` of (subroute, direction, seq, plate, at, eta, arriving, shown).

    ``at`` is the row's own upstream time, ``eta`` its EstimateTime and
    ``shown`` that ETA counted down to when it reached this server. Rows may
    come from any number of snapshots in any order.
    """
    stops: dict[tuple, dict[int, dict[int, tuple[int, bool, int]]]] = defaultdict(lambda: defaultdict(dict))
    # Per bus and time, the lowest stop sequence it was listed at.
    nearest: dict[tuple, dict[int, int]] = defaultdict(dict)
    for subroute, direction, seq, plate, at, eta, arriving, shown in rows:
        if not plate:
            continue
        track = (subroute, direction, plate)
        seen = stops[track][seq]
        earlier = seen.get(at)
        # Feeds that update per vehicle repeat an unchanged row in later
        # snapshots; it is one observation, first received when freshest.
        if earlier is None or (arriving and not earlier[1]):
            seen[at] = (eta, bool(arriving), shown)
        listed = nearest[track]
        listed[at] = min(listed.get(at, seq), seq)

    arrivals: list[Arrival] = []
    for track, by_seq in stops.items():
        listed = nearest[track]
        times = sorted(listed)
        for seq in sorted(by_seq):
            arrivals.extend(_arrivals_at_stop(track, seq, sorted(by_seq[seq].items()), times, listed))
    return arrivals


def _arrivals_at_stop(
    track: tuple, seq: int, observations: list[tuple[int, tuple[int, bool, int]]],
    times: list[int], nearest: dict[int, int],
) -> list[Arrival]:
    subroute, direction, plate = track
    found: list[Arrival] = []
    pending: list[tuple[int, int, int]] = []
    blocked_until = -math.inf
    previous: tuple[int, int, bool] | None = None

    def close_visit(arrived_at: float | None, blocked_from: float) -> None:
        nonlocal pending, blocked_until
        if arrived_at is not None and pending:
            found.append(Arrival(subroute, direction, seq, plate, arrived_at, tuple(pending)))
        pending = []
        blocked_until = max(blocked_until, blocked_from + REVISIT_SECONDS)

    def went_past(last: tuple[int, int, bool], upto: float) -> bool:
        """Whether the bus was seen beyond the stop right after ``last``; closes the visit if so."""
        at, eta, arriving = last
        index = bisect_right(times, at)
        if index == len(times) or times[index] >= upto:
            return False
        after = times[index]
        if nearest[after] <= seq:
            return False  # still listed short of the stop: a listing hiccup
        timed = not arriving and after - at <= MAX_GAP_SECONDS and eta <= PASS_MAX_ETA_SECONDS
        middle = (at + after) / 2
        close_visit(middle if timed else None, middle if timed else after)
        return True

    for at, (eta, arriving, shown) in observations:
        if previous is not None and not went_past(previous, at) and at - previous[0] > VISIT_BREAK_SECONDS:
            pending = []
        previous = (at, eta, arriving)
        if at < blocked_until:
            continue
        if arriving:
            index = bisect_left(times, at)
            before = times[index - 1] if index > 0 else None
            if before is not None and at - before <= MAX_GAP_SECONDS:
                close_visit((before + at) / 2, (before + at) / 2)
            else:
                close_visit(None, at)
            continue
        if eta > 0:
            pending.append((at, eta, shown))
    if previous is not None and pending:
        went_past(previous, math.inf)
    return found


def band_errors(arrival: Arrival) -> list[tuple[int, int, int]]:
    """(band_min, band_max, mean error) for each band the arrival has predictions in.

    One value per arrival and band however often the bus was predicted: a
    bus seen in every snapshot must not outweigh one seen in a few.
    """
    result = []
    for low, high in BANDS:
        errors = [
            arrival.arrived_at - (at + eta)
            for at, eta, shown in arrival.predictions
            if low <= shown < high and arrival.arrived_at - at <= MAX_LEAD_SECONDS
        ]
        if errors:
            result.append((low, high, _round(fmean(errors))))
    return result


def _round(value: float) -> int:
    return int(math.floor(value + 0.5))


def bin_of(error: int) -> int:
    return error // BIN_SECONDS


def bin_middle(error_bin: int) -> float:
    return error_bin * BIN_SECONDS + BIN_SECONDS / 2


def percentile(counts: list[tuple[float, int]], fraction: float) -> float:
    """Linear interpolation between closest ranks of (value, how many) pairs sorted by value."""
    total = sum(count for _, count in counts)
    position = (total - 1) * fraction
    low = int(position)
    high = min(low + 1, total - 1)
    low_value, high_value = _value_at(counts, low), _value_at(counts, high)
    return low_value + (high_value - low_value) * (position - low)


def _value_at(counts: list[tuple[float, int]], rank: int) -> float:
    seen = 0
    for value, count in counts:
        seen += count
        if rank < seen:
            return value
    raise IndexError(rank)


def summarise(bins: Iterable[tuple], days: Iterable[tuple]) -> list[dict[str, Any]]:
    """Paths for the endpoint.

    ``bins`` holds (direction, band_min, band_max, error_bin, arrivals) and
    ``days`` (direction, arrivals), each already summed over the window.
    """
    by_band: dict[tuple[int, int, int], list[tuple[float, int]]] = defaultdict(list)
    for direction, low, high, error_bin, count in bins:
        by_band[(direction, low, high)].append((bin_middle(error_bin), count))
    arrivals = dict(days)
    paths = []
    for direction in sorted(arrivals):
        bands = []
        for (band_direction, low, high), counts in sorted(by_band.items()):
            if band_direction != direction:
                continue
            counts.sort()
            bands.append({
                "min_seconds": low,
                "max_seconds": high,
                "arrivals": sum(count for _, count in counts),
                "p10": _round(percentile(counts, 0.1)),
                "p50": _round(percentile(counts, 0.5)),
                "p90": _round(percentile(counts, 0.9)),
            })
        paths.append({"pathid": direction, "arrivals": arrivals[direction], "bands": bands})
    return paths


# -- building, on the observation writer's thread ---------------------------
def take_lease(connection: sqlite3.Connection, *, owner: str, now: int, seconds: int) -> bool:
    """One builder at a time across workers; a dead owner's lease simply runs out."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        held = connection.execute("SELECT owner, expires_at FROM eta_accuracy_lease WHERE id = 1").fetchone()
        if held is not None and held[0] != owner and held[1] > now:
            connection.execute("ROLLBACK")
            return False
        connection.execute(
            "INSERT OR REPLACE INTO eta_accuracy_lease (id, owner, expires_at) VALUES (1, ?, ?)",
            (owner, now + seconds),
        )
        connection.execute("COMMIT")
        return True
    except BaseException:
        connection.execute("ROLLBACK")
        raise


def discover_routes(connection: sqlite3.Connection, *, source: str, after: int) -> int:
    """Start progress for routes with snapshots newer than ``after``; returns the newest time seen."""
    found = connection.execute(
        "SELECT city, routeid, MIN(src_update_at), MAX(src_update_at) FROM eta_snapshots"
        " WHERE source = ? AND src_update_at > ? GROUP BY city, routeid",
        (source, after),
    ).fetchall()
    if found:
        with connection:
            connection.executemany(
                "INSERT OR IGNORE INTO eta_accuracy_progress (city, routeid, scanned_until) VALUES (?, ?, ?)",
                [(city, routeid, first - 1) for city, routeid, first, _ in found],
            )
    return max([after, *(last for *_, last in found)])


def due_routes(connection: sqlite3.Connection, *, now: int) -> list[tuple[str, str, int]]:
    return connection.execute(
        "SELECT city, routeid, scanned_until FROM eta_accuracy_progress"
        " WHERE scanned_until <= ? ORDER BY scanned_until, city, routeid",
        (now - SETTLE_SECONDS - WINDOW_MIN_SECONDS,),
    ).fetchall()


def build_window(
    connection: sqlite3.Connection, *, source: str, city: str, routeid: str, start: int, now: int,
) -> dict[str, int]:
    """Count the arrivals in (start, end] for one route and move its progress to ``end``.

    Computed outside any transaction; added only if the route's progress is
    still ``start``, so two builders racing on one window count it once.
    """
    nothing = {"windows": 0, "arrivals": 0, "samples": 0}
    first = connection.execute(
        "SELECT MIN(src_update_at) FROM eta_snapshots"
        " WHERE city = ? AND routeid = ? AND source = ? AND src_update_at > ?",
        (city, routeid, source, start),
    ).fetchone()[0]
    if first is None:
        return nothing
    end = min(first + WINDOW_MAX_SECONDS, now - SETTLE_SECONDS)
    if end - start < WINDOW_MIN_SECONDS:
        return nothing

    rows = connection.execute(
        "SELECT p.subroute_uid, p.direction, p.stop_seq, p.plate, s.src_update_at - COALESCE(p.src_age, 0),"
        " p.eta_seconds, p.vehicle_stop_status, s.observed_at"
        " FROM eta_snapshots s JOIN eta_predictions p ON p.snapshot_id = s.snapshot_id"
        " WHERE s.city = ? AND s.routeid = ? AND s.source = ? AND s.src_update_at BETWEEN ? AND ?"
        # A truncated snapshot may be missing the very rows that say a bus
        # is still on its way; read as "gone" they would fake arrivals.
        " AND s.truncated = 0 AND p.plate IS NOT NULL",
        (city, routeid, source, start - MAX_LEAD_SECONDS - MAX_GAP_SECONDS, end + MAX_GAP_SECONDS),
    ).fetchall()
    observations = (
        (subroute, direction, seq, plate, at, eta, status == ARRIVING_VEHICLE_STOP_STATUS,
         eta - max(0, received - at))
        for subroute, direction, seq, plate, at, eta, status, received in rows
    )
    bins: Counter[tuple[int, int, int, int, int]] = Counter()
    days: Counter[tuple[int, int]] = Counter()
    for arrival in find_arrivals(observations):
        arrived_at = int(arrival.arrived_at)
        if not start < arrived_at <= end:
            continue  # another window's, or seen here without what came before it
        scored = band_errors(arrival)
        if not scored:
            continue
        day = arrived_at // DAY_SECONDS
        days[(arrival.direction, day)] += 1
        for low, high, error in scored:
            bins[(arrival.direction, day, low, high, bin_of(error))] += 1

    connection.execute("BEGIN IMMEDIATE")
    try:
        current = connection.execute(
            "SELECT scanned_until FROM eta_accuracy_progress WHERE city = ? AND routeid = ?", (city, routeid),
        ).fetchone()
        if current is None or current[0] != start:
            connection.execute("ROLLBACK")
            return nothing
        connection.executemany(
            "INSERT INTO eta_accuracy_bins (routeid, city, direction, day, band_min, band_max, error_bin, arrivals)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT (routeid, city, direction, day, band_min, error_bin)"
            " DO UPDATE SET arrivals = arrivals + excluded.arrivals",
            [(routeid, city, *key, count) for key, count in bins.items()],
        )
        connection.executemany(
            "INSERT INTO eta_accuracy_days (routeid, city, direction, day, arrivals) VALUES (?, ?, ?, ?, ?)"
            " ON CONFLICT (routeid, city, direction, day) DO UPDATE SET arrivals = arrivals + excluded.arrivals",
            [(routeid, city, *key, count) for key, count in days.items()],
        )
        connection.execute(
            "UPDATE eta_accuracy_progress SET scanned_until = ? WHERE city = ? AND routeid = ?",
            (end, city, routeid),
        )
        connection.execute("COMMIT")
    except BaseException:
        connection.execute("ROLLBACK")
        raise
    return {"windows": 1, "arrivals": sum(days.values()), "samples": sum(bins.values())}


def expire_accuracy(connection: sqlite3.Connection, cutoff: int) -> None:
    """Drop whole days older than ``cutoff``, and progress of routes not seen since."""
    day = cutoff // DAY_SECONDS
    with connection:
        connection.execute("DELETE FROM eta_accuracy_bins WHERE day < ?", (day,))
        connection.execute("DELETE FROM eta_accuracy_days WHERE day < ?", (day,))
        connection.execute("DELETE FROM eta_accuracy_progress WHERE scanned_until < ?", (cutoff,))


# -- reading, for the endpoint ----------------------------------------------
def load_route_accuracy(
    db_path: Path, *, city: str, routeid: str, now: int, window_seconds: float,
) -> dict[str, Any]:
    """The endpoint's answer for one route. Opens the file read-only and never creates it.

    Counts whole days, so the window reaches back up to a day further than
    ``window_seconds``.
    """
    result: dict[str, Any] = {
        "routeid": routeid,
        "generated_at": now,
        "window_days": max(1, round(window_seconds / DAY_SECONDS)),
        "paths": [],
    }
    if not db_path.exists():
        return result  # nothing collected yet, or the file was just set aside
    where = " WHERE routeid = ? AND city = ? AND day >= ? AND direction != ?"
    args = (routeid, city, (now - int(window_seconds)) // DAY_SECONDS, UNKNOWN_DIRECTION)
    uri = "file:" + quote(db_path.as_posix(), safe="/:") + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=2.0)
    try:
        connection.execute("BEGIN")  # both reads see the same moment
        bins = connection.execute(
            "SELECT direction, band_min, band_max, error_bin, SUM(arrivals) FROM eta_accuracy_bins"
            + where + " GROUP BY direction, band_min, band_max, error_bin",
            args,
        ).fetchall()
        days = connection.execute(
            "SELECT direction, SUM(arrivals) FROM eta_accuracy_days" + where + " GROUP BY direction", args,
        ).fetchall()
    finally:
        connection.close()
    result["paths"] = summarise(bins, days)
    return result


