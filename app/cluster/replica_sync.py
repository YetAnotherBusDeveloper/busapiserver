"""Replica side of static-database replication.

Pulls the primary's published snapshot generation, verifies it (sha256, size,
``PRAGMA integrity_check``, versions), carries this node's runtime state over,
and activates it without interrupting requests:

* Every generation lives in its own directory under
  ``<CLUSTER_DATA_DIR>/generations``; nothing is ever renamed over a database
  that has open connections or ``-wal``/``-shm`` sidecars.
* Activation is a swap of ``app.db``'s path overrides: connections opened
  afterwards use the new generation while open ones finish on the old one.
* ``active.json`` (written atomically) records the active and the previous
  (last-known-good) generation so a restart resumes without the primary.

Node-local runtime state in the main database
---------------------------------------------
``stop_travel_times`` rows with ``source='eta'`` are travel times this node
learned from realtime ETAs; ``tdx_fetch_state`` rows other than ``static:*``
are this node's realtime fetch bookkeeping. Neither is replicated from the
primary. On activation they are copied from the active generation into the new
one (the local row wins; primary rows only fill gaps, and rows of routes that
no longer exist are dropped with the route, as the foreign key demands). Writes
that land on the old generation between that copy and the switch are applied
afterwards as an exact delta, once in-flight requests have drained
(``REPLICA_ACTIVATION_GRACE``): learned averages are merged by sample-weighted
delta, fetch state by newest ``last_checked_at``.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
import random
import re
import shutil
import sqlite3
import threading
import time
import uuid
from typing import Any, Callable

import httpx

from app.cluster.config import ClusterConfig
from app.cluster.snapshots import (
    FILE_PATTERN,
    GENERATION_PATTERN,
    NAME_PATTERN,
    atomic_write_json,
    manifest_etag,
    read_json,
)
from app.db import init_db, update_db_path_overrides
from app.logging_utils import get_logger
from app.route_aliases import reset_route_alias_cache

LOGGER = get_logger("cluster.replica_sync")

_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_DOWNLOAD_CHUNK = 1024 * 1024
_DISK_HEADROOM_BYTES = 64 * 1024 * 1024
_ETA_KEY = ("routeid", "direction", "from_seq", "to_seq")


class SyncError(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def validate_manifest(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise SyncError("invalid_manifest", "manifest is not an object")
    generation = payload.get("generation")
    if not isinstance(generation, str) or not GENERATION_PATTERN.fullmatch(generation):
        raise SyncError("invalid_manifest", "invalid generation id")
    files = payload.get("files")
    if not isinstance(files, list) or not files:
        raise SyncError("invalid_manifest", "manifest lists no files")
    seen_names: set[str] = set()
    seen_files: set[str] = set()
    for item in files:
        if not isinstance(item, dict):
            raise SyncError("invalid_manifest", "invalid file entry")
        name = item.get("name")
        relative = item.get("file")
        if not isinstance(name, str) or not NAME_PATTERN.fullmatch(name):
            raise SyncError("invalid_manifest", "invalid database name")
        # FILE_PATTERN admits only bus.db and downloads/<name>.db: no "..",
        # no absolute paths, no separators beyond the one fixed directory.
        if not isinstance(relative, str) or not FILE_PATTERN.fullmatch(relative):
            raise SyncError("invalid_manifest", "invalid file path")
        if (name == "main") != (relative == "bus.db"):
            raise SyncError("invalid_manifest", "main database must be bus.db")
        if not isinstance(item.get("sha256"), str) or not _SHA256_PATTERN.fullmatch(item["sha256"]):
            raise SyncError("invalid_manifest", "invalid sha256")
        for key in ("size", "version", "updated_at"):
            if not isinstance(item.get(key), int) or isinstance(item.get(key), bool) or item[key] < 0:
                raise SyncError("invalid_manifest", f"invalid {key}")
        if not isinstance(item.get("content_hash"), str):
            raise SyncError("invalid_manifest", "invalid content_hash")
        if name in seen_names or relative in seen_files:
            raise SyncError("invalid_manifest", "duplicate entry")
        seen_names.add(name)
        seen_files.add(relative)
    if "main" not in seen_names:
        raise SyncError("invalid_manifest", "manifest has no main database")
    return payload


class GenerationStore:
    """Generation directories plus the active/previous pointer."""

    def __init__(self, settings, generations_dir: Path) -> None:
        self._settings = settings
        self.root = Path(generations_dir)
        self._pointer_path = self.root / "active.json"
        self.active: str | None = None
        self.previous: str | None = None
        self.activated_at: float | None = None
        self._applied_keys: list[str] = []

    def directory(self, generation: str) -> Path:
        return self.root / generation

    def manifest(self, generation: str | None) -> dict[str, Any] | None:
        if not generation:
            return None
        return read_json(self.directory(generation) / "manifest.json")

    def is_complete(self, generation: str) -> bool:
        manifest = self.manifest(generation)
        if not manifest or manifest.get("generation") != generation:
            return False
        return all(
            (self.directory(generation) / item["file"]).is_file()
            for item in manifest.get("files", [])
        )

    def local_paths(self, generation: str) -> dict[str, Path]:
        """Map configured database paths of this node to the generation files."""
        manifest = self.manifest(generation) or {}
        directory = self.directory(generation)
        settings = self._settings
        mapping: dict[str, Path] = {}
        for item in manifest.get("files", []):
            name = item["name"]
            source = directory / item["file"]
            if name == "main":
                mapping[str(settings.db_path)] = source
            elif name == "download":
                mapping[str(settings.download_db_path)] = source
            else:
                mapping[str(settings.city_db_path(name))] = source
        return mapping

    def apply_overrides(self, generation: str) -> None:
        directory = self.directory(generation)
        files = self.local_paths(generation)
        # Unknown per-city files resolve inside the generation (and 404 there)
        # instead of falling back to stale local copies.
        directories = {str(Path(self._settings.download_db_path).parent): directory / "downloads"}
        update_db_path_overrides(files, directories, remove=self._applied_keys)
        self._applied_keys = [*files, *directories]
        reset_route_alias_cache()

    def load(self) -> str | None:
        """Activate the recorded generation at startup (last-known-good)."""
        pointer = read_json(self._pointer_path) or {}
        for key in ("generation", "previous"):
            generation = pointer.get(key)
            if isinstance(generation, str) and GENERATION_PATTERN.fullmatch(generation) and self.is_complete(generation):
                self.active = generation
                self.previous = pointer.get("previous") if key == "generation" else None
                self.activated_at = time.time()
                self.apply_overrides(generation)
                if key == "previous":
                    LOGGER.warning("active generation missing; fell back to previous %s", generation)
                return generation
        return None

    def activate(self, generation: str) -> None:
        previous = self.active if self.active != generation else self.previous
        atomic_write_json(
            self._pointer_path,
            {"generation": generation, "previous": previous, "activated_at": int(time.time())},
        )
        self.apply_overrides(generation)
        self.previous = previous
        self.active = generation
        self.activated_at = time.time()

    def collect_garbage(self, keep: set[str | None]) -> None:
        if not self.root.exists():
            return
        for child in self.root.iterdir():
            if not child.is_dir() or child.name in keep:
                continue
            if child.name.startswith(".staging-") or GENERATION_PATTERN.fullmatch(child.name):
                # On Windows a file with open handles cannot be removed; the
                # next pass retries.
                shutil.rmtree(child, ignore_errors=True)


def _main_path(store: GenerationStore, generation: str | None, fallback: Path | None) -> Path | None:
    if generation:
        path = store.directory(generation) / "bus.db"
        if path.is_file():
            return path
    if fallback is not None and Path(fallback).is_file():
        return Path(fallback)
    return None


def _connect_plain(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path, timeout=30)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 30000")
    return connection


def merge_runtime_state(source_path: Path | None, target_path: Path) -> dict[str, Any]:
    """Copy node-local runtime state into a not-yet-active generation.

    Returns the baseline needed for the post-activation delta: the source's
    eta rows and fetch-state stamps as seen in the same read transaction.
    """
    baseline: dict[str, Any] = {"eta": {}, "fetch": {}, "source": str(source_path) if source_path else None}
    if source_path is None:
        return baseline
    target = _connect_plain(target_path)
    try:
        target.execute("PRAGMA foreign_keys = ON")
        target.execute("ATTACH DATABASE ? AS old", (str(source_path),))
        try:
            target.execute("BEGIN IMMEDIATE")
            # Same transaction: the baseline is exactly what was copied.
            old_tables = {
                row[0]
                for row in target.execute("SELECT name FROM old.sqlite_master WHERE type = 'table'")
            }
            if "stop_travel_times" in old_tables:
                for row in target.execute(
                    "SELECT routeid, direction, from_seq, to_seq, avg_seconds, sample_count "
                    "FROM old.stop_travel_times WHERE source = 'eta'"
                ):
                    baseline["eta"][tuple(row[:4])] = (float(row[4]), int(row[5]))
                target.execute(
                    """
                    INSERT OR REPLACE INTO main.stop_travel_times
                        (routeid, direction, from_seq, to_seq, avg_seconds, sample_count, source)
                    SELECT routeid, direction, from_seq, to_seq, avg_seconds, sample_count, 'eta'
                    FROM old.stop_travel_times
                    WHERE source = 'eta'
                      AND routeid IN (SELECT routeid FROM main.routes)
                    """
                )
            if "tdx_fetch_state" in old_tables:
                for row in target.execute(
                    "SELECT resource_key, last_checked_at FROM old.tdx_fetch_state "
                    "WHERE resource_key NOT LIKE 'static:%'"
                ):
                    baseline["fetch"][row[0]] = int(row[1])
                target.execute("DELETE FROM main.tdx_fetch_state WHERE resource_key NOT LIKE 'static:%'")
                target.execute(
                    """
                    INSERT OR REPLACE INTO main.tdx_fetch_state
                        (resource_key, last_modified, last_status, last_checked_at, last_updated_at)
                    SELECT resource_key, last_modified, last_status, last_checked_at, last_updated_at
                    FROM old.tdx_fetch_state
                    WHERE resource_key NOT LIKE 'static:%'
                    """
                )
            target.execute("COMMIT")
        except BaseException:
            if target.in_transaction:
                target.execute("ROLLBACK")
            raise
        finally:
            target.execute("DETACH DATABASE old")
    finally:
        target.close()
    baseline["copied_eta_rows"] = len(baseline["eta"])
    return baseline


def apply_runtime_delta(source_path: Path, target_path: Path, baseline: dict[str, Any]) -> dict[str, int]:
    """Apply runtime writes that reached the old generation after the copy."""
    stats = {"eta_rows": 0, "fetch_rows": 0}
    eta_baseline: dict[tuple, tuple[float, int]] = baseline.get("eta", {})
    fetch_baseline: dict[str, int] = baseline.get("fetch", {})
    source = _connect_plain(source_path)
    try:
        eta_rows = source.execute(
            "SELECT routeid, direction, from_seq, to_seq, avg_seconds, sample_count "
            "FROM stop_travel_times WHERE source = 'eta'"
        ).fetchall()
        fetch_rows = source.execute(
            "SELECT resource_key, last_modified, last_status, last_checked_at, last_updated_at "
            "FROM tdx_fetch_state WHERE resource_key NOT LIKE 'static:%'"
        ).fetchall()
    finally:
        source.close()

    deltas = []
    for row in eta_rows:
        key = tuple(row[:4])
        avg, count = float(row[4]), int(row[5])
        base = eta_baseline.get(key)
        if base is None:
            deltas.append((key, avg * count, count))
            continue
        base_avg, base_count = base
        added = count - base_count
        if added > 0:
            deltas.append((key, avg * count - base_avg * base_count, added))
    fetch_updates = [
        tuple(row)
        for row in fetch_rows
        if int(row["last_checked_at"]) > fetch_baseline.get(row["resource_key"], -1)
    ]
    if not deltas and not fetch_updates:
        return stats

    target = _connect_plain(target_path)
    try:
        target.execute("PRAGMA foreign_keys = ON")
        with target:
            existing_routes = {
                row[0] for row in target.execute("SELECT routeid FROM routes")
            }
            for (routeid, direction, from_seq, to_seq), added_sum, added_count in deltas:
                if routeid not in existing_routes or added_count <= 0:
                    continue
                row = target.execute(
                    "SELECT avg_seconds, sample_count FROM stop_travel_times "
                    "WHERE routeid = ? AND direction = ? AND from_seq = ? AND to_seq = ? AND source = 'eta'",
                    (routeid, direction, from_seq, to_seq),
                ).fetchone()
                if row is None:
                    target.execute(
                        "INSERT INTO stop_travel_times "
                        "(routeid, direction, from_seq, to_seq, avg_seconds, sample_count, source) "
                        "VALUES (?, ?, ?, ?, ?, ?, 'eta')",
                        (routeid, direction, from_seq, to_seq, added_sum / added_count, added_count),
                    )
                else:
                    total = int(row[1]) + added_count
                    merged = (float(row[0]) * int(row[1]) + added_sum) / total
                    target.execute(
                        "UPDATE stop_travel_times SET avg_seconds = ?, sample_count = ? "
                        "WHERE routeid = ? AND direction = ? AND from_seq = ? AND to_seq = ? AND source = 'eta'",
                        (merged, total, routeid, direction, from_seq, to_seq),
                    )
                stats["eta_rows"] += 1
            for resource_key, last_modified, last_status, last_checked_at, last_updated_at in fetch_updates:
                target.execute(
                    """
                    INSERT INTO tdx_fetch_state
                        (resource_key, last_modified, last_status, last_checked_at, last_updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(resource_key) DO UPDATE SET
                        last_modified = excluded.last_modified,
                        last_status = excluded.last_status,
                        last_checked_at = excluded.last_checked_at,
                        last_updated_at = excluded.last_updated_at
                    WHERE excluded.last_checked_at > tdx_fetch_state.last_checked_at
                    """,
                    (resource_key, last_modified, last_status, last_checked_at, last_updated_at),
                )
                stats["fetch_rows"] += 1
    finally:
        target.close()
    return stats


def verify_database(path: Path, mode: str) -> None:
    connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    try:
        pragma = "integrity_check" if mode == "full" else "quick_check"
        rows = connection.execute(f"PRAGMA {pragma}").fetchall()
    except sqlite3.DatabaseError as exc:
        raise SyncError("integrity_check_failed", f"{path.name}: {exc}") from exc
    finally:
        connection.close()
    if [tuple(row) for row in rows] != [("ok",)]:
        raise SyncError("integrity_check_failed", f"{path.name}: integrity check reported problems")


def verify_versions(main_path: Path, manifest: dict[str, Any]) -> None:
    connection = sqlite3.connect(f"{main_path.resolve().as_uri()}?mode=ro", uri=True)
    try:
        rows = connection.execute(
            "SELECT name, version, content_hash FROM database_versions"
        ).fetchall()
    except sqlite3.DatabaseError as exc:
        raise SyncError("version_mismatch", str(exc)) from exc
    finally:
        connection.close()
    published = {row[0]: (int(row[1]), row[2]) for row in rows}
    for item in manifest["files"]:
        if published.get(item["name"]) != (item["version"], item["content_hash"]):
            raise SyncError("version_mismatch", f"database_versions does not match manifest for {item['name']}")


class ReplicaSynchronizer:
    """Background thread keeping this replica on the primary's generation."""

    def __init__(
        self,
        config: ClusterConfig,
        settings,
        client,
        store: GenerationStore,
        *,
        clock: Callable[[], float] = time.time,
        on_activate: Callable[[str], None] | None = None,
    ) -> None:
        self._config = config
        self._settings = settings
        self._client = client
        self.store = store
        self._clock = clock
        self._on_activate = on_activate
        self._run_lock = threading.Lock()
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self._etag: str | None = None
        self._pending_delta: dict[str, Any] | None = None
        self.failures = 0
        self.last_attempt_at: float | None = None
        self.last_success_at: float | None = None
        self.last_activation_at: float | None = None
        self.last_error: str | None = None
        self.last_error_at: float | None = None

    # -- public --------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        return {
            "generation": self.store.active,
            "previous_generation": self.store.previous,
            "last_attempt_at": self.last_attempt_at,
            "last_success_at": self.last_success_at,
            "last_activation_at": self.last_activation_at,
            "last_error": self.last_error,
            "last_error_at": self.last_error_at,
            "consecutive_failures": self.failures,
        }

    def sync_once(self) -> str:
        """One synchronization attempt. Never overlaps with another one.

        Returns "busy", "unchanged", "activated" or "deferred"; raises SyncError.
        """
        if not self._run_lock.acquire(blocking=False):
            return "busy"
        try:
            self.last_attempt_at = self._clock()
            result = self._sync()
            self.failures = 0
            self.last_success_at = self._clock()
            self.last_error = None
            return result
        except SyncError as exc:
            self._record_failure(exc.code, str(exc))
            raise
        except httpx.TimeoutException as exc:
            self._record_failure("timeout", type(exc).__name__)
            raise SyncError("timeout", "primary request timed out") from exc
        except httpx.HTTPError as exc:
            self._record_failure("connect_error", type(exc).__name__)
            raise SyncError("connect_error", "primary unreachable") from exc
        except Exception as exc:
            self._record_failure("internal_error", repr(exc))
            raise SyncError("internal_error", "unexpected sync failure") from exc
        finally:
            self._run_lock.release()

    def run_pending_delta(self, *, force: bool = False) -> bool:
        pending = self._pending_delta
        if pending is None:
            return False
        if not force and self._clock() < pending["due_at"]:
            return False
        source = Path(pending["source"])
        target = Path(pending["target"])
        try:
            if source.is_file() and target.is_file():
                stats = apply_runtime_delta(source, target, pending["baseline"])
                LOGGER.info(
                    "runtime state delta applied eta_rows=%d fetch_rows=%d",
                    stats["eta_rows"],
                    stats["fetch_rows"],
                )
        except sqlite3.Error as exc:
            LOGGER.warning("runtime state delta failed: %s", exc)
            pending["attempts"] = pending.get("attempts", 0) + 1
            if pending["attempts"] < 5:
                pending["due_at"] = self._clock() + 30
                return False
        self._pending_delta = None
        self.store.collect_garbage({self.store.active, self.store.previous})
        return True

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="replica-static-sync", daemon=True)
        self._thread.start()

    def wake(self) -> None:
        self._wake.set()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=30)

    # -- internals -----------------------------------------------------------
    def _record_failure(self, code: str, detail: str) -> None:
        self.failures += 1
        self.last_error = code
        self.last_error_at = self._clock()
        LOGGER.warning(
            "replica static sync failed code=%s attempt=%d detail=%s", code, self.failures, detail
        )

    def next_delay(self) -> float:
        if self.failures:
            ceiling = min(
                self._config.replica_sync_retry_max,
                self._config.replica_sync_retry_base * (2 ** min(self.failures - 1, 16)),
            )
            # Full jitter: replicas recovering together do not stampede.
            return max(1.0, random.uniform(0, ceiling))
        interval = self._config.replica_sync_interval
        return interval * random.uniform(0.9, 1.1)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.sync_once()
            except SyncError:
                pass
            except Exception:  # pragma: no cover - defensive
                LOGGER.exception("replica sync loop crashed")
            delay = self.next_delay()
            pending = self._pending_delta
            if pending is not None:
                delay = min(delay, max(1.0, pending["due_at"] - self._clock()))
            self._wake.wait(timeout=delay)
            self._wake.clear()
            if self._pending_delta is not None:
                try:
                    self.run_pending_delta()
                except Exception:  # pragma: no cover - defensive
                    LOGGER.exception("runtime delta crashed")

    def _sync(self) -> str:
        self.run_pending_delta()
        headers = {}
        if self._etag and self.store.active:
            headers["If-None-Match"] = self._etag
        response = self._client.sync_request("GET", "/internal/v1/static/manifest", headers=headers)
        if response.status_code == 304:
            return "unchanged"
        if response.status_code == 404:
            raise SyncError("manifest_unavailable", "primary has not published a snapshot yet")
        if response.status_code in (401, 403):
            raise SyncError("internal_auth_rejected", "primary rejected the internal token")
        if response.status_code != 200:
            raise SyncError("manifest_unavailable", f"manifest request returned {response.status_code}")
        try:
            manifest = validate_manifest(response.json())
        except ValueError as exc:
            raise SyncError("invalid_manifest", "manifest is not JSON") from exc
        generation = manifest["generation"]
        etag = response.headers.get("etag")
        if etag != manifest_etag(manifest):
            # Older primaries could race publication and tag an old body with
            # a newer generation. Poll unconditionally rather than get stuck.
            etag = None

        if generation == self.store.active:
            self._etag = etag
            return "unchanged"
        if self._pending_delta is not None:
            # Finish carrying over the previous activation's runtime writes first.
            return "deferred"

        active_manifest = self.store.manifest(self.store.active)
        if active_manifest:
            old_versions = {item["name"]: item["version"] for item in active_manifest["files"]}
            regressed = [
                item["name"]
                for item in manifest["files"]
                if item["version"] < old_versions.get(item["name"], 0)
            ]
            if regressed:
                # The primary is authoritative (e.g. restored from backup); follow it.
                LOGGER.warning("primary published lower versions for %s; following", ",".join(regressed))

        if not self.store.is_complete(generation):
            self._download(manifest)
        self._activate(generation)
        self._etag = etag
        return "activated"

    def _download(self, manifest: dict[str, Any]) -> None:
        generation = manifest["generation"]
        root = self.store.root
        root.mkdir(parents=True, exist_ok=True)
        total = sum(item["size"] for item in manifest["files"])
        free = shutil.disk_usage(root).free
        if free < total + _DISK_HEADROOM_BYTES:
            raise SyncError("insufficient_disk_space", f"need {total} bytes, {free} free")

        staging = root / f".staging-{generation}-{uuid.uuid4().hex[:8]}"
        staging.mkdir()
        try:
            for item in manifest["files"]:
                self._download_file(generation, item, staging / item["file"])
            for item in manifest["files"]:
                verify_database(staging / item["file"], self._config.replica_integrity_check)
            verify_versions(staging / "bus.db", manifest)
            # Schema top-up: a replica running newer code than the primary
            # still gets the tables/indexes it expects. Static content is not
            # touched; runtime state is merged in _activate.
            init_db(staging / "bus.db")
            atomic_write_json(staging / "manifest.json", manifest)
            final = self.store.directory(generation)
            if final.exists():
                shutil.rmtree(final)
            os.replace(staging, final)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise

    def _download_file(self, generation: str, item: dict[str, Any], target: Path) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(target.name + ".part")
        hasher = hashlib.sha256()
        size = 0
        url = f"/internal/v1/static/generations/{generation}/{item['file']}"
        client = self._client.get_sync()
        # Byte-exact transfer: sha256 is computed over the file as published.
        headers = {**self._client.internal_headers(), "Accept-Encoding": "identity"}
        timeout = httpx.Timeout(
            max(self._config.primary_request_timeout, 60.0),
            connect=self._config.primary_connect_timeout,
        )
        with client.stream("GET", url, headers=headers, timeout=timeout) as response:
            if response.status_code != 200:
                raise SyncError("download_failed", f"{item['file']}: HTTP {response.status_code}")
            with partial.open("wb") as handle:
                for chunk in response.iter_bytes(_DOWNLOAD_CHUNK):
                    if self._stop.is_set():
                        raise SyncError("stopped", "shutdown during download")
                    size += len(chunk)
                    if size > item["size"]:
                        raise SyncError("size_mismatch", f"{item['file']}: larger than manifest")
                    hasher.update(chunk)
                    handle.write(chunk)
                handle.flush()
                os.fsync(handle.fileno())
        if size != item["size"]:
            raise SyncError("size_mismatch", f"{item['file']}: truncated download")
        if hasher.hexdigest() != item["sha256"]:
            raise SyncError("checksum_mismatch", f"{item['file']}: sha256 mismatch")
        os.replace(partial, target)

    def _activate(self, generation: str) -> None:
        store = self.store
        new_main = store.directory(generation) / "bus.db"
        # Before the first activation, carry over what a former single-server
        # deployment learned in its own bus.db.
        source = _main_path(store, store.active, None if store.active else Path(self._settings.db_path))
        baseline = merge_runtime_state(source, new_main)
        store.activate(generation)
        self.last_activation_at = self._clock()
        if source is not None:
            self._pending_delta = {
                "source": str(source),
                "target": str(new_main),
                "baseline": baseline,
                "due_at": self._clock() + self._config.replica_activation_grace,
            }
        else:
            store.collect_garbage({store.active, store.previous})
        LOGGER.info(
            "static generation activated generation=%s previous=%s carried_eta_rows=%s",
            generation,
            store.previous,
            baseline.get("copied_eta_rows", 0),
        )
        if self._on_activate is not None:
            self._on_activate(generation)
