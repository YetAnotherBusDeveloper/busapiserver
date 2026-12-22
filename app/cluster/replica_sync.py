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
delta, fetch state by newest ``last_checked_at``. The new main DB journals
the baseline in the copy transaction and drops it in the replay transaction,
so restart can finish an interrupted handoff exactly once, even offline.
"""

from __future__ import annotations

import hashlib
import os
import random
import shutil
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Any

import httpx

from app.cluster.config import ClusterConfig
from app.cluster.snapshots import (
    GENERATION_PATTERN,
    SnapshotError,
    atomic_write_json,
    manifest_etag,
    read_generation_manifest,
    read_json,
    validate_snapshot_manifest,
)
from app.db import init_db, update_db_path_overrides
from app.logging_utils import get_logger
from app.route_aliases import reset_route_alias_cache

LOGGER = get_logger("cluster.replica_sync")

_DOWNLOAD_CHUNK = 1024 * 1024
_DISK_HEADROOM_BYTES = 64 * 1024 * 1024


class SyncError(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def validate_manifest(payload: Any) -> dict[str, Any]:
    try:
        return validate_snapshot_manifest(payload)
    except SnapshotError as exc:
        raise SyncError(exc.code, str(exc)) from exc


class GenerationStore:
    """Generation directories plus the active/previous pointer."""

    def __init__(self, settings, generations_dir: Path) -> None:
        self._settings = settings
        self.root = Path(generations_dir)
        self._pointer_path = self.root / "active.json"
        self.active: str | None = None
        self.previous: str | None = None
        self.activated_at: float | None = None
        self.delta_due_at: float | None = None
        self._applied_keys: list[str] = []

    def directory(self, generation: str) -> Path:
        return self.root / generation

    def runtime_source(self, generation: str | None) -> Path | None:
        """Use the original single-server file only for the first handoff."""
        path = self.directory(generation) / "bus.db" if generation else Path(self._settings.db_path)
        return path if path.is_file() else None

    def manifest(self, generation: str | None) -> dict[str, Any] | None:
        return read_generation_manifest(self.root, generation)

    def is_complete(self, generation: str | None) -> bool:
        manifest = self.manifest(generation)
        if not generation or not manifest:
            return False
        return all(
            (self.directory(generation) / item["file"]).is_file()
            for item in manifest["files"]
        )

    def local_paths(self, generation: str) -> dict[str, Path]:
        """Map configured database paths of this node to the generation files."""
        manifest = self.manifest(generation)
        if not manifest:
            raise SyncError("invalid_manifest", "cannot activate an invalid generation")
        directory = self.directory(generation)
        settings = self._settings
        mapping: dict[str, Path] = {}
        for item in manifest["files"]:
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
        # Never remap an entire directory: local DBs (notably the analytics
        # spool) may be siblings of the configured download DB.
        files = self.local_paths(generation)
        update_db_path_overrides(files, remove=self._applied_keys)
        self._applied_keys = list(files)
        reset_route_alias_cache()

    def clear_overrides(self) -> None:
        if self._applied_keys:
            update_db_path_overrides(remove=self._applied_keys)
            self._applied_keys.clear()
            reset_route_alias_cache()

    def download_path(self, city: str | None = None) -> Path | None:
        """Serve only published downloads, never main, stale or node-local DBs."""
        generation = self.active
        manifest = self.manifest(generation)
        if not generation or not manifest or city in ("main", "download"):
            return None
        name = "download" if city is None else city
        for item in manifest["files"]:
            if item["name"] == name:
                return self.directory(generation) / item["file"]
        return None

    def load(self) -> str | None:
        """Activate the recorded generation at startup (last-known-good)."""
        pointer = read_json(self._pointer_path) or {}
        generation = pointer.get("generation")
        previous = pointer.get("previous")
        if previous == generation or not self.is_complete(previous):
            previous = None
        if not self.is_complete(generation):
            generation, previous = previous, None
            if generation:
                LOGGER.warning("active generation invalid; fell back to previous %s", generation)
        if (generation, previous) != (pointer.get("generation"), pointer.get("previous")):
            atomic_write_json(
                self._pointer_path, {**pointer, "generation": generation, "previous": previous}
            )
            self.collect_garbage({generation, previous})
        self.active, self.previous = generation, previous
        if generation:
            # No in-flight requests from the previous process remain. Replay
            # before serving, without waiting for a successful primary poll.
            self.delta_due_at = 0
            self.run_pending_delta(time.time())
            self.apply_overrides(generation)
            self.activated_at = time.time()
        else:
            self.clear_overrides()
        return generation

    def activate(self, generation: str) -> None:
        if not self.is_complete(generation):
            raise SyncError("invalid_manifest", "cannot activate an incomplete generation")
        previous = self.active if self.active != generation else self.previous
        if not self.is_complete(previous):
            previous = None
        atomic_write_json(
            self._pointer_path,
            {"generation": generation, "previous": previous, "activated_at": int(time.time())},
        )
        self.apply_overrides(generation)
        self.previous = previous
        self.active = generation
        self.activated_at = time.time()

    def run_pending_delta(self, now: float, *, force: bool = False) -> bool:
        if self.delta_due_at is None or not self.active:
            return False
        if not force and now < self.delta_due_at:
            return False
        target = self.directory(self.active) / "bus.db"
        source = self.runtime_source(self.previous)
        try:
            stats = apply_runtime_delta(source, target, self.previous)
        except sqlite3.Error as exc:
            # Keep the source and retry. Advancing would strand the journal.
            LOGGER.warning("runtime state delta failed: %s", exc)
            self.delta_due_at = now + 30
            return False
        self.delta_due_at = None
        if stats is None:
            return False
        LOGGER.info(
            "runtime state delta applied eta_rows=%d fetch_rows=%d",
            stats["eta_rows"], stats["fetch_rows"],
        )
        self.collect_garbage({self.active, self.previous})
        return True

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


def _connect_plain(path: Path) -> sqlite3.Connection:
    # These are physical generation paths, not paths subject to overrides.
    connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=rw", uri=True, timeout=30)
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def _drop_baseline(db: sqlite3.Connection) -> None:
    db.execute("DROP TABLE IF EXISTS main.replica_eta_baseline")
    db.execute("DROP TABLE IF EXISTS main.replica_fetch_baseline")
    db.execute("DROP TABLE IF EXISTS main.replica_pending_delta")


def merge_runtime_state(
    source_path: Path | None, target_path: Path, *, source_generation: str | None = None,
) -> int:
    """Copy runtime rows and journal their exact baseline before activation.

    Only the target is written. Store a generation ID (NULL for a former
    single-server DB), never a path to be followed on restart.
    """
    with closing(_connect_plain(target_path)) as db, db:
        if source_path is not None:
            db.execute("ATTACH DATABASE ? AS old", (f"{source_path.resolve().as_uri()}?mode=ro",))
        db.execute("BEGIN IMMEDIATE")
        # A previously staged target may have been interrupted before the
        # pointer swap. Its old journal does not describe this activation.
        _drop_baseline(db)
        if source_path is None:
            return 0
        db.execute("CREATE TABLE main.replica_pending_delta (source_generation TEXT)")
        db.execute("INSERT INTO main.replica_pending_delta VALUES (?)", (source_generation,))
        old_tables = {row[0] for row in db.execute("SELECT name FROM old.sqlite_master WHERE type='table'")}
        copied = 0
        if "stop_travel_times" in old_tables:
            db.execute(
                """
                CREATE TABLE main.replica_eta_baseline AS
                SELECT routeid, direction, from_seq, to_seq, avg_seconds, sample_count
                FROM old.stop_travel_times
                WHERE source = 'eta' AND routeid IN (SELECT routeid FROM main.routes)
                """
            )
            copied = db.execute(
                """
                INSERT OR REPLACE INTO main.stop_travel_times
                    (routeid, direction, from_seq, to_seq, avg_seconds, sample_count, source)
                SELECT routeid, direction, from_seq, to_seq, avg_seconds, sample_count, 'eta'
                FROM main.replica_eta_baseline
                """
            ).rowcount
        if "tdx_fetch_state" in old_tables:
            db.execute("DELETE FROM main.tdx_fetch_state WHERE resource_key NOT LIKE 'static:%'")
            db.execute(
                """
                INSERT INTO main.tdx_fetch_state
                    (resource_key, last_modified, last_status, last_checked_at, last_updated_at)
                SELECT resource_key, last_modified, last_status, last_checked_at, last_updated_at
                FROM old.tdx_fetch_state WHERE resource_key NOT LIKE 'static:%'
                """
            )
            db.execute(
                """
                CREATE TABLE main.replica_fetch_baseline AS
                SELECT resource_key, last_checked_at FROM main.tdx_fetch_state
                WHERE resource_key NOT LIKE 'static:%'
                """
            )
        return copied


def apply_runtime_delta(
    source_path: Path | None, target_path: Path, source_generation: str | None,
) -> dict[str, int] | None:
    """Apply late writes and consume the journal in one target transaction."""
    with closing(_connect_plain(target_path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        tables = {row[0] for row in db.execute("SELECT name FROM main.sqlite_master WHERE type='table'")}
        if "replica_pending_delta" not in tables:
            return None
        expected = db.execute("SELECT source_generation FROM main.replica_pending_delta").fetchone()[0]
        if source_path is None or expected != source_generation:
            # The previous generation was lost or rejected, e.g. because its
            # format is obsolete. Never substitute an unrelated local DB.
            LOGGER.warning("runtime delta source no longer available")
            _drop_baseline(db)
            return None
        db.execute("ATTACH DATABASE ? AS old", (f"{source_path.resolve().as_uri()}?mode=ro",))
        stats = {"eta_rows": 0, "fetch_rows": 0}
        if "replica_eta_baseline" in tables:
            # Subtract the copied sum and count, not the two averages. Combine
            # only those extra samples with what the new generation learned.
            stats["eta_rows"] = db.execute(
                """
                INSERT INTO main.stop_travel_times
                    (routeid, direction, from_seq, to_seq, avg_seconds, sample_count, source)
                SELECT o.routeid, o.direction, o.from_seq, o.to_seq,
                       (o.avg_seconds * o.sample_count - COALESCE(b.avg_seconds * b.sample_count, 0))
                           / (o.sample_count - COALESCE(b.sample_count, 0)),
                       o.sample_count - COALESCE(b.sample_count, 0), 'eta'
                FROM old.stop_travel_times AS o
                LEFT JOIN main.replica_eta_baseline AS b USING (routeid, direction, from_seq, to_seq)
                WHERE o.source = 'eta' AND o.sample_count > COALESCE(b.sample_count, 0)
                  AND o.routeid IN (SELECT routeid FROM main.routes)
                ON CONFLICT(routeid, direction, from_seq, to_seq, source) DO UPDATE SET
                    avg_seconds = (avg_seconds * sample_count + excluded.avg_seconds * excluded.sample_count)
                                  / (sample_count + excluded.sample_count),
                    sample_count = sample_count + excluded.sample_count
                """
            ).rowcount
        if "replica_fetch_baseline" in tables:
            stats["fetch_rows"] = db.execute(
                """
                INSERT INTO main.tdx_fetch_state
                    (resource_key, last_modified, last_status, last_checked_at, last_updated_at)
                SELECT o.resource_key, o.last_modified, o.last_status, o.last_checked_at, o.last_updated_at
                FROM old.tdx_fetch_state AS o
                LEFT JOIN main.replica_fetch_baseline AS b USING (resource_key)
                WHERE o.resource_key NOT LIKE 'static:%' AND o.last_checked_at > COALESCE(b.last_checked_at, -1)
                ON CONFLICT(resource_key) DO UPDATE SET
                    last_modified = excluded.last_modified,
                    last_status = excluded.last_status,
                    last_checked_at = excluded.last_checked_at,
                    last_updated_at = excluded.last_updated_at
                WHERE excluded.last_checked_at > tdx_fetch_state.last_checked_at
                """
            ).rowcount
        _drop_baseline(db)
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
        return self.store.run_pending_delta(self._clock(), force=force)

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
            due_at = self.store.delta_due_at
            if due_at is not None:
                delay = min(delay, max(1.0, due_at - self._clock()))
            self._wake.wait(timeout=delay)
            self._wake.clear()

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
        if self.store.delta_due_at is not None:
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
        source = store.runtime_source(store.active)
        copied_eta_rows = merge_runtime_state(source, new_main, source_generation=store.active)
        store.activate(generation)
        self.last_activation_at = self._clock()
        if source is not None:
            store.delta_due_at = self._clock() + self._config.replica_activation_grace
        else:
            store.collect_garbage({store.active, store.previous})
        LOGGER.info(
            "static generation activated generation=%s previous=%s carried_eta_rows=%s",
            generation,
            store.previous,
            copied_eta_rows,
        )
        if self._on_activate is not None:
            self._on_activate(generation)
