"""Primary side of static-database replication: consistent snapshot generations.

A *generation* is an immutable set of SQLite files -- the main database, the
download database and every per-city download database -- copied with the
SQLite online backup API (which includes committed-but-uncheckpointed WAL
content; live files are never copied byte-wise) and verified against the
versions recorded in ``database_versions``.

Each backup is only a staging copy: the backup API copies every page,
including free pages that may still hold rows of tables dropped earlier --
notably account data that old deployments kept in ``bus.db`` and the startup
migration moved to ``app.db`` (``secure_delete`` is off by default). Before
anything is hashed or published, every table/view/trigger that the file's
static schema does not define is dropped from the staging copy, and the file
is rebuilt with ``VACUUM INTO`` so it holds live allowlisted content only.

Layout under ``<CLUSTER_DATA_DIR>/snapshots``::

    current.json              {"generation": ..., "previous": ...}
    <generation>/manifest.json
    <generation>/bus.db                     (main)
    <generation>/downloads/bus.db           (download)
    <generation>/downloads/<city>.db        (cities)

The generation id includes both published versions and the server-only
route aliases. Changing an alias updates replicas without forcing mobile
clients to download unchanged files. Replicas never compute or bump versions.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from app.db import (
    CITY_SCHEMA_SQL,
    CITY_VERSION_TABLES,
    DOWNLOAD_SCHEMA_SQL,
    DOWNLOAD_VERSION_TABLES,
    MAIN_SCHEMA_SQL,
    MAIN_VERSION_TABLES,
    get_readonly_connection,
    hash_tables,
)
from app.logging_utils import get_logger

LOGGER = get_logger("cluster.snapshots")

# 2: files are sanitized (allowlisted schema only, rebuilt by VACUUM INTO).
# Format-1 generations may carry free pages with legacy account data; they are
# never loaded, reused, kept as "previous" or served, and are garbage-collected.
MANIFEST_FORMAT = 2
GENERATION_PATTERN = re.compile(r"^[0-9a-f]{24}$")
# Logical database names: "main", "download" or a city name.
NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
FILE_PATTERN = re.compile(r"^(?:bus\.db|downloads/[A-Za-z][A-Za-z0-9_-]{0,63}\.db)$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_ALIAS_TABLES = ("route_uids", "route_subroutes")
_HASH_CHUNK = 1024 * 1024


class SnapshotError(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(_HASH_CHUNK)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def read_published_versions(main_db_path: Path) -> dict[str, dict[str, Any]]:
    with get_readonly_connection(main_db_path) as connection:
        rows = connection.execute(
            "SELECT name, version, content_hash, updated_at FROM database_versions"
        ).fetchall()
    return {
        row["name"]: {
            "version": int(row["version"]),
            "content_hash": row["content_hash"],
            "updated_at": int(row["updated_at"]),
        }
        for row in rows
    }


def generation_id(entries: list[tuple[str, int, str]], alias_hash: str) -> str:
    # The format is part of the id, so a layout change always yields a new
    # generation that replicas download, never a reused directory.
    canonical = json.dumps([MANIFEST_FORMAT, sorted(entries), alias_hash], separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def manifest_etag(manifest: dict[str, Any]) -> str:
    """Always compute a validator from the exact manifest being served."""
    return f'"{manifest["generation"]}"'


def atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    with temp.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp, path)


def read_json(path: Path) -> dict[str, Any] | None:
    try:
        with path.open("r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def validate_snapshot_manifest(payload: Any) -> dict[str, Any]:
    """One wire and disk contract for publisher, replica and restart fallback."""
    if not isinstance(payload, dict):
        raise SnapshotError("invalid_manifest", "manifest is not an object")
    version = payload.get("format")
    if type(version) is not int or version != MANIFEST_FORMAT:
        raise SnapshotError("invalid_manifest", "unsupported snapshot format")
    generation = payload.get("generation")
    if not isinstance(generation, str) or not GENERATION_PATTERN.fullmatch(generation):
        raise SnapshotError("invalid_manifest", "invalid generation id")
    files = payload.get("files")
    if not isinstance(files, list) or not files:
        raise SnapshotError("invalid_manifest", "manifest lists no files")
    seen_names: set[str] = set()
    seen_files: set[str] = set()
    for item in files:
        if not isinstance(item, dict):
            raise SnapshotError("invalid_manifest", "invalid file entry")
        name = item.get("name")
        relative = item.get("file")
        if not isinstance(name, str) or not NAME_PATTERN.fullmatch(name):
            raise SnapshotError("invalid_manifest", "invalid database name")
        # FILE_PATTERN admits only bus.db and downloads/<name>.db: no "..",
        # no absolute paths, no separators beyond the one fixed directory.
        if not isinstance(relative, str) or not FILE_PATTERN.fullmatch(relative):
            raise SnapshotError("invalid_manifest", "invalid file path")
        if (name == "main") != (relative == "bus.db"):
            raise SnapshotError("invalid_manifest", "main database must be bus.db")
        if name not in ("main", "download") and relative != f"downloads/{name}.db":
            raise SnapshotError("invalid_manifest", "city database filename does not match name")
        if not isinstance(item.get("sha256"), str) or not _SHA256_PATTERN.fullmatch(item["sha256"]):
            raise SnapshotError("invalid_manifest", "invalid sha256")
        for key in ("size", "version", "updated_at"):
            if not isinstance(item.get(key), int) or isinstance(item.get(key), bool) or item[key] < 0:
                raise SnapshotError("invalid_manifest", f"invalid {key}")
        if not isinstance(item.get("content_hash"), str):
            raise SnapshotError("invalid_manifest", "invalid content_hash")
        if name in seen_names or relative.lower() in seen_files:
            raise SnapshotError("invalid_manifest", "duplicate entry")
        seen_names.add(name)
        seen_files.add(relative.lower())
    if not {"main", "download"} <= seen_names:
        raise SnapshotError("invalid_manifest", "missing main or download database")
    return payload


def read_generation_manifest(root: Path, generation: str | None) -> dict[str, Any] | None:
    """Never follow unchecked identifiers or trust an old on-disk manifest."""
    if not isinstance(generation, str) or not GENERATION_PATTERN.fullmatch(generation):
        return None
    try:
        manifest = validate_snapshot_manifest(read_json(root / generation / "manifest.json"))
    except SnapshotError:
        return None
    return manifest if manifest["generation"] == generation else None


def backup_database(source: Path, target: Path) -> None:
    """Copy one database through the SQLite online backup API.

    The copy is a single read transaction on the source, so it is a consistent
    point-in-time image including WAL content; concurrent writers are not
    blocked (WAL mode) and the source file is never read byte-wise.
    """
    target.parent.mkdir(parents=True, exist_ok=True)
    with get_readonly_connection(source) as src:
        dst = sqlite3.connect(target)
        try:
            src.backup(dst)
            dst.commit()
        finally:
            dst.close()
    for suffix in ("-wal", "-shm"):
        sidecar = target.with_name(target.name + suffix)
        if sidecar.exists():  # pragma: no cover - backup leaves none behind
            raise SnapshotError("backup_sidecar", f"unexpected {sidecar.name} after backup")


def _schema_objects(schema_sql: str) -> frozenset[str]:
    connection = sqlite3.connect(":memory:")
    try:
        connection.executescript(schema_sql)
        return frozenset(
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'view', 'trigger')"
            )
        )
    finally:
        connection.close()


# What each published file may contain: exactly the objects its static schema
# creates. New static tables added to the schema are published automatically;
# anything else found in a staging copy is dropped.
PUBLISHABLE_OBJECTS = {
    "main": _schema_objects(MAIN_SCHEMA_SQL),
    "download": _schema_objects(DOWNLOAD_SCHEMA_SQL),
    "city": _schema_objects(CITY_SCHEMA_SQL),
}


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def sanitize_database(staging: Path, target: Path, allowed: frozenset[str]) -> list[str]:
    """Rebuild ``staging`` into ``target`` with only ``allowed`` objects.

    Drops every table, view and trigger not in ``allowed`` from the staging
    copy (never the live database), then ``VACUUM INTO`` writes a fresh file
    from the remaining live content -- no free pages, so nothing dropped or
    deleted earlier survives in the bytes. The staging file is removed.
    Returns the dropped object names (for logging; never their content).
    """
    dropped: list[str] = []
    connection = sqlite3.connect(staging, isolation_level=None)
    try:
        connection.execute("PRAGMA foreign_keys = OFF")
        objects = connection.execute(
            "SELECT type, name FROM sqlite_master WHERE type IN ('view', 'trigger', 'table')"
            " ORDER BY CASE type WHEN 'table' THEN 1 ELSE 0 END"
        ).fetchall()
        for kind, name in objects:
            if name in allowed or name.startswith("sqlite_"):
                continue
            connection.execute(f"DROP {kind.upper()} IF EXISTS {_quote_identifier(name)}")
            dropped.append(name)
        connection.execute("VACUUM INTO ?", (str(target),))
    finally:
        connection.close()
    for suffix in ("", "-wal", "-shm", "-journal"):
        Path(str(staging) + suffix).unlink(missing_ok=True)

    check = sqlite3.connect(f"file:{target.as_posix()}?mode=ro", uri=True)
    try:
        names = {
            row[0]
            for row in check.execute(
                "SELECT name FROM sqlite_master WHERE type IN ('view', 'trigger', 'table')"
            )
            if not row[0].startswith("sqlite_")
        }
        free_pages = check.execute("PRAGMA freelist_count").fetchone()[0]
    finally:
        check.close()
    if names - allowed or free_pages:
        raise SnapshotError("sanitize_failed", f"{target.name} not reduced to its static schema")
    return dropped


class SnapshotPublisher:
    """Builds and publishes generations. Not thread-safe by design: it runs on
    the primary's single scheduler thread, which also runs every static sync,
    so a build can never interleave with a sync."""

    def __init__(
        self,
        settings,
        snapshots_dir: Path,
        *,
        node_id: str,
        exact_reconcile: Callable[[], None] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._settings = settings
        self._dir = Path(snapshots_dir)
        self._node_id = node_id
        self._exact_reconcile = exact_reconcile
        self._clock = clock
        self._lock = threading.Lock()
        self._manifest: dict[str, Any] | None = None
        self.last_error: str | None = None
        self.last_built_at: float | None = None
        self._load_current()

    # -- published state (read from request threads) -------------------------
    @property
    def manifest(self) -> dict[str, Any] | None:
        return self._manifest

    @property
    def current_generation(self) -> str | None:
        manifest = self._manifest
        return manifest["generation"] if manifest else None

    def generation_file(self, generation: str, relative: str) -> Path | None:
        """Resolve a published file; only current and previous generations."""
        if not GENERATION_PATTERN.fullmatch(generation) or not FILE_PATTERN.fullmatch(relative):
            return None
        pointer = read_json(self._dir / "current.json") or {}
        if generation not in (pointer.get("generation"), pointer.get("previous")):
            return None
        manifest = read_generation_manifest(self._dir, generation)
        if not manifest or relative not in {item["file"] for item in manifest["files"]}:
            return None
        path = self._dir / generation / relative
        return path if path.is_file() else None

    def _load_current(self) -> None:
        pointer = read_json(self._dir / "current.json") or {}
        self._manifest = read_generation_manifest(self._dir, pointer.get("generation"))

    # -- building --------------------------------------------------------------
    def _targets(self, versions: dict[str, dict[str, Any]]):
        settings = self._settings
        # Wire paths are independent of the operator's local filenames.
        targets = [
            ("main", Path(settings.db_path), "bus.db", MAIN_VERSION_TABLES),
            ("download", Path(settings.download_db_path), "downloads/bus.db", DOWNLOAD_VERSION_TABLES),
        ]
        required = set(settings.tdx_cities)
        for name in sorted(required | (versions.keys() - {"main", "download"})):
            if not NAME_PATTERN.fullmatch(name) or name.lower() in ("main", "download", "bus"):
                if name in required:
                    raise SnapshotError("invalid_city", "invalid or reserved city name")
                continue
            city_path = Path(settings.city_db_path(name))
            if name in required or city_path.is_file():
                targets.append((name, city_path, f"downloads/{name}.db", CITY_VERSION_TABLES))
        # A transient missing file/version must not shrink a generation. Check
        # before reusing a cached build, and before SQLite can open any file.
        seen = set()
        for name, path, relative, _ in targets:
            if name not in versions or not path.is_file():
                raise SnapshotError("incomplete_snapshot", f"missing file or version for {name}")
            if relative.lower() in seen:
                raise SnapshotError("invalid_city", "duplicate snapshot file")
            seen.add(relative.lower())
        return targets

    def ensure_current(self) -> str | None:
        """Publish a generation matching the current versions; build if needed.

        Returns the published generation id (or None when there is nothing to
        publish yet). Errors are recorded in ``last_error`` and re-raised.
        """
        with self._lock:
            try:
                result = self._ensure_current(allow_reconcile=True)
                self.last_error = None
                return result
            except SnapshotError as exc:
                self.last_error = exc.code
                raise
            except Exception:
                self.last_error = "build_failed"
                raise

    def _ensure_current(self, *, allow_reconcile: bool) -> str | None:
        main_path = Path(self._settings.db_path)
        if not main_path.exists():
            return None
        versions = read_published_versions(main_path)
        if "main" not in versions:
            return None
        targets = self._targets(versions)
        entries = [(name, versions[name]["version"], versions[name]["content_hash"]) for name, *_ in targets]
        alias_hash = hash_tables(main_path, _ALIAS_TABLES)
        generation = generation_id(entries, alias_hash)
        if self.current_generation == generation:
            return generation

        existing = read_generation_manifest(self._dir, generation)
        if existing:
            self._activate(generation, existing)
            return generation

        try:
            manifest = self._build(generation, versions, targets, alias_hash)
        except SnapshotError as exc:
            if exc.code == "content_mismatch" and allow_reconcile and self._exact_reconcile:
                # The stored hash was stale (versions were trusted from file
                # fingerprints). Re-hash exactly -- which bumps the version if
                # the data really changed -- and build once more.
                LOGGER.warning("snapshot verification mismatch; running exact version reconcile")
                self._exact_reconcile()
                return self._ensure_current(allow_reconcile=False)
            raise
        self._activate(generation, manifest)
        return generation

    def _build(self, generation, versions, targets, alias_hash) -> dict[str, Any]:
        started = time.perf_counter()
        self._dir.mkdir(parents=True, exist_ok=True)
        build_dir = self._dir / f".build-{generation}-{uuid.uuid4().hex[:8]}"
        build_dir.mkdir()
        try:
            for name, source, relative, _tables in targets:
                final = build_dir / relative
                staging = final.with_name(final.name + ".staging")
                backup_database(source, staging)
                kind = name if name in ("main", "download") else "city"
                dropped = sanitize_database(staging, final, PUBLISHABLE_OBJECTS[kind])
                if dropped:
                    LOGGER.warning(
                        "snapshot excluded non-static objects file=%s objects=%s",
                        relative,
                        ",".join(sorted(dropped)),
                    )

            # The copied main database carries the authoritative versions.
            if hash_tables(build_dir / "bus.db", _ALIAS_TABLES) != alias_hash:
                raise SnapshotError("aliases_changed", "route aliases changed during snapshot")
            copied_versions = read_published_versions(build_dir / "bus.db")
            for name, *_ in targets:
                expected = versions[name]
                got = copied_versions.get(name)
                if not got or got["version"] != expected["version"] or got["content_hash"] != expected["content_hash"]:
                    raise SnapshotError(
                        "versions_changed", f"database_versions changed during snapshot ({name})"
                    )

            files = []
            for name, _source, relative, tables in targets:
                path = build_dir / relative
                content_hash = hash_tables(path, tables)
                if content_hash != versions[name]["content_hash"]:
                    raise SnapshotError(
                        "content_mismatch", f"content hash of {name} does not match its version"
                    )
                files.append(
                    {
                        "name": name,
                        "file": relative,
                        "version": versions[name]["version"],
                        "content_hash": versions[name]["content_hash"],
                        "updated_at": versions[name]["updated_at"],
                        "sha256": sha256_file(path),
                        "size": path.stat().st_size,
                    }
                )

            manifest = {
                "format": MANIFEST_FORMAT,
                "generation": generation,
                "created_at": int(self._clock()),
                "primary_node_id": self._node_id,
                "files": files,
            }
            validate_snapshot_manifest(manifest)
            atomic_write_json(build_dir / "manifest.json", manifest)
            final_dir = self._dir / generation
            if final_dir.exists():
                shutil.rmtree(final_dir)
            os.replace(build_dir, final_dir)
        except BaseException:
            shutil.rmtree(build_dir, ignore_errors=True)
            raise
        self.last_built_at = self._clock()
        LOGGER.info(
            "static snapshot built generation=%s files=%d duration_s=%.1f",
            generation,
            len(files),
            time.perf_counter() - started,
        )
        return manifest

    def _activate(self, generation: str, manifest: dict[str, Any]) -> None:
        pointer = read_json(self._dir / "current.json") or {}
        previous = pointer.get("generation")
        if previous == generation:
            previous = pointer.get("previous")
        if previous and not read_generation_manifest(self._dir, previous):
            previous = None  # an unsanitized generation is never kept as fallback
        atomic_write_json(
            self._dir / "current.json",
            {"generation": generation, "previous": previous, "published_at": int(self._clock())},
        )
        self._manifest = manifest
        LOGGER.info("static snapshot published generation=%s previous=%s", generation, previous)
        self._collect_garbage({generation, previous})

    def _collect_garbage(self, keep: set[str | None]) -> None:
        for child in self._dir.iterdir():
            if not child.is_dir() or child.name in keep:
                continue
            if child.name.startswith(".build-") or GENERATION_PATTERN.fullmatch(child.name):
                shutil.rmtree(child, ignore_errors=True)
