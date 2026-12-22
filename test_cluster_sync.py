"""Static snapshot publishing (primary) and generation sync (replica)."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from unittest import mock

import httpx

from app.cluster.replica_sync import (
    GenerationStore,
    ReplicaSynchronizer,
    SyncError,
    validate_manifest,
)
from app.cluster.snapshots import (
    SnapshotError,
    SnapshotPublisher,
    backup_database,
    read_published_versions,
)
from app.db import (
    APP_SCHEMA_SQL,
    APP_TABLES,
    DOWNLOAD_VERSION_TABLES,
    MAIN_VERSION_TABLES,
    connect,
    get_connection,
    hash_tables,
    init_app_db,
    migrate_app_tables_from_main,
    resolve_db_path,
    set_db_path_overrides,
)
from app.route_aliases import get_route_alias_index, reset_route_alias_cache
from cluster_test_utils import (
    FakePrimaryClient,
    make_settings,
    publisher_transport,
    replica_config,
    seed_static,
)


class ClusterSyncTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.primary_settings = make_settings(self.root / "primary")
        seed_static(self.primary_settings)
        self.publisher = SnapshotPublisher(
            self.primary_settings, self.root / "primary" / "cluster" / "snapshots", node_id="p1"
        )
        self.replica_settings = make_settings(self.root / "replica")
        self.config = replica_config(self.root / "replica")
        self.clients: list[FakePrimaryClient] = []

    def tearDown(self) -> None:
        set_db_path_overrides(None)
        reset_route_alias_cache()
        for client in self.clients:
            client.close()
        self._tmp.cleanup()

    def make_sync(self, *, mutate=None, store=None) -> ReplicaSynchronizer:
        client = FakePrimaryClient(publisher_transport(self.publisher, mutate=mutate))
        self.clients.append(client)
        store = store or GenerationStore(self.replica_settings, self.config.generations_dir)
        return ReplicaSynchronizer(self.config, self.replica_settings, client, store)

    def replica_version(self, name: str = "main") -> int:
        with get_connection(self.replica_settings.db_path) as connection:
            return connection.execute(
                "SELECT version FROM database_versions WHERE name = ?", (name,)
            ).fetchone()[0]

    def bump_primary(self, routeid: str = "TPE200") -> None:
        seed_static(self.primary_settings, routes=(("TPE100", "Route 100"), (routeid, routeid)))


class SnapshotPublisherTests(ClusterSyncTestCase):
    def test_missing_required_files_or_versions_keep_the_published_generation(self) -> None:
        good = self.publisher.ensure_current()
        self.bump_primary()
        settings = self.primary_settings
        for path in (settings.city_db_path("Taipei"), settings.download_db_path):
            with self.subTest(missing=path.name):
                moved = path.rename(path.with_suffix(".away"))
                try:
                    with self.assertRaises(SnapshotError):
                        self.publisher.ensure_current()
                    self.assertEqual(self.publisher.current_generation, good)
                    self.assertIsNotNone(self.publisher.generation_file(good, "downloads/Taipei.db"))
                    self.assertFalse(path.exists())  # not recreated as an empty DB
                finally:
                    moved.rename(path)
        with get_connection(settings.db_path) as connection, connection:
            connection.execute("DELETE FROM database_versions WHERE name = 'Taipei'")
        with self.assertRaises(SnapshotError):
            self.publisher.ensure_current()
        self.assertEqual(self.publisher.current_generation, good)
        self.bump_primary()
        self.assertNotEqual(self.publisher.ensure_current(), good)
        self.assertIsNone(self.publisher.last_error)

    def test_custom_download_basename_is_not_a_wire_path(self) -> None:
        download = self.primary_settings.download_db_path
        for index, name in enumerate(("bus.v2.db", "123.db", "a" * 65 + ".db", "custom-db.db")):
            with self.subTest(name=name):
                custom = download.with_name(name)
                shutil.copyfile(download, custom)
                publisher = SnapshotPublisher(
                    replace(self.primary_settings, download_db_path=custom),
                    self.root / f"snapshots-{index}", node_id="p1",
                )
                generation = publisher.ensure_current()
                manifest = validate_manifest(publisher.manifest)
                item = next(item for item in manifest["files"] if item["name"] == "download")
                self.assertEqual(item["file"], "downloads/bus.db")
                self.assertTrue(publisher.generation_file(generation, item["file"]).is_file())

    def test_alias_only_changes_reach_replicas_without_bumping_client_versions(self) -> None:
        path = self.primary_settings.db_path
        with get_connection(path) as connection, connection:
            connection.execute("INSERT INTO route_uids VALUES ('OLD', 0, 'TPE100')")
        first = self.publisher.ensure_current()
        sync = self.make_sync()
        sync.sync_once()
        version = self.replica_version()
        old_index = get_route_alias_index(self.replica_settings)
        self.assertEqual(old_index.route_uid_for("TPE100"), "OLD")
        with get_connection(path) as connection, connection:
            connection.execute("UPDATE route_uids SET route_uid = 'NEW'")
        second = self.publisher.ensure_current()
        self.assertNotEqual(first, second)
        self.assertEqual(sync.sync_once(), "activated")
        self.assertEqual(self.replica_version(), version)
        self.assertEqual(get_route_alias_index(self.replica_settings).route_uid_for("TPE100"), "NEW")
        with get_connection(path) as connection, connection:
            connection.execute("INSERT INTO route_subroutes VALUES ('SUB', 'TPE100', 0)")
        third = self.publisher.ensure_current()
        self.assertNotEqual(second, third)
        sync.run_pending_delta(force=True)
        self.assertEqual(sync.sync_once(), "activated")
        self.assertEqual(self.replica_version(), version)
        self.assertEqual(get_route_alias_index(self.replica_settings).canonical("SUB"), "TPE100")

    def test_snapshot_matches_published_versions_and_hashes(self) -> None:
        generation = self.publisher.ensure_current()
        manifest = self.publisher.manifest
        self.assertEqual(manifest["generation"], generation)
        names = {item["name"] for item in manifest["files"]}
        self.assertEqual(names, {"main", "download", "Taipei"})
        versions = read_published_versions(self.primary_settings.db_path)
        for item in manifest["files"]:
            self.assertEqual(item["version"], versions[item["name"]]["version"])
        snapshot_dir = self.root / "primary" / "cluster" / "snapshots" / generation
        self.assertEqual(
            hash_tables(snapshot_dir / "bus.db", MAIN_VERSION_TABLES), versions["main"]["content_hash"]
        )
        # Unchanged versions -> same generation, no rebuild.
        self.assertEqual(self.publisher.ensure_current(), generation)

    def test_snapshot_includes_uncheckpointed_wal_content(self) -> None:
        holder = connect(self.primary_settings.db_path)
        try:
            holder.execute("PRAGMA wal_autocheckpoint = 0")
            holder.execute(
                "INSERT INTO tdx_fetch_state (resource_key, last_status, last_checked_at) VALUES ('realtime_eta:x', 200, 5)"
            )
            holder.commit()
            wal = Path(str(self.primary_settings.db_path) + "-wal")
            self.assertTrue(wal.exists() and wal.stat().st_size > 0)
            generation = self.publisher.ensure_current()
        finally:
            holder.close()
        copy = sqlite3.connect(self.root / "primary" / "cluster" / "snapshots" / generation / "bus.db")
        try:
            row = copy.execute(
                "SELECT last_checked_at FROM tdx_fetch_state WHERE resource_key = 'realtime_eta:x'"
            ).fetchone()
        finally:
            copy.close()
        self.assertEqual(row, (5,))

    def test_stale_content_hash_triggers_exact_reconcile_once(self) -> None:
        with get_connection(self.primary_settings.db_path) as connection:
            connection.execute("UPDATE database_versions SET content_hash = 'stale' WHERE name = 'main'")
            connection.commit()
        calls = []

        def reconcile():
            calls.append(1)
            seed_static(self.primary_settings)  # recomputes the real hash

        publisher = SnapshotPublisher(
            self.primary_settings,
            self.root / "primary" / "cluster" / "snapshots2",
            node_id="p1",
            exact_reconcile=reconcile,
        )
        generation = publisher.ensure_current()
        self.assertEqual(calls, [1])
        self.assertIsNotNone(generation)
        self.assertIsNone(publisher.last_error)

    def test_generation_file_refuses_traversal_and_unpublished(self) -> None:
        generation = self.publisher.ensure_current()
        self.assertIsNotNone(self.publisher.generation_file(generation, "bus.db"))
        for bad in ("../bus.db", "/etc/passwd", "downloads/../../x.db", "manifest.json", "downloads\\bus.db"):
            self.assertIsNone(self.publisher.generation_file(generation, bad), bad)
        self.assertIsNone(self.publisher.generation_file("0" * 24, "bus.db"))


# Synthetic stand-in for private account data; never real data.
LEGACY_MARKER = "synthetic-private-oauth-subject-7f3a9c"


class LegacyAppDataSnapshotTests(ClusterSyncTestCase):
    """Old deployments kept account data in bus.db. Startup moves it to app.db
    and DROPs the tables, but SQLite keeps dropped rows in free pages
    (secure_delete is off by default) and the backup API copies every page --
    so a snapshot must be rebuilt from allowlisted static content only."""

    def _seed_legacy_app_tables(self, *, drop: bool) -> None:
        with get_connection(self.primary_settings.db_path) as connection:
            connection.executescript(APP_SCHEMA_SQL)
            for index in range(300):
                connection.execute(
                    "INSERT INTO accounts (id, role, created_at, updated_at) VALUES (?, 'user', 1, 1)",
                    (index + 1,),
                )
                connection.execute(
                    "INSERT INTO account_oauth_identities (provider, provider_user_id, account_id, email,"
                    " display_name, created_at, updated_at) VALUES ('google', ?, ?, ?, ?, 1, 1)",
                    (f"{LEGACY_MARKER}-{index}", index + 1, f"{LEGACY_MARKER}@example.invalid", LEGACY_MARKER),
                )
            connection.commit()
        if drop:
            init_app_db(self.primary_settings.app_db_path)
            self.assertTrue(
                migrate_app_tables_from_main(self.primary_settings.db_path, self.primary_settings.app_db_path)
            )
            with get_connection(self.primary_settings.db_path) as connection:
                connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                names = {row[0] for row in connection.execute("SELECT name FROM sqlite_master")}
            self.assertFalse(names & set(APP_TABLES))  # gone from the schema...

    def _assert_snapshot_clean(self, generation: str) -> None:
        snapshot_dir = self.root / "primary" / "cluster" / "snapshots" / generation
        for path in snapshot_dir.rglob("*.db"):
            self.assertFalse(LEGACY_MARKER.encode() in path.read_bytes(), f"synthetic legacy data found in {path.name}")
        with closing(sqlite3.connect(snapshot_dir / "bus.db")) as copy:
            names = {row[0] for row in copy.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
            self.assertEqual(copy.execute("PRAGMA freelist_count").fetchone()[0], 0)
            routes = copy.execute("SELECT COUNT(*) FROM routes").fetchone()[0]
        self.assertFalse(names & set(APP_TABLES))
        self.assertTrue(set(MAIN_VERSION_TABLES) <= names)
        self.assertEqual(routes, 1)
        versions = read_published_versions(self.primary_settings.db_path)
        self.assertEqual(
            hash_tables(snapshot_dir / "bus.db", MAIN_VERSION_TABLES), versions["main"]["content_hash"]
        )

    def test_snapshot_does_not_carry_dropped_legacy_account_rows(self) -> None:
        self._seed_legacy_app_tables(drop=True)
        # ...but still in the bytes a plain backup copies (the reported leak).
        plain = self.root / "plain-backup.db"
        backup_database(Path(self.primary_settings.db_path), plain)
        if LEGACY_MARKER.encode() not in plain.read_bytes():
            self.skipTest("this SQLite build erases dropped pages (secure_delete compiled on)")
        self._assert_snapshot_clean(self.publisher.ensure_current())

    def test_snapshot_drops_non_static_tables_left_in_bus_db(self) -> None:
        # Migration never ran (or failed): the tables are still live in bus.db.
        self._seed_legacy_app_tables(drop=False)
        self._assert_snapshot_clean(self.publisher.ensure_current())

    def test_generations_built_before_sanitizing_are_never_reused_or_served(self) -> None:
        snapshots = self.root / "primary" / "cluster" / "snapshots"
        built = self.publisher.ensure_current()
        manifest = json.loads((snapshots / built / "manifest.json").read_text(encoding="utf-8"))
        # Recreate what the pre-fix code left behind: a format-1 generation under
        # the old id (no format in the id), published as current.
        entries = [(item["name"], item["version"], item["content_hash"]) for item in manifest["files"]]
        legacy = hashlib.sha256(json.dumps(sorted(entries), separators=(",", ":")).encode()).hexdigest()[:24]
        self.assertNotEqual(legacy, built)
        shutil.copytree(snapshots / built, snapshots / legacy)
        shutil.rmtree(snapshots / built)
        manifest.update(format=1, generation=legacy)
        (snapshots / legacy / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        (snapshots / "current.json").write_text(
            json.dumps({"generation": legacy, "previous": None, "published_at": 1}), encoding="utf-8"
        )

        restarted = SnapshotPublisher(self.primary_settings, snapshots, node_id="p1")
        self.assertIsNone(restarted.manifest)  # not published after a restart
        self.assertIsNone(restarted.generation_file(legacy, "bus.db"))  # nor served
        rebuilt = restarted.ensure_current()
        self.assertNotEqual(rebuilt, legacy)
        self.assertEqual(restarted.manifest["format"], 2)
        pointer = json.loads((snapshots / "current.json").read_text(encoding="utf-8"))
        self.assertEqual(pointer, {**pointer, "generation": rebuilt, "previous": None})  # not kept as fallback
        self.assertFalse((snapshots / legacy).exists())  # garbage-collected
        self.assertIsNone(restarted.generation_file(legacy, "bus.db"))

    def test_same_id_with_old_format_is_rebuilt_not_reused(self) -> None:
        snapshots = self.root / "primary" / "cluster" / "snapshots"
        generation = self.publisher.ensure_current()
        manifest_path = snapshots / generation / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["format"] = 1
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        restarted = SnapshotPublisher(self.primary_settings, snapshots, node_id="p1")
        self.assertIsNone(restarted.manifest)
        self.assertEqual(restarted.ensure_current(), generation)
        self.assertEqual(json.loads(manifest_path.read_text(encoding="utf-8"))["format"], 2)


class ReplicaSyncTests(ClusterSyncTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.publisher.ensure_current()

    def test_mismatched_etag_does_not_pin_an_old_generation(self) -> None:
        sync = self.make_sync()
        self.assertEqual(sync.sync_once(), "activated")
        old = self.publisher.manifest
        self.bump_primary()
        new = self.publisher.ensure_current()
        with mock.patch.object(
            sync._client, "sync_request",
            return_value=httpx.Response(200, json=old, headers={"etag": f'"{new}"'}),
        ):
            self.assertEqual(sync.sync_once(), "unchanged")
        self.assertEqual(sync.sync_once(), "activated")
        self.assertEqual(sync.store.active, new)
        with mock.patch.object(sync._client, "sync_request", wraps=sync._client.sync_request) as request:
            self.assertEqual(sync.sync_once(), "unchanged")
            self.assertEqual(request.call_args.kwargs["headers"]["If-None-Match"], f'"{new}"')

    def test_remote_manifest_requires_the_sanitized_format_before_reuse(self) -> None:
        sync = self.make_sync()
        sync.sync_once()
        active = sync.store.active
        self.bump_primary()
        self.publisher.ensure_current()
        for version in (1, None, "2", True, 2.0, 3):
            payload = dict(self.publisher.manifest)
            if version is None:
                del payload["format"]
            else:
                payload["format"] = version
            with self.subTest(format=version), mock.patch.object(
                sync._client, "sync_request", return_value=httpx.Response(200, json=payload)
            ):
                with self.assertRaises(SyncError) as error:
                    sync.sync_once()
                self.assertEqual(error.exception.code, "invalid_manifest")
                self.assertEqual(sync.store.active, active)
                self.assertFalse(sync.store.directory(payload["generation"]).exists())

    def test_restart_discards_legacy_previous(self) -> None:
        self._assert_restart_ignores_legacy(corrupt_active=False)

    def test_restart_falls_back_when_active_lacks_format(self) -> None:
        self._assert_restart_ignores_legacy(corrupt_active=True)

    def _assert_restart_ignores_legacy(self, *, corrupt_active: bool) -> None:
        sync = self.make_sync()
        sync.sync_once()
        first = sync.store.active
        self.bump_primary()
        self.publisher.ensure_current()
        sync.sync_once()
        sync.run_pending_delta(force=True)
        second = sync.store.active
        pointer = sync.store.root / "active.json"
        bad, good = (second, first) if corrupt_active else (first, second)
        bad_path = sync.store.directory(bad) / "manifest.json"
        manifest = json.loads(bad_path.read_text(encoding="utf-8"))
        if corrupt_active:
            del manifest["format"]
        else:
            manifest["format"] = 1
        bad_path.write_text(json.dumps(manifest), encoding="utf-8")
        set_db_path_overrides(None)
        store = GenerationStore(self.replica_settings, self.config.generations_dir)
        self.assertFalse(store.is_complete(bad))
        self.assertEqual(store.load(), good)
        self.assertIsNone(store.previous)
        self.assertEqual(resolve_db_path(self.replica_settings.db_path), store.directory(good) / "bus.db")
        saved = json.loads(pointer.read_text(encoding="utf-8"))
        self.assertEqual(saved["generation"], good)
        self.assertIsNone(saved["previous"])
        self.assertFalse(store.directory(bad).exists())

    def test_same_id_legacy_cache_is_redownloaded_and_not_served_on_startup(self) -> None:
        sync = self.make_sync()
        sync.sync_once()
        active = sync.store.active
        path = sync.store.directory(active) / "manifest.json"
        payload = {**self.publisher.manifest, "format": 1}
        path.write_text(json.dumps(payload), encoding="utf-8")
        set_db_path_overrides(None)
        restarted = self.make_sync()
        self.assertIsNone(restarted.store.load())
        self.assertIsNone(restarted.store.active)
        self.assertFalse(path.exists())
        path.parent.mkdir()
        path.write_text(json.dumps(payload), encoding="utf-8")
        for item in payload["files"]:
            file = path.parent / item["file"]
            file.parent.mkdir(exist_ok=True)
            file.write_bytes(b"legacy")
        self.assertEqual(restarted.sync_once(), "activated")
        self.assertEqual(restarted.store.active, active)
        self.assertEqual(restarted.store.manifest(active)["format"], 2)
        self.assertGreater(self.replica_version(), 0)

    def test_activation_serves_primary_versions_without_bumping(self) -> None:
        sync = self.make_sync()
        self.assertEqual(sync.sync_once(), "activated")
        primary_versions = read_published_versions(self.primary_settings.db_path)
        replica_versions = read_published_versions(resolve_db_path(self.replica_settings.db_path))
        self.assertEqual(primary_versions, replica_versions)
        self.assertEqual(
            hash_tables(self.replica_settings.download_db_path, DOWNLOAD_VERSION_TABLES),
            primary_versions["download"]["content_hash"],
        )
        self.assertTrue(resolve_db_path(self.replica_settings.city_db_path("Taipei")).is_file())
        # Unknown city downloads never fall back to stale local files.
        self.replica_settings.city_db_path("Nowhere").write_bytes(b"stale")
        self.assertIsNone(sync.store.download_path("Nowhere"))
        self.assertIsNone(sync.store.download_path("main"))
        self.assertEqual(sync.sync_once(), "unchanged")

    def test_new_primary_generation_is_followed(self) -> None:
        sync = self.make_sync()
        sync.sync_once()
        old_generation = sync.store.active
        self.bump_primary()
        self.publisher.ensure_current()
        self.assertEqual(sync.sync_once(), "activated")
        self.assertNotEqual(sync.store.active, old_generation)
        self.assertEqual(sync.store.previous, old_generation)
        self.assertEqual(self.replica_version(), read_published_versions(self.primary_settings.db_path)["main"]["version"])

    def test_corrupted_download_keeps_last_known_good(self) -> None:
        good = self.make_sync()
        good.sync_once()
        active = good.store.active
        self.bump_primary()
        self.publisher.ensure_current()

        def corrupt(relative, body):
            return body[:-1] + bytes([body[-1] ^ 0xFF]) if relative == "bus.db" else body

        bad = self.make_sync(mutate=corrupt, store=good.store)
        with self.assertRaises(SyncError) as caught:
            bad.sync_once()
        self.assertEqual(caught.exception.code, "checksum_mismatch")
        self.assertEqual(good.store.active, active)
        self.assertEqual(bad.last_error, "checksum_mismatch")
        self.assertFalse(any(p.name.startswith(".staging-") for p in good.store.root.iterdir()))
        with get_connection(self.replica_settings.db_path) as connection:
            self.assertEqual(connection.execute("PRAGMA quick_check").fetchone()[0], "ok")

    def test_interrupted_download_is_rejected(self) -> None:
        bad = self.make_sync(mutate=lambda relative, body: body[: len(body) // 2])
        with self.assertRaises(SyncError) as caught:
            bad.sync_once()
        self.assertEqual(caught.exception.code, "size_mismatch")
        self.assertIsNone(bad.store.active)
        self.assertGreater(bad.next_delay(), 0)

    def test_corrupt_database_with_matching_checksum_fails_integrity_check(self) -> None:
        generation = self.publisher.current_generation
        snapshot = self.root / "primary" / "cluster" / "snapshots" / generation / "bus.db"
        data = bytearray(snapshot.read_bytes())
        # Damage a b-tree page (not the header) and re-sign the manifest.
        page_size = int.from_bytes(data[16:18], "big") or 65536
        for offset in range(page_size * 2, min(len(data), page_size * 2 + 64)):
            data[offset] = 0xFF
        snapshot.write_bytes(bytes(data))
        import hashlib

        for item in self.publisher.manifest["files"]:
            if item["file"] == "bus.db":
                item["sha256"] = hashlib.sha256(bytes(data)).hexdigest()
        sync = self.make_sync()
        with self.assertRaises(SyncError) as caught:
            sync.sync_once()
        self.assertIn(caught.exception.code, {"integrity_check_failed", "version_mismatch"})
        self.assertIsNone(sync.store.active)

    def test_manifest_validation_rejects_path_traversal(self) -> None:
        manifest = dict(self.publisher.manifest)
        for bad_file in ("../evil.db", "/abs.db", "downloads/../x.db", "c:\\x.db", "downloads/a/b.db"):
            files = [dict(item) for item in manifest["files"]]
            files[-1]["file"] = bad_file
            with self.assertRaises(SyncError, msg=bad_file):
                validate_manifest({**manifest, "files": files})
        with self.assertRaises(SyncError):
            validate_manifest({**manifest, "generation": "../../x"})

    def test_restart_resumes_last_known_good_and_falls_back_to_previous(self) -> None:
        sync = self.make_sync()
        sync.sync_once()
        first = sync.store.active
        self.bump_primary()
        self.publisher.ensure_current()
        sync.sync_once()
        sync.run_pending_delta(force=True)
        second = sync.store.active
        set_db_path_overrides(None)

        store = GenerationStore(self.replica_settings, self.config.generations_dir)
        self.assertEqual(store.load(), second)
        set_db_path_overrides(None)

        import shutil

        shutil.rmtree(store.directory(second))
        fallback = GenerationStore(self.replica_settings, self.config.generations_dir)
        self.assertEqual(fallback.load(), first)

    def test_concurrent_reads_during_activation_never_fail(self) -> None:
        sync = self.make_sync()
        sync.sync_once()
        self.bump_primary()
        self.publisher.ensure_current()
        expected = {self.replica_version(), read_published_versions(self.primary_settings.db_path)["main"]["version"]}
        errors: list[BaseException] = []
        seen: set[int] = set()
        stop = threading.Event()

        def reader():
            while not stop.is_set():
                try:
                    with get_connection(self.replica_settings.db_path) as connection:
                        version = connection.execute(
                            "SELECT version FROM database_versions WHERE name = 'main'"
                        ).fetchone()[0]
                        count = connection.execute("SELECT COUNT(*) FROM routes").fetchone()[0]
                    # Each connection sees one whole generation, never a mix.
                    self.assertEqual(count, 1 if version == min(expected) else 2)
                    seen.add(version)
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)
                    return

        threads = [threading.Thread(target=reader) for _ in range(4)]
        for thread in threads:
            thread.start()
        time.sleep(0.1)
        self.assertEqual(sync.sync_once(), "activated")
        time.sleep(0.2)
        stop.set()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])
        self.assertEqual(seen, expected)


class RuntimeStatePreservationTests(ClusterSyncTestCase):
    def setUp(self) -> None:
        super().setUp()
        # These tests apply pending deltas explicitly (force=True); a long grace
        # keeps "deferred" deterministic however long a snapshot build takes.
        self.config = replica_config(self.root / "replica", replica_activation_grace=3600.0)
        self.publisher.ensure_current()

    def _eta(self, path, routeid="TPE100", from_seq=1):
        with closing(sqlite3.connect(path)) as connection:
            return connection.execute(
                "SELECT avg_seconds, sample_count FROM stop_travel_times WHERE routeid = ? AND from_seq = ? AND source = 'eta'",
                (routeid, from_seq),
            ).fetchone()

    def test_restart_in_grace_replays_late_commits_once_without_the_primary(self) -> None:
        sync = self.make_sync()
        sync.sync_once()
        old = resolve_db_path(self.replica_settings.db_path)
        with closing(sqlite3.connect(old)) as db, db:
            db.execute("INSERT INTO stop_travel_times VALUES ('TPE100', 0, 1, 2, 100, 10, 'eta')")
            db.execute("INSERT INTO tdx_fetch_state VALUES ('eta:a', NULL, 200, 30, 30)")
            db.execute("INSERT INTO tdx_fetch_state VALUES ('eta:b', NULL, 200, 30, 30)")
        self.bump_primary()
        self.publisher.ensure_current()
        activate = sync.store.activate

        def late_commit(generation):
            # After the initial copy but before switching the path pointer.
            with closing(sqlite3.connect(old)) as db, db:
                db.execute("UPDATE stop_travel_times SET avg_seconds=150, sample_count=20")
                db.execute("INSERT INTO stop_travel_times VALUES ('TPE100', 0, 2, 3, 77, 1, 'eta')")
                db.execute("UPDATE tdx_fetch_state SET last_checked_at=90")
            activate(generation)

        with mock.patch.object(sync.store, "activate", side_effect=late_commit):
            self.assertEqual(sync.sync_once(), "activated")
        new = resolve_db_path(self.replica_settings.db_path)
        with closing(sqlite3.connect(new)) as db, db:
            db.execute("UPDATE stop_travel_times SET avg_seconds=250, sample_count=20")
            db.execute("UPDATE tdx_fetch_state SET last_checked_at=120 WHERE resource_key='eta:b'")
        self.assertFalse(sync.run_pending_delta())
        sync.stop()

        for _ in range(2):
            set_db_path_overrides(None)
            restarted = GenerationStore(self.replica_settings, self.config.generations_dir)
            self.assertEqual(restarted.load(), sync.store.active)
            avg, count = self._eta(new)
            self.assertEqual(count, 30)
            self.assertAlmostEqual(avg, (1000 + 2000 + 4000) / 30)
            self.assertEqual(self._eta(new, from_seq=2), (77, 1))
            with closing(sqlite3.connect(new)) as db:
                stamps = dict(db.execute("SELECT resource_key, last_checked_at FROM tdx_fetch_state"))
                self.assertEqual(stamps, {"eta:a": 90, "eta:b": 120})

    def test_failed_delta_is_atomic_and_retried_after_restart_from_single_server(self) -> None:
        seed_static(self.replica_settings)
        source = self.replica_settings.db_path
        sync = self.make_sync()
        sync.sync_once()
        new = resolve_db_path(source)
        with closing(sqlite3.connect(source)) as db, db:
            db.execute("INSERT INTO stop_travel_times VALUES ('TPE100', 0, 1, 2, 120, 3, 'eta')")
            db.execute("INSERT INTO tdx_fetch_state VALUES ('eta:b', NULL, 200, 101, 101)")
        with closing(sqlite3.connect(new)) as db, db:
            db.execute(
                "CREATE TRIGGER fail_delta BEFORE INSERT ON tdx_fetch_state "
                "BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END"
            )
        self.assertFalse(sync.run_pending_delta(force=True))
        self.assertIsNone(self._eta(new))
        with closing(sqlite3.connect(new)) as db, db:
            db.execute("DROP TRIGGER fail_delta")
        set_db_path_overrides(None)
        restarted = self.make_sync()
        restarted.store.load()
        self.assertEqual(self._eta(new), (120, 3))
        self.assertFalse(restarted.run_pending_delta(force=True))
        self.assertEqual(restarted.sync_once(), "unchanged")

    def test_learned_travel_times_and_fetch_state_survive_activation(self) -> None:
        # Primary learned its own value for a segment and one more segment.
        # (Seeding replaces route rows, which cascades to travel times: seed first.)
        self.bump_primary()
        with get_connection(self.primary_settings.db_path) as connection:
            connection.executemany(
                "INSERT INTO stop_travel_times VALUES ('TPE100', 0, ?, ?, ?, ?, 'eta')",
                [(1, 2, 999.0, 50), (5, 6, 77.0, 3)],
            )
            connection.execute(
                "INSERT INTO tdx_fetch_state VALUES ('realtime_eta:primary', NULL, 200, 1, 1)"
            )
            connection.commit()
        self.publisher.ensure_current()

        # Replica previously ran single-server and learned this segment locally.
        from app.db import init_db

        init_db(self.replica_settings.db_path)
        with get_connection(self.replica_settings.db_path) as connection:
            connection.execute("INSERT INTO routes (routeid, name) VALUES ('TPE100', 'x')")
            connection.execute("INSERT INTO routes (routeid, name) VALUES ('GONE', 'x')")
            connection.execute("INSERT INTO stop_travel_times VALUES ('TPE100', 0, 1, 2, 100.0, 10, 'eta')")
            connection.execute("INSERT INTO stop_travel_times VALUES ('GONE', 0, 1, 2, 5.0, 1, 'eta')")
            connection.execute("INSERT INTO tdx_fetch_state VALUES ('realtime_eta:local', 'lm', 200, 50, 40)")
            connection.commit()

        sync = self.make_sync()
        sync.sync_once()
        active_main = resolve_db_path(self.replica_settings.db_path)
        self.assertEqual(self._eta(active_main), (100.0, 10))  # local row wins
        self.assertEqual(self._eta(active_main, from_seq=5), (77.0, 3))  # primary fills the gap
        with closing(sqlite3.connect(active_main)) as connection:
            keys = {row[0] for row in connection.execute("SELECT resource_key FROM tdx_fetch_state")}
            gone = connection.execute("SELECT COUNT(*) FROM stop_travel_times WHERE routeid = 'GONE'").fetchone()[0]
        self.assertIn("realtime_eta:local", keys)
        self.assertNotIn("realtime_eta:primary", keys)  # node-local, not replicated
        self.assertEqual(gone, 0)  # dropped with its route

        # Writes landing on the old generation after the copy are merged exactly.
        first_generation_main = active_main
        self.bump_primary("TPE300")
        self.publisher.ensure_current()
        # A new generation waits until the previous activation's delta is applied.
        self.assertEqual(sync.sync_once(), "deferred")
        self.assertTrue(sync.run_pending_delta(force=True))
        self.assertEqual(sync.sync_once(), "activated")
        new_main = resolve_db_path(self.replica_settings.db_path)
        self.assertNotEqual(new_main, first_generation_main)
        with closing(sqlite3.connect(first_generation_main)) as old:
            # A realtime request that was still running on the old generation.
            old.execute(
                "UPDATE stop_travel_times SET avg_seconds = (100.0 * 10 + 200.0 * 10) / 20, sample_count = 20 "
                "WHERE routeid = 'TPE100' AND from_seq = 1 AND source = 'eta'"
            )
            old.execute("UPDATE tdx_fetch_state SET last_checked_at = 99 WHERE resource_key = 'realtime_eta:local'")
            old.commit()
        with closing(sqlite3.connect(new_main)) as new:
            # Meanwhile the new generation learned 10 samples of its own.
            new.execute(
                "UPDATE stop_travel_times SET avg_seconds = (100.0 * 10 + 400.0 * 10) / 20, sample_count = 20 "
                "WHERE routeid = 'TPE100' AND from_seq = 1 AND source = 'eta'"
            )
            new.commit()
        self.assertTrue(sync.run_pending_delta(force=True))
        avg, count = self._eta(new_main)
        self.assertEqual(count, 30)
        self.assertAlmostEqual(avg, (100.0 * 10 + 400.0 * 10 + 200.0 * 10) / 30)
        with closing(sqlite3.connect(new_main)) as connection:
            checked = connection.execute(
                "SELECT last_checked_at FROM tdx_fetch_state WHERE resource_key = 'realtime_eta:local'"
            ).fetchone()[0]
        self.assertEqual(checked, 99)


if __name__ == "__main__":
    unittest.main()
