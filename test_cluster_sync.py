"""Static snapshot publishing (primary) and generation sync (replica)."""

from __future__ import annotations

from contextlib import closing

import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path

from app.cluster.replica_sync import (
    GenerationStore,
    ReplicaSynchronizer,
    SyncError,
    validate_manifest,
)
from app.cluster.snapshots import SnapshotPublisher, read_published_versions
from app.db import (
    DOWNLOAD_VERSION_TABLES,
    MAIN_VERSION_TABLES,
    connect,
    get_connection,
    hash_tables,
    resolve_db_path,
    set_db_path_overrides,
)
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


class ReplicaSyncTests(ClusterSyncTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.publisher.ensure_current()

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
        # Unknown city databases resolve inside the generation, never to stale local files.
        self.assertFalse(resolve_db_path(self.replica_settings.city_db_path("Nowhere")).exists())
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
        self.publisher.ensure_current()

    def _eta(self, path, routeid="TPE100", from_seq=1):
        with closing(sqlite3.connect(path)) as connection:
            return connection.execute(
                "SELECT avg_seconds, sample_count FROM stop_travel_times WHERE routeid = ? AND from_seq = ? AND source = 'eta'",
                (routeid, from_seq),
            ).fetchone()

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
