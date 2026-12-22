"""Replica-local analytics must stay separate from replicated databases."""

import sqlite3
import tempfile
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient

from app.cluster import analytics
from app.cluster.snapshots import SnapshotPublisher
from app.db import resolve_db_path, set_db_path_overrides
from app.main import create_app
from app.request_analytics import record_request_analytics_batch
from cluster_test_utils import (
    make_settings,
    publisher_transport,
    replica_config,
    seed_static,
)


class SpoolTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.addCleanup(set_db_path_overrides, None)
        self.root = Path(temp.name)
        self.config = replica_config(self.root, analytics_spool_max_rows=5)
        self.spool = self.config.analytics_spool_path

    def test_concurrent_initialization_returns_the_same_epoch(self) -> None:
        generate = uuid.uuid4
        barrier = threading.Barrier(4, timeout=10)

        def generate_together():
            # Force all contenders to have a candidate before any INSERT.
            barrier.wait()
            return generate()

        with mock.patch.object(analytics.uuid, "uuid4", side_effect=generate_together), \
                ThreadPoolExecutor(max_workers=4) as pool:
            epochs = list(pool.map(analytics.init_spool, [self.spool] * 4))
        self.assertEqual(set(epochs), {analytics.init_spool(self.spool)})

    def test_concurrent_caps_drop_only_the_excess(self) -> None:
        shippers = [analytics.AnalyticsShipper(self.config, None, self.spool) for _ in range(2)]
        record_request_analytics_batch(self.spool, [
            {"method": "GET", "path": f"/{i}", "endpoint": "/test", "status_code": 200, "user_agent": None}
            for i in range(8)
        ])
        connect = analytics._connect
        barrier = threading.Barrier(2, timeout=5)

        def connect_together(path):
            db = connect(path)
            # Both DELETEs start from the same initial spool population.
            db.set_trace_callback(lambda sql: barrier.wait() if sql.lstrip().startswith("DELETE") else None)
            return db

        with mock.patch.object(analytics, "_connect", side_effect=connect_together), \
                ThreadPoolExecutor(max_workers=2) as pool:
            dropped = list(pool.map(lambda shipper: shipper.enforce_cap(), shippers))
        self.assertFalse(barrier.broken)
        self.assertEqual(sorted(dropped), [0, 3])
        self.assertEqual(sum(s.dropped_rows for s in shippers), 3)
        with closing(sqlite3.connect(self.spool)) as db:
            paths = [row[0] for row in db.execute("SELECT path FROM request_analytics ORDER BY id")]
        self.assertEqual(paths, ["/3", "/4", "/5", "/6", "/7"])

    def test_spool_sharing_download_directory_stays_local_and_private(self) -> None:
        primary = make_settings(self.root / "primary")
        seed_static(primary)
        publisher = SnapshotPublisher(primary, self.root / "snapshots", node_id="p1")
        publisher.ensure_current()
        settings = make_settings(self.root / "replica")
        config = replica_config(settings.project_dir, data_dir=settings.download_db_path.parent)
        settings.city_db_path("Stale").write_bytes(b"stale")
        app = create_app(
            settings, cluster_config=config,
            cluster_options={"start_workers": False, "sync_transport": publisher_transport(publisher)},
        )
        with mock.patch("app.main._embedded_tunnel_token", return_value=None), TestClient(app) as client:
            for active in (False, True):
                if active:
                    self.assertEqual(app.state.cluster.synchronizer.sync_once(), "activated")
                self.assertEqual(client.get("/downloads/analytics-spool.db").status_code, 404)
                self.assertEqual(client.get("/downloads/Stale.db").status_code, 404)
            self.assertEqual(client.get("/downloads/Taipei.db").status_code, 200)
            self.assertEqual(resolve_db_path(config.analytics_spool_path), config.analytics_spool_path)
            self.assertTrue(app.state.analytics_writer.submit(
                method="GET", endpoint="/test", path="/tracked", status_code=200, user_agent=None,
            ))
        self.assertEqual(app.state.analytics_writer.dropped, 0)
        self.assertEqual(resolve_db_path(settings.db_path), settings.db_path)
        with closing(sqlite3.connect(config.analytics_spool_path)) as db:
            self.assertEqual(db.execute(
                "SELECT count(*) FROM request_analytics WHERE path='/tracked'"
            ).fetchone()[0], 1)
