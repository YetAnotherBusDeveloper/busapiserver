"""Distributed request analytics.

Replicas cannot write app.db, so their request analytics go to a local spool
database (same ``request_analytics`` table, written by the existing
``AnalyticsWriter`` off the request path) and a background shipper posts them
to the primary in id order. The primary stores each batch together with a
per-(node, spool epoch) watermark in one transaction, so a batch re-sent after
a lost response is not counted twice. While the primary is unreachable rows
accumulate locally (bounded; the oldest are dropped and counted beyond
``REPLICA_ANALYTICS_SPOOL_MAX_ROWS``). Requests never wait for any of this.
"""

from __future__ import annotations

from contextlib import closing
from pathlib import Path
import sqlite3
import threading
import time
import uuid
from typing import Any

import httpx

from app.logging_utils import get_logger
from app.request_analytics import _analytics_row

LOGGER = get_logger("cluster.analytics")

SPOOL_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS request_analytics (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    requested_at    INTEGER NOT NULL,
    method          TEXT NOT NULL,
    endpoint        TEXT NOT NULL,
    path            TEXT NOT NULL,
    status_code     INTEGER NOT NULL,
    client_family   TEXT NOT NULL,
    platform_name   TEXT,
    system_name     TEXT,
    system_version  TEXT,
    app_version     TEXT,
    app_commit_hash TEXT,
    browser_name    TEXT,
    browser_version TEXT,
    user_agent      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS spool_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

MAX_BATCH_ROWS = 500
_MAX_TEXT = {"method": 16, "endpoint": 300, "path": 2048, "user_agent": 500}


def _connect(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path, timeout=10)
    connection.row_factory = sqlite3.Row
    return connection


def init_spool(path: Path) -> str:
    """Create the spool database if needed and return its epoch."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(_connect(path)) as connection, connection:
        # Switching a new file to WAL can return BUSY immediately if two
        # processes attempt the same lock upgrade. WAL persists after init.
        for attempt in range(5):
            try:
                connection.execute("PRAGMA journal_mode = WAL").fetchone()
                break
            except sqlite3.OperationalError as exc:
                if getattr(exc, "sqlite_errorcode", None) != sqlite3.SQLITE_BUSY or attempt == 4:
                    raise
                time.sleep(0.01 * 2**attempt)
        connection.executescript(SPOOL_SCHEMA_SQL)
        connection.execute(
            "INSERT OR IGNORE INTO spool_meta (key, value) VALUES ('epoch', ?)", (uuid.uuid4().hex,)
        )
        return connection.execute("SELECT value FROM spool_meta WHERE key = 'epoch'").fetchone()[0]


class AnalyticsShipper:
    def __init__(self, config, client, spool_path: Path, *, monitor=None) -> None:
        self._config = config
        self._client = client
        self._monitor = monitor
        self.spool_path = Path(spool_path)
        self.epoch = init_spool(self.spool_path)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.shipped_rows = 0
        self.dropped_rows = 0
        self.last_shipped_at: float | None = None
        self.last_error: str | None = None

    def status(self) -> dict[str, Any]:
        return {
            "pending_rows": self.pending_rows(),
            "shipped_rows": self.shipped_rows,
            "dropped_rows": self.dropped_rows,
            "last_shipped_at": self.last_shipped_at,
            "last_error": self.last_error,
        }

    def pending_rows(self) -> int | None:
        try:
            connection = _connect(self.spool_path)
            try:
                return int(connection.execute("SELECT COUNT(*) FROM request_analytics").fetchone()[0])
            finally:
                connection.close()
        except sqlite3.Error:
            return None

    def enforce_cap(self) -> int:
        # Determine the cutoff and prune in one statement. A concurrent
        # shipper sees the new population and cannot drop the excess twice.
        with closing(_connect(self.spool_path)) as connection, connection:
            dropped = connection.execute(
                "DELETE FROM request_analytics WHERE id <= "
                "(SELECT id FROM request_analytics ORDER BY id DESC LIMIT 1 OFFSET ?)",
                (self._config.analytics_spool_max_rows,),
            ).rowcount
        if dropped:
            self.dropped_rows += dropped
            LOGGER.warning("analytics spool full; dropped %d oldest rows", dropped)
        return dropped

    def ship_once(self) -> int:
        """Ship one batch. Returns the number of rows acknowledged."""
        connection = _connect(self.spool_path)
        try:
            rows = connection.execute(
                "SELECT id, requested_at, method, endpoint, path, status_code, user_agent "
                "FROM request_analytics ORDER BY id LIMIT ?",
                (MAX_BATCH_ROWS,),
            ).fetchall()
        finally:
            connection.close()
        if not rows:
            return 0
        payload = {
            "node_id": self._config.node_id,
            "epoch": self.epoch,
            "rows": [dict(row) for row in rows],
        }
        response = self._client.sync_request(
            "POST", "/internal/v1/analytics/ingest", json=payload, timeout=15.0
        )
        if response.status_code != 200:
            raise RuntimeError(f"ingest returned HTTP {response.status_code}")
        acknowledged = int(response.json().get("last_id", 0))
        connection = _connect(self.spool_path)
        try:
            with connection:
                cursor = connection.execute(
                    "DELETE FROM request_analytics WHERE id <= ?", (acknowledged,)
                )
            deleted = cursor.rowcount
        finally:
            connection.close()
        self.shipped_rows += deleted
        self.last_shipped_at = time.time()
        self.last_error = None
        return deleted

    def run_cycle(self) -> None:
        try:
            self.enforce_cap()
        except sqlite3.Error as exc:
            LOGGER.warning("analytics spool cap failed: %s", exc)
        if self._monitor is not None and not self._monitor.is_available():
            return
        try:
            for _ in range(20):
                if self.ship_once() < MAX_BATCH_ROWS or self._stop.is_set():
                    break
        except (httpx.HTTPError, RuntimeError, ValueError, sqlite3.Error) as exc:
            self.last_error = type(exc).__name__
            LOGGER.warning("analytics shipping failed: %s", type(exc).__name__)

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="analytics-shipper", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(timeout=self._config.analytics_ship_interval):
            self.run_cycle()

    def stop(self) -> None:
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=20)
        # Best-effort final flush so a graceful restart loses nothing.
        if self._monitor is None or self._monitor.is_available():
            try:
                self.ship_once()
            except Exception:
                pass


class IngestError(ValueError):
    pass


def _clean_text(value: Any, field: str, *, required: bool = True) -> str:
    if value is None and not required:
        return ""
    if not isinstance(value, str):
        raise IngestError(f"invalid {field}")
    return value[: _MAX_TEXT[field]]


def ingest_batch(app_db_path, payload: Any) -> int:
    """Primary side: store a replica batch exactly once. Returns the watermark."""
    from app.db import get_connection

    if not isinstance(payload, dict):
        raise IngestError("payload must be an object")
    node_id = payload.get("node_id")
    epoch = payload.get("epoch")
    rows = payload.get("rows")
    if not isinstance(node_id, str) or not (0 < len(node_id) <= 64):
        raise IngestError("invalid node_id")
    if not isinstance(epoch, str) or not (0 < len(epoch) <= 64):
        raise IngestError("invalid epoch")
    if not isinstance(rows, list) or len(rows) > 1000:
        raise IngestError("invalid rows")

    parsed: list[tuple[int, tuple[object, ...]]] = []
    for row in rows:
        if not isinstance(row, dict):
            raise IngestError("invalid row")
        row_id = row.get("id")
        status_code = row.get("status_code")
        requested_at = row.get("requested_at")
        for value, field in ((row_id, "id"), (status_code, "status_code"), (requested_at, "requested_at")):
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise IngestError(f"invalid {field}")
        # Derived columns are recomputed here rather than trusted.
        parsed.append(
            (
                row_id,
                _analytics_row(
                    method=_clean_text(row.get("method"), "method"),
                    endpoint=_clean_text(row.get("endpoint"), "endpoint"),
                    path=_clean_text(row.get("path"), "path"),
                    status_code=status_code,
                    user_agent=_clean_text(row.get("user_agent"), "user_agent", required=False),
                    requested_at=requested_at,
                ),
            )
        )
    parsed.sort(key=lambda item: item[0])

    with get_connection(app_db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        try:
            current = connection.execute(
                "SELECT last_id FROM replica_analytics_watermarks WHERE node_id = ? AND spool_epoch = ?",
                (node_id, epoch),
            ).fetchone()
            watermark = int(current["last_id"]) if current else 0
            fresh = [values for row_id, values in parsed if row_id > watermark]
            if fresh:
                connection.executemany(
                    """
                    INSERT INTO request_analytics (
                        requested_at, method, endpoint, path, status_code, client_family,
                        platform_name, system_name, system_version, app_version,
                        app_commit_hash, browser_name, browser_version, user_agent
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    fresh,
                )
            new_watermark = max([watermark] + [row_id for row_id, _ in parsed])
            connection.execute(
                """
                INSERT INTO replica_analytics_watermarks (node_id, spool_epoch, last_id, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(node_id, spool_epoch) DO UPDATE SET
                    last_id = excluded.last_id, updated_at = excluded.updated_at
                """,
                (node_id, epoch, new_watermark, int(time.time())),
            )
            connection.execute("COMMIT")
        except BaseException:
            connection.execute("ROLLBACK")
            raise
    return new_watermark
