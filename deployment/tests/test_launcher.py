import hashlib
import io
import re
import sqlite3
import subprocess
import sys
import tarfile
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from app.db import init_app_db
from deployment.launcher import agent, release

OLD = "1" * 40
NEW = "2" * 40
JOB = str(uuid.uuid4())


def test_online_wal_backup_migration_and_new_writes_survive(tmp_path):
    source = tmp_path / "app.db"
    dest = tmp_path / "backup.db"
    init_app_db(source)
    writer = sqlite3.connect(source)
    try:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("CREATE TABLE test_user(id INTEGER)")
        writer.execute("INSERT INTO test_user VALUES(42)")
        writer.commit()
        assert Path(str(source) + "-wal").stat().st_size > 0
        release.backup(source, dest)
        writer.execute("INSERT INTO test_user VALUES(43)")
        writer.commit()
        init_app_db(source)
        assert writer.execute("SELECT count(*) FROM test_user").fetchone() == (2,)
        snapshot = sqlite3.connect(dest)
        assert snapshot.execute("SELECT * FROM test_user").fetchall() == [(42,)]
        snapshot.close()
        with pytest.raises(release.Blocked):
            release.backup(source, dest)
    finally:
        writer.close()


@pytest.fixture
def active(tmp_path, monkeypatch):
    root = tmp_path / "deployment"
    root.mkdir()
    (tmp_path / "shared").mkdir()
    a = agent.Agent(root, "cx", "primary", b"k" * 32)
    a.save(
        current=OLD,
        good=OLD,
        previous="",
        serial=0,
        role="primary",
        node="cx",
        pending=None,
        staged={"id": JOB, "sha": NEW},
        result="staged",
    )
    monkeypatch.setattr(a, "drain", Mock())
    monkeypatch.setattr(a, "start", Mock())
    monkeypatch.setattr(a, "snapshot", Mock())
    return a


def cmd(op="activate", serial=1):
    return dict(
        op=op,
        sha=NEW,
        before=OLD,
        node="cx",
        role="primary",
        id=JOB,
        serial=serial,
        at=int(time.time()),
        timeout=60,
    )


def test_crash_after_atomic_activation_reverts_exactly_once(active):
    active.handle(cmd())
    assert active.data["pending"] and active.data["current"] == NEW
    restarted = agent.Agent(active.root, "cx", "primary", active.key)
    with patch.object(restarted, "start") as start, patch.object(restarted, "drain"):
        restarted.recover()
        start.assert_called_once()
        assert restarted.data["current"] == OLD and restarted.data["pending"] is None
        with pytest.raises(release.Blocked):
            restarted.handle(cmd())
        with pytest.raises(release.Blocked):
            restarted.handle(cmd("confirm", 2))


def test_backup_failure_does_not_switch(active):
    active.snapshot.side_effect = release.Blocked("backup")
    with pytest.raises(release.Blocked):
        active.handle(cmd())
    active.start.assert_called_once()
    assert active.data["current"] == OLD


def test_success_confirmation_and_retention(active):
    active.handle(cmd())
    active.child = Mock()
    active.child.poll.return_value = None
    for name in [OLD, NEW, "3" * 40, "custom"]:
        (active.root / "releases" / name).mkdir(parents=True)
    active.handle(cmd("expose", 2))
    active.handle(cmd("confirm", 3))
    assert (
        active.data["good"] == NEW
        and active.data["previous"] == OLD
        and not active.data["pending"]
    )
    assert {p.name for p in (active.root / "releases").iterdir()} == {
        OLD,
        NEW,
        "custom",
    }
    assert (
        release.verified((active.state / "reply.json").read_bytes(), active.key)
        == active.data
    )


def test_expired_tampered_and_wrong_node_never_activate(active):
    path = active.state / "command.json"
    for raw in [
        b"{",
        release.signed(cmd(), b"b" * 32),
        release.signed({**cmd(), "node": "wrong"}, active.key),
        release.signed({**cmd(), "at": 1}, active.key),
    ]:
        path.write_bytes(raw)
        active.tick()
    active.drain.assert_not_called()
    assert active.data["serial"] == 0


def test_archive_escape_bad_digest_incompatible_and_failed_dependency_install(active):
    bundle = active.state / "test.gz"

    def archive(name, extra=b""):
        with tarfile.open(bundle, "w:gz") as stream:
            item = tarfile.TarInfo(name)
            item.size = len(extra)
            stream.addfile(item, io.BytesIO(extra))
        return hashlib.sha256(bundle.read_bytes()).hexdigest()

    expected = archive("app/../../x")
    with pytest.raises(release.Blocked):
        release.prepare(active.root, NEW, bundle, "0" * 64)
    with pytest.raises(release.Blocked):
        release.prepare(active.root, NEW, bundle, expected)
    expected = archive("deployment/compat.json", b'{"rollback":false}')
    with pytest.raises(release.Blocked, match="compatibility"):
        release.prepare(active.root, NEW, bundle, expected)
    with (
        patch.object(release, "unpack"),
        patch.object(release, "install", side_effect=OSError),
        pytest.raises(OSError),
    ):
        release.prepare(active.root, NEW, bundle, expected)
    assert (
        not (active.root / "releases" / NEW).exists() and active.data["current"] == OLD
    )


def test_no_space_blocks_before_drain(active):
    with (
        patch.object(active, "databases", return_value=[]),
        patch.object(agent.shutil, "disk_usage", return_value=Mock(free=0)),
        pytest.raises(release.Blocked),
    ):
        active.space()
    active.drain.assert_not_called()


def test_supervisor_withholds_trial_even_when_ready(tmp_path):
    from app.supervisor import Supervisor

    path = tmp_path / "active.json"
    supervisor = SimpleNamespace(
        api_env={"YABUS_RELEASE": NEW, "YABUS_JOURNAL": str(path)}
    )
    for current, pending, can_serve in [
        (OLD, None, False),
        (NEW, {}, False),
        (NEW, {"expose": True}, True),
        (NEW, None, True),
    ]:
        path.write_bytes(release.canonical(dict(current=current, pending=pending)))
        assert Supervisor._trial_exposable(supervisor) is can_serve


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="Linux launcher process control"
)
def test_supervisor_and_children_fence_recovery_after_launcher_sigkill(tmp_path):
    # The simulated launcher dies without a finally block, exactly as it would
    # under a Panel crash. Do not accept the fence until both descendants exit.
    launcher = """
import os,sys,subprocess,time
from deployment.launcher.agent import tree_fence,bind_parent
from pathlib import Path
parent=os.getpid()
with tree_fence(Path(sys.argv[1])) as fd:
    subprocess.Popen([sys.executable,'-c',sys.argv[2],sys.argv[1],sys.argv[3]],
        env=dict(os.environ,YABUS_TREE_FD=str(fd)),pass_fds=(fd,),preexec_fn=lambda:bind_parent(parent))
time.sleep(20)
"""
    supervisor = """
import os,sys,threading,time
from app.supervisor import ManagedProcess
child=ManagedProcess('test',threading.Event())
child.start([sys.executable,'-c',sys.argv[2],sys.argv[1]],dict(os.environ))
time.sleep(15)
"""
    api = """
import sys,signal,time
from pathlib import Path
root=Path(sys.argv[1])
def drain(*args):
    time.sleep(.5)
    (root/'drained').touch()
    sys.exit(0)
signal.signal(signal.SIGTERM,drain)
(root/'started').touch()
time.sleep(12)
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", launcher, str(tmp_path), supervisor, api],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        until = time.monotonic() + 7
        while not (tmp_path / "started").exists():
            assert time.monotonic() < until
            time.sleep(0.05)
    finally:
        proc.kill()
        proc.wait(timeout=3)
    with pytest.raises(release.Blocked), agent.tree_fence(tmp_path, timeout=0):
        pass
    with agent.tree_fence(tmp_path, timeout=5):
        assert (tmp_path / "drained").is_file()


def test_every_application_ddl_module_is_covered_by_the_compatibility_gate():
    ddl = re.compile(r"\b(?:CREATE(?:\s+(?:VIRTUAL|TEMP))?|DROP|ALTER)\s+TABLE\b", re.I)
    modules = {
        p.as_posix()
        for p in Path("app").rglob("*.py")
        if ddl.search(p.read_text(encoding="utf8"))
    }
    assert modules and not modules.difference(release.CONTRACT)

    def read(name):
        return Path(name).read_bytes()

    fingerprint = release.contract(read)
    for path in modules:

        def changed(name, target=path):
            return read(name) + (b" changed" if name == target else b"")

        assert release.contract(changed) != fingerprint
