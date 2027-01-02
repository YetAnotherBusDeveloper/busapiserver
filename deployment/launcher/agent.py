"""Stable Panel entry point. Single writer; durable current + journal in one rename."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

if __package__:
    from .release import (
        SHA,
        Blocked,
        assemble,
        atomic,
        backup,
        canonical,
        prepare,
        require,
        signed,
        verified,
    )
else:
    from release import (
        SHA,
        Blocked,
        assemble,
        atomic,
        backup,
        canonical,
        prepare,
        require,
        signed,
        verified,
    )


def bind_parent(parent):
    # A killed launcher must not leave a second supervisor serving the old SHA.
    # Linux only; the launcher is single threaded when Popen forks.
    import ctypes

    if (
        ctypes.CDLL(None).prctl(1, signal.SIGTERM, 0, 0, 0) != 0
        or os.getppid() != parent
    ):
        os._exit(1)


@contextlib.contextmanager
def tree_fence(root, timeout=90):
    """The supervisor, API and connector hold the same open file description.

    A new launcher cannot trust its own empty Popen table after a crash. Wait
    until the kernel closes the last old descriptor before backup or recovery.
    A stuck child fails closed; never signal an unverified PID from disk.
    """
    import fcntl

    with (root / "process-tree.lock").open("a") as lock:
        until = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                require(time.monotonic() < until, "health")
                time.sleep(0.2)
        yield lock.fileno()


class Agent:
    def __init__(self, root, node, role, key):
        self.root, self.node, self.role, self.key = root, node, role, key
        self.shared = root.parent / "shared"
        self.state = root / "state"
        self.state.mkdir(exist_ok=True)
        self.journal = self.state / "active.json"
        self.child = None
        self.stopping = False
        self.data = (
            json.loads(self.journal.read_bytes()) if self.journal.exists() else {}
        )
        if self.data:
            require(self.data["node"] == node and self.data["role"] == role, "config")

    def save(self, **changes):
        updated = {**self.data, **changes}
        atomic(self.journal, canonical(updated))
        self.data = updated
        atomic(self.state / "reply.json", signed(updated, self.key))

    def bootstrap(self, sha, digest):
        require(not self.data and self.shared.is_dir())
        # A misplaced shared volume must not silently initialize empty app data.
        self.space(True)
        prepare(self.root, sha, self.root / "bootstrap.gz", digest)
        self.save(
            node=self.node,
            role=self.role,
            current=sha,
            good=sha,
            previous="",
            pending=None,
            staged=None,
            serial=0,
            result="bootstrapped",
        )

    def start(self):
        require(self.child is None or self.child.poll() is not None)
        if self.stopping:
            return
        self.databases()  # refuse to initialize an empty mount after a reboot
        sha = self.data["current"]
        require(SHA.fullmatch(sha))
        release = self.root / "releases" / sha
        require((release / ".digest").is_file())
        shared = self.shared
        env = dict(
            os.environ,
            LAUNCHER_NODE=self.node,
            LAUNCHER_ROLE=self.role,
            YABUS_SHARED_DIR=str(shared),
            YABUS_RELEASE=sha,
            YABUS_JOURNAL=str(self.journal),
            YABUS_SUPERVISOR_STATUS_FILE=str(self.state / "supervisor.json"),
            BUS_DB_PATH=str(shared / "bus.db"),
            BUS_APP_DB_PATH=str(shared / "app.db"),
            ETA_OBSERVATIONS_DB_PATH=str(shared / "eta_observations.db"),
            CLUSTER_DATA_DIR=str(shared / "cluster"),
            BUS_DOWNLOAD_DB_PATH=str(shared / "downloads/bus.db"),
            PYTHONDONTWRITEBYTECODE="1",
        )
        for name in ("LAUNCHER_KEY", "PYTHONPATH", "PYTHONHOME"):
            env.pop(name, None)
        parent = os.getpid()
        with tree_fence(self.root) as fd:
            env["YABUS_TREE_FD"] = str(fd)
            self.child = subprocess.Popen(
                [release / ".venv/bin/python", "-m", "app.supervisor"],
                cwd=release,
                env=env,
                preexec_fn=lambda: bind_parent(parent),
                pass_fds=(fd,),
            )

    def drain(self):
        if self.child and self.child.poll() is None:
            self.child.terminate()  # app.supervisor shuts down connector, then API
            require(self.child.wait(timeout=90) == 0, "health")
            status = json.loads((self.state / "supervisor.json").read_bytes())
            require(
                status["supervisor_pid"] == self.child.pid
                and status["state"] == "stopped"
                and not status["api"]["running"]
                and not status["connector"]["running"],
                "health",
            )
        with tree_fence(self.root):
            self.child = None

    def databases(self):
        paths = list(self.shared.rglob("*.db"))
        if self.role == "primary":
            require(
                all(self.shared / name in paths for name in ["bus.db", "app.db"]),
                "backup",
            )
        else:
            paths = [p for p in paths if p.name != "app.db"]
            require(
                any(self.shared / "cluster/generations" in p.parents for p in paths),
                "backup",
            )
        require(
            all(
                not p.is_symlink() and p.resolve().is_relative_to(self.shared)
                for p in paths
            ),
            "backup",
        )
        return paths

    def space(self, installing=False):
        dbs = self.databases()
        size = sum(
            p.stat().st_size
            + (
                Path(str(p) + "-wal").stat().st_size
                if Path(str(p) + "-wal").exists()
                else 0
            )
            for p in dbs
        )
        require(
            shutil.disk_usage(self.root).free
            > size * 1.15 + (1024 if installing else 256) * 1024**2,
            "backup",
        )
        return dbs

    def snapshot(self, job):
        dest = self.state / "backups" / job
        for db in self.space():
            backup(db, dest / db.relative_to(self.shared))
        atomic(dest / "complete", self.data["current"].encode())

    def revert(self):
        # A trial was only admitted for a byte-identical schema/cluster contract.
        # Persist rollback intent before starting the old program. Never restore DBs.
        require(
            self.data["pending"] and self.data["good"] == self.data["pending"]["before"]
        )
        self.drain()
        self.save(
            current=self.data["good"], pending=None, staged=None, result="reverted"
        )
        self.start()

    def recover(self):
        require(self.data, "config")
        if self.data["pending"]:
            self.revert()
        else:
            self.save(
                result="interrupted"
                if self.data["result"] == "working"
                else self.data["result"]
            )
            self.start()

    def prune(self):
        protected = {self.data[k] for k in ("current", "good", "previous")}
        for path in (self.root / "releases").iterdir():
            if (
                SHA.fullmatch(path.name)
                and path.name not in protected
                and not path.is_symlink()
            ):
                shutil.rmtree(path)
        for part in self.state.glob("chunk-*"):
            part.unlink()
        (self.state / "bundle.gz").unlink(missing_ok=True)

    def handle(self, cmd):
        job, op, target = cmd["id"], cmd["op"], cmd["sha"]
        require(str(uuid.UUID(job)) == job and SHA.fullmatch(target))
        require(
            cmd["node"] == self.node
            and cmd["role"] == self.role
            and abs(time.time() - cmd["at"]) <= 120
        )
        require(cmd["serial"] > self.data["serial"])
        self.save(serial=cmd["serial"], result="working")
        pending = self.data["pending"]
        if op in ("revert", "expose", "confirm"):
            require(pending and pending["id"] == job and target == self.data["current"])
            if op == "revert":
                self.revert()
                return
            require(
                self.child
                and self.child.poll() is None
                and time.time() < pending["until"],
                "health",
            )
            if op == "expose":
                self.save(pending={**pending, "expose": True}, result="exposing")
                return
            require(pending.get("expose") is True, "health")
            previous = (
                self.data["good"]
                if self.data["good"] != target
                else self.data["previous"]
            )
            self.save(
                good=target,
                previous=previous,
                pending=None,
                staged=None,
                result="confirmed",
            )
            try:
                self.prune()
            except OSError:
                pass  # retention failure never rolls back a healthy node
            return
        require(
            not pending and self.data["current"] == self.data["good"] == cmd["before"]
        )
        if op == "stage":
            self.space(True)
            prepare(
                self.root,
                target,
                assemble(self.root, cmd["chunks"]),
                cmd["digest"],
                self.data["current"],
            )
            self.save(staged={"id": job, "sha": target}, result="staged")
            return
        require(
            op == "activate"
            and self.data["staged"] == {"id": job, "sha": target}
            and 30 <= cmd["timeout"] <= 600
        )
        self.drain()
        try:
            self.snapshot(job)
            require(not self.stopping)
            trial = {
                "id": job,
                "before": self.data["good"],
                "until": int(time.time()) + cmd["timeout"] + 150,
            }
            self.save(current=target, pending=trial, result="starting")
        finally:
            self.start()
        self.save(result="activated")

    def tick(self):
        pending = self.data["pending"]
        if pending and (
            time.time() >= pending["until"]
            or not self.child
            or self.child.poll() is not None
        ):
            self.revert()
        try:
            cmd = verified((self.state / "command.json").read_bytes(), self.key)
            # Only signed command envelopes, never a reflected signed reply.
            if (
                not isinstance(cmd, dict)
                or "op" not in cmd
                or cmd["serial"] <= self.data["serial"]
            ):
                return
        except (OSError, ValueError, KeyError, TypeError, Blocked):
            return  # file may be mid-upload
        try:
            self.handle(cmd)
        except Exception as exc:
            if self.data["serial"] == cmd.get("serial"):
                self.save(result=exc.args[0] if isinstance(exc, Blocked) else "failed")

    def stop(self, *_):
        self.stopping = True

    def run(self):
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)
        try:
            self.recover()
            while not self.stopping:
                self.tick()
                time.sleep(1)
        finally:
            self.drain()


def main():
    import fcntl

    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--node", required=True)
    parser.add_argument("--role", required=True, choices=["primary", "replica"])
    parser.add_argument("--bootstrap", nargs=2, metavar=("SHA", "DIGEST"))
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    with (root / "launcher.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        agent = Agent(
            root, args.node, args.role, os.environ.pop("LAUNCHER_KEY").encode()
        )
        with tree_fence(root):
            pass  # Previous supervisor can still be draining after launcher SIGKILL.
        if args.bootstrap and not agent.data:
            agent.bootstrap(*args.bootstrap)
        agent.run()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit("Launcher stopped; check configuration and deployment journal.")
