"""Shared, dependency-free bundle validation for the runner and Linux launcher."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path

SHA = re.compile(r"[a-f0-9]{40}")
MAX_SIZE = 32 * 1024 * 1024
CHUNK = 192 * 1024
# Conservative: even an unclassified code change in these migration paths
# requires the maintenance procedure. Never downgrade/restore user data.
CONTRACT = (
    "app/db.py",
    "app/cluster/snapshots.py",
    "app/cluster/replica_sync.py",
    "app/cluster/analytics.py",
    "app/eta_observations.py",
    "app/mcp_auth.py",
    "app/mcp_review.py",
)


class Blocked(Exception):
    pass


def require(value, code="preflight"):
    if not value:
        raise Blocked(code)


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":")).encode()


def signed(data, key):
    require(len(key) >= 32, "config")
    return canonical(
        {"payload": data, "mac": hmac.digest(key, canonical(data), "sha256").hex()}
    )


def verified(raw, key):
    obj = json.loads(raw)
    require(
        len(key) >= 32
        and hmac.compare_digest(
            obj["mac"], hmac.digest(key, canonical(obj["payload"]), "sha256").hex()
        )
    )
    return obj["payload"]


def atomic(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    sync_dir(path.parent)


def sync_dir(path):
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def contract(read):
    meta = json.loads(read("deployment/compat.json"))
    require(
        meta == {"launcher": 1, "cluster": 2, "schema": 1, "rollback": True},
        "compatibility",
    )
    return hashlib.sha256(
        canonical(meta) + b"".join(hashlib.sha256(read(p)).digest() for p in CONTRACT)
    ).hexdigest()


def backup(source: Path, dest: Path):
    """Read the committed view including WAL, never rename a DB over a live DB."""
    require(
        source.is_file() and not source.is_symlink() and not dest.exists(), "backup"
    )
    dest.parent.mkdir(exist_ok=True, parents=True)
    tmp = dest.with_suffix(".tmp")
    until = time.monotonic() + 600

    def progress(*_):
        require(time.monotonic() < until, "backup")

    with contextlib.ExitStack() as stack:
        src = sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)
        stack.callback(src.close)
        dst = sqlite3.connect(tmp)
        stack.callback(dst.close)
        src.backup(dst, pages=512, progress=progress)
        require(dst.execute("PRAGMA quick_check").fetchall() == [("ok",)], "backup")
    os.replace(tmp, dest)
    sync_dir(dest.parent)


def unpack(path, target):
    total = 0
    with tarfile.open(path, "r:gz") as archive:
        for item in archive:
            name = item.name
            if item.isdir():
                continue
            total += item.size
            require(
                item.isfile()
                and 0 <= item.size
                and total <= MAX_SIZE
                and "\\" not in name
                and all(
                    part not in ("", ".", "..") and not part.startswith(".")
                    for part in name.split("/")
                )
                and (
                    name.startswith("app/")
                    or name
                    in (
                        "deployment/runtime.lock",
                        "deployment/compat.json",
                        "PRIVACY.md",
                        "TERMS.md",
                    )
                ),
                "staging",
            )
            file = target / name
            file.parent.mkdir(parents=True, exist_ok=True)
            with file.open("xb") as out:
                shutil.copyfileobj(archive.extractfile(item), out)
    return contract(lambda name: (target / name).read_bytes())


def install(target):
    # Never inherit the node's pip configuration, key, API credentials or .env.
    python = target / ".venv/bin/python"
    env = {"PATH": os.defpath, "HOME": str(target), "PIP_CONFIG_FILE": os.devnull}
    for cmd in (
        [sys.executable, "-I", "-m", "venv", "--copies", ".venv"],
        [
            python,
            "-I",
            "-m",
            "pip",
            "--isolated",
            "install",
            "--disable-pip-version-check",
            "--no-cache-dir",
            "--only-binary=:all:",
            "--require-hashes",
            "--index-url",
            "https://pypi.org/simple",
            "-r",
            "deployment/runtime.lock",
        ],
        [python, "-I", "-m", "pip", "check"],
        [python, "-B", "-c", "import app.supervisor, fastapi, uvicorn"],
    ):
        subprocess.run(
            cmd,
            cwd=target,
            env=env,
            timeout=480,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def prepare(root, sha, bundle, expected, current=None):
    require(SHA.fullmatch(sha) and bundle.stat().st_size <= MAX_SIZE, "staging")
    require(hashlib.sha256(bundle.read_bytes()).hexdigest() == expected, "staging")
    releases = root / "releases"
    releases.mkdir(exist_ok=True)
    final = releases / sha
    if final.exists():
        require((final / ".digest").read_text() == expected, "staging")
        return
    with tempfile.TemporaryDirectory(dir=releases, prefix=".staging-") as temp:
        target = Path(temp)
        version = unpack(bundle, target)
        if current:
            require(
                version
                == contract(lambda name: (releases / current / name).read_bytes()),
                "compatibility",
            )
        install(target)
        atomic(target / ".digest", expected.encode())
        # Flush even the newly installed wheels before publishing the directory.
        if hasattr(os, "sync"):
            os.sync()
        target.rename(final)
        sync_dir(releases)


def assemble(root, chunks):
    require(1 <= chunks <= MAX_SIZE // CHUNK + 1, "staging")
    bundle = root / "state/bundle.gz"
    with bundle.open("wb") as out:
        for i in range(chunks):
            path = root / f"state/chunk-{i}"
            require(path.stat().st_size <= 4 * CHUNK // 3, "staging")
            out.write(base64.b64decode(path.read_bytes(), validate=True))
    return bundle
