"""Read-only node telemetry and a separate least-privilege /admin viewer."""

from __future__ import annotations

import asyncio
import hmac
import json
import os
import shutil
import time
import uuid
from pathlib import Path

import httpx


def metrics(runtime):
    root = Path("/sys/fs/cgroup")
    result = {"disk": shutil.disk_usage(runtime.settings.project_dir).used}
    try:
        result["ram"] = int((root / "memory.current").read_text())
        usage = dict(
            line.split() for line in (root / "cpu.stat").read_text().splitlines()
        )
        cpu, now = int(usage["usage_usec"]), time.monotonic()
        prior = getattr(runtime, "_deployment_cpu", None)
        if prior and now > prior[1]:
            result["cpu"] = round(max(0, cpu - prior[0]) / (now - prior[1]) / 10000, 2)
        runtime._deployment_cpu = (cpu, now)
    except (OSError, ValueError, KeyError):
        pass
    return result


def probe_status(runtime):
    journal = json.loads(Path(os.environ["YABUS_JOURNAL"]).read_bytes())
    # SHA belongs to this process, not to a mutable pointer read at probe time.
    status = runtime.service_status()
    return {
        **status,
        "sha": os.environ["YABUS_RELEASE"],
        "good": journal["good"],
        "previous": journal["previous"],
        "metrics": metrics(runtime),
    }


async def summary():
    path = "/api/view"
    ts, nonce = str(int(time.time())), str(uuid.uuid4())
    key = os.environ["CONTROL_VIEW_KEY"].encode()
    if len(key) < 32:
        raise ValueError("not configured")
    headers = {
        "CF-Access-Client-Id": os.environ["CONTROL_VIEW_ID"],
        "CF-Access-Client-Secret": os.environ["CONTROL_VIEW_SECRET"],
        "X-Time": ts,
        "X-Nonce": nonce,
        "X-Signature": hmac.digest(
            key, f"{ts}\n{nonce}\nGET\n{path}\n".encode(), "sha256"
        ).hex(),
    }
    async with (
        asyncio.timeout(5),
        httpx.AsyncClient(timeout=4, follow_redirects=False, trust_env=False) as client,
    ):
        async with client.stream(
            "GET", "https://admin.avianjay.sbs" + path, headers=headers
        ) as response:
            response.raise_for_status()
            data = bytearray()
            async for chunk in response.aiter_bytes():
                data.extend(chunk)
                if len(data) > 256 * 1024:
                    raise ValueError("oversize")
    obj = json.loads(data)
    return {k: obj[k] for k in ("nodes", "jobs")}
