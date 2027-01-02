"""Panel client API adapters. No console commands, redirects or caller-supplied paths."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import time
import urllib.request
from urllib.parse import urlencode

from deployment.launcher.release import (
    CHUNK,
    SHA,
    Blocked,
    canonical,
    require,
    signed,
    verified,
)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def request(url, headers, body=None, *, timeout=15):
    try:
        client = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), NoRedirect()
        )
        with client.open(
            urllib.request.Request(url, headers=headers, data=body), timeout=timeout
        ) as response:
            data = response.read(65537)
            require(200 <= response.status < 300 and len(data) <= 65536, "provider")
            return data
    except Exception:
        raise Blocked("provider") from None


def origin(value):
    require(
        re.fullmatch(r"https://(?:[a-z0-9][a-z0-9-]*\.)+[a-z]{2,}", value)
        and not value.endswith((".internal", ".local", ".localhost", ".invalid"))
        and value not in {"https://bus.avianjay.sbs", "https://admin.avianjay.sbs"},
        "config",
    )
    return value


class Panel:
    def __init__(self, node, keys, job, probe_key):
        self.id, self.role, self.timeout = node["id"], node["role"], node["timeout"]
        self.job, self.probe_key = job, probe_key
        self.health = origin(node["origin"])
        require(
            re.fullmatch(self.identifier, node["server"]) and 30 <= self.timeout <= 600,
            "config",
        )
        self.url = f"{origin(node['panel'])}/api/client/servers/{node['server']}/"
        self.token = keys["panel"]
        self.key = keys["launcher"].encode()
        require(self.token and len(self.key) >= 32 and len(probe_key) >= 32, "config")

    def api(self, path, body=None, content="application/json"):
        return request(
            self.url + path,
            {
                "Authorization": "Bearer " + self.token,
                "Accept": "application/json",
                "Content-Type": content,
            },
            body,
        )

    def power(self, action):
        require(action in ("start", "stop", "restart"))
        self.api("power", canonical({self.power_field: action}))

    def resources(self):
        state, values = self.parse(json.loads(self.api("resources")))
        return dict(
            state=state,
            cpu=values["cpu_absolute"],
            ram=values["memory_bytes"],
            disk=values["disk_bytes"],
            uptime=values["uptime"],
        )

    def upload(self, name, content):
        require(re.fullmatch(r"chunk-\d{1,3}|command\.json", name))
        self.api(
            "files/write?" + urlencode({"file": "/deployment/state/" + name}),
            content,
            "text/plain",
        )

    def download(self):
        return self.api(
            "files/contents?" + urlencode({"file": "/deployment/state/reply.json"})
        )

    def version(self):
        result = verified(self.download(), self.key)
        require(
            result["node"] == self.id
            and result["role"] == self.role
            and SHA.fullmatch(result["current"]),
            "config",
        )
        return result

    def probe(self, *, held=False, allow_guest=False):
        headers = {"X-Control-Probe": self.probe_key, "Cache-Control": "no-cache"}
        ready = json.loads(request(self.health + "/health/ready", {}, timeout=6))
        data = json.loads(
            request(self.health + "/health/deployment", headers, timeout=6)
        )
        for obj in (ready, data):
            require(obj["node_id"] == self.id and obj["role"] == self.role, "health")
        require(
            ready["status"] == "ready"
            and data["ready"] is True
            and (
                data["mode"] == "normal"
                or (allow_guest and self.role == "replica" and data["mode"] == "guest")
            )
            and (
                held
                or (
                    data["tunnel"]["state"] == "serving"
                    and data["tunnel"]["connector_running"] is True
                )
            )
            and (allow_guest or not data["static"]["last_error"])
            and re.fullmatch("[a-f0-9]{24}", data["static"]["generation"] or "")
            and SHA.fullmatch(data["sha"]),
            "health",
        )
        if self.role == "replica" and not allow_guest:
            require(
                data["primary"]["state"] == "available"
                and data["static"]["last_sync_at"]
                and data["primary"]["last_success_seconds_ago"] is not None
                and data["primary"]["last_success_seconds_ago"] <= 60,
                "health",
            )
        return data

    def command(self, op, sha, before, expected, limit, **extra):
        serial = time.time_ns()
        payload = dict(
            id=self.job,
            node=self.id,
            role=self.role,
            op=op,
            sha=sha,
            before=before,
            at=int(time.time()),
            serial=serial,
            timeout=self.timeout,
            **extra,
        )
        self.upload("command.json", signed(payload, self.key))
        until = time.monotonic() + limit
        while time.monotonic() < until:
            status = self.version()
            if status["serial"] == serial and status["result"] != "working":
                require(
                    status["result"] == expected,
                    status["result"]
                    if status["result"] in ("compatibility", "backup")
                    else "provider",
                )
                return status
            time.sleep(3)
        raise Blocked("provider")

    def stage(self, bundle, before):
        sha, content = bundle
        chunks = 0
        for start in range(0, len(content), CHUNK):
            self.upload(
                f"chunk-{chunks}", base64.b64encode(content[start : start + CHUNK])
            )
            chunks += 1
        self.command(
            "stage",
            sha,
            before,
            "staged",
            900,
            chunks=chunks,
            digest=hashlib.sha256(content).hexdigest(),
        )

    def deploy(self, sha, before):
        self.command("activate", sha, before, "activated", 1200)

    def expose(self, sha, before):
        self.command("expose", sha, before, "exposing", 45)

    def confirm(self, sha, before):
        self.command("confirm", sha, before, "confirmed", 45)

    def rollback(self, sha, before):
        status = self.version()
        if status["pending"] and status["pending"]["id"] == self.job:
            self.command("revert", sha, before, "reverted", 120)
        else:
            # Lost acknowledgement or command in flight. Do not pretend a
            # still-running activation rolled back just because it shows old SHA.
            require(
                status["current"] == status["good"] == before
                and status["result"] in ("reverted", "backup"),
                "rollback_failed",
            )


class Pterodactyl(Panel):
    identifier = r"[0-9a-f]{8}"
    power_field = "signal"

    def parse(self, obj):
        return obj["attributes"]["current_state"], obj["attributes"]["resources"]


class Calagopus(Panel):
    identifier = r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"
    power_field = "action"

    def parse(self, obj):
        return obj["resources"]["state"], obj["resources"]


PROVIDERS = {"pterodactyl": Pterodactyl, "calagopus": Calagopus}
