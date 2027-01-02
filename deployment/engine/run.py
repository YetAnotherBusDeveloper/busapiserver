"""One claim -> at most one rolling plan. Never check out or execute target code here."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import subprocess
import sys
import time
import uuid

from deployment.launcher.release import (
    MAX_SIZE,
    SHA,
    Blocked,
    canonical,
    contract,
    require,
)

from .providers import PROVIDERS, request

REPO = "YetAnotherBusDeveloper/busapiserver"


def notify(**payload):
    env = os.environ
    path = "/api/engine"
    raw = canonical(dict(payload, run=env["GITHUB_RUN_ID"]))
    nonce = str(uuid.uuid4())
    ts = str(int(time.time()))
    signature = hmac.digest(
        env["ACTIONS_SIGNING_KEY"].encode(),
        f"{ts}\n{nonce}\nPOST\n{path}\n".encode() + raw,
        "sha256",
    ).hex()
    headers = {
        "CF-Access-Client-Id": env["CONTROL_ENGINE_ID"],
        "CF-Access-Client-Secret": env["CONTROL_ENGINE_SECRET"],
        "X-Time": ts,
        "X-Nonce": nonce,
        "X-Signature": signature,
        "Content-Type": "application/json",
    }
    return json.loads(
        request("https://admin.avianjay.sbs" + path, headers, raw, timeout=25)
    )


def git(*args):
    return subprocess.check_output(
        ["git", *args],
        stderr=subprocess.DEVNULL,
        timeout=60,
        env={"PATH": os.defpath, "GIT_CONFIG_NOSYSTEM": "1"},
    )


def version_contract(sha):
    require(SHA.fullmatch(sha), "compatibility")
    try:
        git("merge-base", "--is-ancestor", sha, "HEAD")
        return contract(lambda name: git("show", f"{sha}:{name}"))
    except Exception:
        raise Blocked("compatibility") from None


def bundle(sha):
    data = git(
        "archive",
        "--format=tar.gz",
        sha,
        "app",
        "TERMS.md",
        "PRIVACY.md",
        "deployment/compat.json",
        "deployment/runtime.lock",
    )
    require(0 < len(data) <= MAX_SIZE, "staging")
    return sha, data


def check_cluster(nodes, expected, held=None):
    states = {node.id: node.probe(held=node is held) for node in nodes}
    require(all(states[k]["sha"] == v for k, v in expected.items()), "health")
    require(len({s["static"]["generation"] for s in states.values()}) == 1, "health")
    return states


def wait_for(check, seconds):
    until = time.monotonic() + seconds
    while True:
        try:
            return check()
        except Exception:
            if time.monotonic() >= until:
                raise Blocked("health") from None
            time.sleep(5)


def code(exc):
    return (
        exc.args[0]
        if isinstance(exc, Blocked)
        and exc.args
        and exc.args[0]
        in {
            "config",
            "provider",
            "health",
            "compatibility",
            "backup",
            "preflight",
            "staging",
            "cluster",
            "unconfirmed",
        }
        else "engine"
    )


class Rolling:
    def __init__(self, plan, nodes, event):
        self.plan, self.nodes, self.event = plan, nodes, event
        self.by_id = {n.id: n for n in nodes}
        self.selected = sorted(
            [self.by_id[i] for i in plan["nodes"]], key=lambda n: n.role == "primary"
        )
        require(
            self.selected
            and len(set(self.selected)) == len(self.selected)
            and len(nodes) == len(self.by_id)
            and len([n for n in nodes if n.role == "primary"]) == 1,
            "config",
        )
        self.expected = {}
        self.targets = {}

    def preflight(self):
        states = check_cluster(self.nodes, {})
        contracts = set()
        for n in self.nodes:
            s = n.version()
            require(
                n.resources()["state"] == "running"
                and not s["pending"]
                and s["result"] != "working"
                and states[n.id]["sha"] == s["current"] == s["good"],
                "preflight",
            )
            self.expected[n.id] = s["current"]
            contracts.add(version_contract(s["current"]))
            if n in self.selected:
                target = self.plan["sha"]
                if not target and self.plan["action"] == "rollback":
                    pins = self.plan.get("pins")
                    target = pins[n.id] if pins else s["previous"]
                require(target and SHA.fullmatch(target), "compatibility")
                contracts.add(version_contract(target))
                self.targets[n.id] = target
                self.event(n, "checked", target)
        require(len(contracts) == 1, "compatibility")

    def power(self, action):
        require(len(self.selected) == 1)
        n = self.selected[0]
        n.version()  # authenticate server identity even when the API is offline
        if action != "start":
            require(
                any(peer.probe()["ready"] for peer in self.nodes if peer != n), "health"
            )
        initial = n.resources()["uptime"] if action == "restart" else None
        requested = time.monotonic()
        self.event(n, action, "")
        n.power(action)

        def check():
            resource = n.resources()
            state = resource["state"]
            if initial is not None:
                # Panel may still return the old running instance just after POST.
                require(
                    time.monotonic() - requested > 5
                    and resource["uptime"]
                    < initial + (time.monotonic() - requested) * 1000 - 2000,
                    "health",
                )
            if action == "stop":
                require(state in ("offline", "stopped"), "health")
            else:
                require(
                    state == "running"
                    and n.probe(allow_guest=True)["sha"] == n.version()["current"],
                    "health",
                )

        wait_for(check, n.timeout)
        self.event(n, "verified", "")

    def run(self):
        action = self.plan["action"]
        if action in ("start", "stop", "restart"):
            try:
                self.power(action)
                return "success", ""
            except Exception as exc:
                return "attention", code(exc)
        require(action in ("deploy", "rollback", "dry-run"))
        self.preflight()
        if action == "dry-run":
            return "success", ""
        # No drain before ALL candidates have installed into isolated directories.
        for n in self.selected:
            sha = self.targets[n.id]
            self.event(n, "staging", sha)
            try:
                n.stage(bundle(sha), self.expected[n.id])
            except Exception as exc:
                self.event(n, "failed", sha)
                return "failed", code(exc)
            self.event(n, "staged", sha)
        for n in self.selected:
            sha, before = self.targets[n.id], self.expected[n.id]
            check_cluster(self.nodes, self.expected)
            self.event(n, "draining", sha)
            try:
                n.deploy(sha, before)
                self.event(n, "checking", sha)
                self.expected[n.id] = sha
                # The candidate must prove its identity and sync over its own
                # endpoint before the supervisor may join the public tunnel.
                wait_for(
                    lambda: check_cluster(self.nodes, self.expected, held=n), n.timeout
                )
                n.expose(sha, before)
                wait_for(lambda: check_cluster(self.nodes, self.expected), 65)
                self.event(n, "healthy", sha)
            except Exception as exc:
                # Telemetry must never prevent the bounded local recovery path.
                try:
                    self.event(n, "rollback", before)
                except Exception:
                    pass
                try:
                    n.rollback(sha, before)
                    self.expected[n.id] = before
                    wait_for(
                        lambda: check_cluster(self.nodes, self.expected), n.timeout
                    )
                except Exception:
                    try:
                        self.event(n, "rollback_failed", before)
                    except Exception:
                        pass
                    return "attention", "rollback_failed"
                self.event(n, "rolled_back", before)
                return "failed", code(exc)
            try:
                n.confirm(sha, before)
                self.event(n, "confirmed", sha)
            except Exception:
                return "attention", "unconfirmed"
        try:
            check_cluster(self.nodes, self.expected)
        except Exception:
            return "attention", "cluster"
        return "success", ""


def main():
    env = os.environ
    require(
        env["GITHUB_REPOSITORY"] == REPO
        and env["GITHUB_REF"] == "refs/heads/main"
        and env["GITHUB_RUN_ATTEMPT"] == "1"
    )
    require(git("rev-parse", "HEAD").decode().strip() == env["GITHUB_SHA"])
    job = env.get("DEPLOYMENT_ID", "")
    if not job:
        ci = env["GITHUB_EVENT_NAME"] == "workflow_run"
        require(ci or env.get("CONFIRM") == "true")
        action = "deploy" if ci else env["OPERATION"]
        target = env["CI_SHA"] if ci else env["TARGET"]
        ids = [] if ci else [s.strip() for s in env["SELECTED"].split(",") if s.strip()]
        require(ci or not env["SELECTED"] or ids)
        response = notify(
            type="manual",
            actor=env["GITHUB_ACTOR"],
            action=action,
            nodes=ids,
            target="" if action in ("start", "stop", "restart") else target,
        )
        print("Queued deployment", str(uuid.UUID(response["id"])))
        return True
    require(str(uuid.UUID(job)) == job)
    plan = notify(type="claim", id=job)
    try:
        raw = env["NODES_JSON"].strip()
        require(hashlib.sha256(raw.encode()).hexdigest() == plan["inventory"], "config")
        keys = json.loads(env["PANEL_KEYS"])
        nodes = [
            PROVIDERS[n["provider"]](n, keys[n["secret"]], job, env["PROBE_KEY"])
            for n in json.loads(raw)
        ]

        def event(node, phase, sha):
            notify(type="event", id=job, node=node.id, phase=phase, sha=sha)
            print("Deployment", job, phase, sha, flush=True)

        outcome, error = Rolling(plan, nodes, event).run()
    except Exception as exc:
        outcome, error = "failed", code(exc)
    notify(type="finish", id=job, outcome=outcome, error=error)
    return outcome == "success"


if __name__ == "__main__":
    try:
        success = main()
    except Exception:
        sys.exit("Control plane or preflight rejected this run. Check the audit trail.")
    if not success:
        sys.exit("Deployment was not successful. Check the deployment timeline.")
