"""Synthetic Panel and deployment engine contracts. No external networks."""

import json
import uuid
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from deployment.engine import providers as api
from deployment.engine import run
from deployment.launcher.release import Blocked, canonical, signed

OLD = "1" * 40
NEW = "2" * 40
JOB = str(uuid.uuid4())
NODES = json.loads(Path("control-plane/nodes.example.json").read_text())
KEY = {"panel": "fake-panel", "launcher": "x" * 32}


def panel(i):
    return api.PROVIDERS[NODES[i]["provider"]](NODES[i], KEY, JOB, "t" * 32)


@pytest.mark.parametrize("i,field", [(0, "signal"), (1, "action")])
def test_panel_contract(i, field):
    node = panel(i)
    values = {
        "cpu_absolute": 1.2,
        "memory_bytes": 100,
        "disk_bytes": 150,
        "uptime": 7500,
    }
    resource = (
        {"attributes": {"current_state": "running", "resources": values}}
        if not i
        else {"resources": {"state": "running", **values}}
    )
    reply = signed({"node": node.id, "role": node.role, "current": OLD}, node.key)
    with patch.object(
        api, "request", side_effect=[canonical(resource), b"", b"", reply]
    ) as send:
        assert node.resources() == dict(
            state="running", ram=100, cpu=1.2, disk=150, uptime=7500
        )
        node.power("restart")
        node.upload("chunk-0", b"x")
        assert node.version()["current"] == OLD
        assert (
            send.call_args_list[0].args[0]
            == NODES[i]["panel"]
            + "/api/client/servers/"
            + NODES[i]["server"]
            + "/resources"
        )
        assert json.loads(send.call_args_list[1].args[-1]) == {field: "restart"}
        assert (
            send.call_args_list[2]
            .args[0]
            .endswith("files/write?file=%2Fdeployment%2Fstate%2Fchunk-0")
        )
        assert (
            send.call_args_list[3]
            .args[0]
            .endswith("files/contents?file=%2Fdeployment%2Fstate%2Freply.json")
        )
    with pytest.raises(Blocked):
        node.power("kill")
    with pytest.raises(Blocked):
        node.upload("../x", b"")


@pytest.mark.parametrize(
    "url",
    [
        "https://bus.avianjay.sbs",
        "https://127.0.0.1",
        "http://test.host",
        "https://a.org@other.org",
        "https://a.org/path",
        "https://a.org:443",
        "https://[::1]",
    ],
)
def test_url(url):
    with pytest.raises(Blocked):
        api.origin(url)


def test_probe_checks_identity_primary_sync_and_tunnel():
    node = panel(0)
    ready = dict(role=node.role, node_id=node.id, status="ready")
    data = dict(
        **ready,
        sha=OLD,
        ready=True,
        mode="normal",
        static={"generation": "a" * 24, "last_sync_at": 1, "last_error": None},
        primary={"state": "available", "last_success_seconds_ago": 1},
        tunnel={"state": "serving", "connector_running": True},
    )
    for bad in [
        dict(node_id="other"),
        dict(role="primary"),
        dict(mode="guest"),
        dict(ready=False),
        dict(tunnel={"state": "stale"}),
        dict(static={**data["static"], "last_sync_at": None}),
    ]:
        with (
            patch.object(
                api,
                "request",
                side_effect=[canonical(ready), canonical({**data, **bad})],
            ),
            pytest.raises(Blocked),
        ):
            node.probe()
    with patch.object(api, "request", side_effect=[canonical(ready), canonical(data)]):
        assert node.probe()["sha"] == OLD


def test_redaction_and_no_redirects():
    with (
        patch("urllib.request.build_opener", side_effect=Exception("FAKE_SECRET")),
        pytest.raises(Blocked) as info,
    ):
        panel(1).resources()
    assert "FAKE_SECRET" not in str(info.value)
    assert api.NoRedirect().redirect_request(None, None, None) is None


class Node:
    def __init__(self, ident, role, log):
        self.id, self.role, self.log = ident, role, log
        self.version_sha = OLD
        self.timeout = 0
        self.fail = self.revert_fail = False
        self.gen = "a"

    def probe(self, *, held=False):
        if self.fail and self.version_sha == NEW:
            raise Blocked("health")
        return {
            "ready": True,
            "sha": self.version_sha,
            "static": {"generation": self.gen},
        }

    def version(self):
        return dict(
            current=self.version_sha,
            good=self.version_sha,
            previous=NEW,
            pending=None,
            result="confirmed",
        )

    def resources(self):
        return {"state": "running"}

    def stage(self, bundle, old):
        self.log.append(("stage", self.id))

    def deploy(self, sha, before):
        self.log.append(("deploy", self.id))
        self.version_sha = sha

    def expose(self, sha, before):
        assert self.version_sha == sha

    def confirm(self, sha, before):
        self.log.append(("confirm", self.id))

    def rollback(self, sha, before):
        if self.revert_fail:
            raise Blocked()
        self.version_sha = before
        self.log.append(("rollback", self.id))


@pytest.fixture
def cluster(monkeypatch):
    log = []
    nodes = [
        Node("cx", "primary", log),
        Node("nh", "replica", log),
        Node("third", "replica", log),
    ]
    plan = {"nodes": [n.id for n in nodes], "action": "deploy", "sha": NEW}
    monkeypatch.setattr(run, "version_contract", lambda sha: 1)
    monkeypatch.setattr(run, "bundle", lambda sha: (sha, b"tar"))
    return run.Rolling(plan, nodes, Mock()), nodes, log


def test_rolling_prepares_all_then_canary_then_primary(cluster):
    rolling, nodes, log = cluster
    assert rolling.run() == ("success", "")
    assert log == [
        ("stage", "nh"),
        ("stage", "third"),
        ("stage", "cx"),
        ("deploy", "nh"),
        ("confirm", "nh"),
        ("deploy", "third"),
        ("confirm", "third"),
        ("deploy", "cx"),
        ("confirm", "cx"),
    ]


@pytest.mark.parametrize("failed", [True, False])
def test_canary_failure_stops_and_recovers_once(cluster, failed):
    rolling, nodes, log = cluster
    nodes[1].fail = True
    nodes[1].revert_fail = failed
    assert rolling.run() == (
        ("attention", "rollback_failed") if failed else ("failed", "health")
    )
    assert [i for i in log if i[0] == "deploy"] == [("deploy", "nh")]
    assert nodes[0].version_sha == nodes[2].version_sha == OLD


def test_dry_run_manual_single_and_cluster_lkg(cluster):
    rolling, nodes, log = cluster
    rolling.plan["action"] = "dry-run"
    assert rolling.run() == ("success", "") and not log
    for ids in [["nh"], ["cx", "third"]]:
        rollback = run.Rolling(
            dict(nodes=ids, action="rollback", sha=""), nodes, Mock()
        )
        assert rollback.run() == ("success", "")
    assert all(n.version_sha == NEW for n in nodes)


def test_mixed_generation_and_schema_block_every_write(cluster):
    rolling, nodes, log = cluster
    nodes[0].gen = "b"
    with pytest.raises(Blocked):
        rolling.run()
    nodes[0].gen = "a"
    with (
        patch.object(run, "version_contract", side_effect=lambda sha: sha),
        pytest.raises(Blocked, match="compatibility"),
    ):
        rolling.run()
    assert not log


def test_manual_dispatch_only_enqueues(monkeypatch):
    for k, v in dict(
        GITHUB_REPOSITORY=run.REPO,
        GITHUB_REF="refs/heads/main",
        GITHUB_RUN_ATTEMPT="1",
        GITHUB_SHA=OLD,
        GITHUB_EVENT_NAME="workflow_dispatch",
        OPERATION="deploy",
        TARGET="main",
        SELECTED="cx",
        CONFIRM="true",
        GITHUB_ACTOR="a",
    ).items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("DEPLOYMENT_ID", raising=False)
    with (
        patch.object(run, "git", return_value=OLD.encode()),
        patch.object(run, "notify", return_value={"id": JOB}) as notify,
    ):
        assert run.main()
        notify.assert_called_once_with(
            type="manual", actor="a", action="deploy", nodes=["cx"], target="main"
        )
        monkeypatch.setenv("GITHUB_REF", "refs/heads/other")
        with pytest.raises(Blocked):
            run.main()


def test_retry_rollback_uses_per_node_pins_not_moving_previous(cluster):
    rolling, nodes, log = cluster
    # After A -> B successfully rolled back, previous on that node now points
    # to A. Retry of the partial plan should still install B there.
    rolling.plan.update(
        action="rollback", sha="", pins={"cx": NEW, "nh": OLD, "third": NEW}
    )
    assert rolling.run() == ("success", "")
    assert (
        nodes[1].version_sha == OLD
        and nodes[0].version_sha == nodes[2].version_sha == NEW
    )
