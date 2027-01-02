"""Offline read-only integration and mobile browser smoke covering real assets."""

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi import HTTPException

from app.api import admin
from app.api.cluster import deployment_probe
from app.cluster.routing import Policy, classify


def test_deployment_center_is_admin_read_only_and_failure_isolated():
    request = SimpleNamespace()
    assert classify("/admin/deployments") == Policy.PRIMARY
    assert classify("/health/deployment") == Policy.NODE
    with patch.object(admin, "get_request_principal", return_value=None):
        assert admin.deployment_page(request).status_code == 302
        with pytest.raises(HTTPException) as exc:
            asyncio.run(admin.deployment_summary(request))
        assert exc.value.status_code == 401
    with patch.object(
        admin, "get_request_principal", return_value=SimpleNamespace(role="user")
    ):
        with pytest.raises(HTTPException) as exc:
            admin.deployment_page(request)
        assert exc.value.status_code == 403
    with patch.object(
        admin, "get_request_principal", return_value=SimpleNamespace(role="admin")
    ):
        assert admin.deployment_page(request).status_code == 200
        with patch(
            "app.control_status.summary", side_effect=RuntimeError("SYNTHETIC_KEY")
        ):
            with pytest.raises(HTTPException) as exc:
                asyncio.run(admin.deployment_summary(request))
            assert (
                exc.value.status_code == 503 and "SYNTHETIC_KEY" not in exc.value.detail
            )
            assert admin.user_manage_page(request).status_code == 200
        with patch(
            "app.control_status.summary", return_value={"nodes": [], "jobs": []}
        ):
            result = asyncio.run(admin.deployment_summary(request))
            assert result.headers["Cache-Control"] == "no-store"
            assert json.loads(result.body) == {"nodes": [], "jobs": []}
    for name in ["analytics", "announcements", "feedbacks", "user_manage"]:
        assert "/admin/deployments" in (admin.WEB_ROOT / (name + ".html")).read_text(
            "utf8"
        )


def test_deployment_probe_closed_without_key():
    with (
        patch.dict(os.environ, CONTROL_PROBE_KEY=""),
        pytest.raises(HTTPException) as error,
    ):
        deployment_probe(SimpleNamespace(headers={}))
    assert error.value.status_code == 404


@pytest.mark.skipif(
    os.getenv("RUN_CONTROL_BROWSER_TESTS") != "1", reason="requires Chromium"
)
@pytest.mark.parametrize("width", [360, 1280])
def test_mobile_dashboard(width):
    from playwright.sync_api import sync_playwright

    root = Path("control-plane/public")
    nodes = json.loads(Path("control-plane/nodes.example.json").read_text())
    for i, n in enumerate(nodes):
        n.update(
            sha=str(i + 1) * 40,
            good="d" * 40,
            previous="c" * 40,
            checked=1800000000,
            uptime=45670,
            generation="1" * 24,
            tunnel=True,
            ram=(i + 1) * 2**29,
            disk=7 * 2**30,
            cpu=4.5,
            problem="",
        )
    job = dict(
        id="12345678-1234-1234-1234-123456789abc",
        action="deploy",
        sha="2" * 40,
        state="running",
        nodes=[n["id"] for n in nodes],
        actor="ops@example.org",
        events=[
            dict(node=nodes[0]["id"], phase="checking", at=1800000000, sha="2" * 40)
        ],
        created=1800000000,
    )
    requests = []
    errors = []

    def handler(route):
        url = route.request.url
        if url.endswith("/api/state"):
            route.fulfill(
                json={
                    "actor": "ops@example.org",
                    "nodes": nodes,
                    "jobs": [job],
                    "audit": [],
                    "csrf": "local",
                }
            )
        elif url.endswith("/api/request"):
            requests.append(route.request.post_data_json)
            route.fulfill(json={"id": job["id"]})
        elif url == "https://ui.test/":
            route.fulfill(path=root / "index.html")
        elif url in ("https://ui.test/app.js", "https://ui.test/app.css"):
            route.fulfill(path=root / url.split("/")[-1])
        else:
            route.abort()

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page(viewport={"width": width, "height": 850})
        page.set_default_timeout(4000)
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.route("**/*", handler)
        page.goto("https://ui.test/")
        page.wait_for_selector("article")
        assert page.locator(".hero.alert").count() == 1

        def fits():
            assert page.evaluate("document.body.scrollWidth<=innerWidth")

        fits()
        if out := os.getenv("CP_SCREENSHOTS"):
            page.screenshot(path=f"{out}/overview-{width}.png", full_page=True)
        page.locator('nav a[href="#nodes"]').click()
        page.wait_for_selector("[data-op=restart]")
        fits()
        page.locator("[data-op=deploy][data-id=cx-example]").click()
        page.locator("#source").select_option("sha")
        page.fill("#target", "a" * 40)
        page.click("#continue")
        page.wait_for_selector("dialog#confirm[open]")
        fits()
        assert requests == []
        page.click("#submit")
        page.wait_for_selector("summary")
        fits()
        assert (
            requests[0]["nodes"] == ["cx-example"]
            and requests[0]["target"] == "a" * 40
            and requests[0]["confirm"]
        )
        page.locator("summary").first.click()
        fits()
        assert not errors
        browser.close()
