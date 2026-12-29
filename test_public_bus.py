from __future__ import annotations

import json
import os
import re
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from xml.etree import ElementTree as ET

from fastapi.testclient import TestClient

from app.api import public_bus
from app.cluster.routing import Policy, classify
from app.config import CITY_PREFIX_TO_NAME
from app.db import get_connection, init_db
from app.integrations.transit import app_route_path
from app.main import create_app
from app.rate_limit import reset_rate_limit_state
from cluster_test_utils import make_settings

ORIGIN = "https://bus.avianjay.sbs"
ROUTE = "/bus/taichung/TXG00300"


def seed(path):
    init_db(path)
    with get_connection(path) as db, db:
        for uid, name in [
            ("TXG00300", "300"),
            ("TXG20", "20"),
            ("INTTHB100", "100"),
            ("TPE001", "紅1</script><script>alert(1)</script>"),
            ("TXGempty", "空路線"),
        ]:
            db.execute("INSERT INTO routes(routeid, name) VALUES (?, ?)", (uid, name))
            for direction, names in enumerate(
                [
                    ["臺中車站", "市政府", "海線轉運站"],
                    ["海線轉運站", "臺中車站"],
                ]
            ):
                db.execute(
                    "INSERT INTO paths(routeid,pathid,name) VALUES (?,?,?)",
                    (uid, direction, "往" + names[-1]),
                )
                if uid == "TXGempty" or (uid == "TXG20" and not direction):
                    continue
                for seq, stop in enumerate(names, 1):
                    db.execute(
                        "INSERT INTO stops VALUES (?,?,?,?,?,NULL,24,120)",
                        (uid, direction, seq, str(seq), stop),
                    )
        db.execute("INSERT INTO route_subroutes VALUES ('TXGalias','TXG00300',1)")
        db.execute("""INSERT INTO operators(operator_id,name) VALUES ('a','客運 & <範例>')""")
        db.execute("INSERT INTO route_operators VALUES ('TXG00300','a',1)")
        for seq, (direction, kind, data) in enumerate(
            [
                (0, "timetable", {"stop_times": [{"seq": 1, "stopid": "1", "departure": "06:20:00"}]}),
                (0, "timetable", {"stop_times": [{"seq": 2, "stopid": "2", "departure": "06:33"}]}),
                (0, "timetable", {"stop_times": []}),
                (1, "frequency", {"start": "7:00", "end": "09:00", "min_headway": 5, "max_headway": 10}),
            ]
        ):
            db.execute(
                "INSERT INTO route_schedules VALUES ('TXG00300','',?,?,?,?,?)",
                (direction, kind, seq, '{"mon":1,"tue":1}', json.dumps(data)),
            )


def locations(xml):
    return [elem.text for elem in ET.fromstring(xml).findall(".//{*}loc")]


class PublicBusTests(unittest.TestCase):
    def setUp(self):
        reset_rate_limit_state()
        self.addCleanup(reset_rate_limit_state)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.settings = make_settings(
            Path(temp.name), auth_public_base_url=ORIGIN, app_public_base_url="https://busapp.avianjay.sbs"
        )
        seed(self.settings.db_path)
        self.client = TestClient(create_app(self.settings), follow_redirects=False)
        self.addCleanup(self.client.close)

    def test_discovery_chain_works_without_javascript_or_realtime_services(self):
        self.assertEqual(set(public_bus.REGIONS), set(CITY_PREFIX_TO_NAME))
        home = self.client.get("/").text
        self.assertIn('href="/bus"', home)
        self.assertIn('"@type":"WebSite"', home)
        directory = self.client.get("/bus").text
        self.assertIn('href="/bus/taichung"', directory)
        self.assertIn('href="/bus/intercity"', directory)
        self.assertNotIn("新北市", directory)
        city = self.client.get("/bus/taichung").text
        self.assertIn(f'href="{ROUTE}"', city)
        self.assertLess(city.index("TXG20"), city.index("TXG00300"))
        self.assertNotIn("TXGempty", city)
        response = self.client.get(ROUTE + "?utm_source=bot", headers={"host": "example.invalid"})
        self.assertEqual(response.status_code, 200)
        self.assertNotIn("example.invalid", response.text)
        self.assertNotIn("utm_source", response.text)
        for fragment in (
            f'rel="canonical" href="{ORIGIN}{ROUTE}"',
            f'property="og:url" content="{ORIGIN}{ROUTE}"',
            "台中市公車 300 路",
            "臺中車站 → 海線轉運站",
            "市政府",
            "客運 &amp; &lt;範例&gt;",
            'data-path="0"',
            'data-path="1"',
            "06:20",
            "07:00–09:00",
            "5–10 分一班",
            "https://busapp.avianjay.sbs" + app_route_path("TXG00300"),
        ):
            self.assertIn(fragment, response.text)
        self.assertNotIn("06:33", response.text)
        self.assertNotIn("時刻表", self.client.get("/bus/taichung/TXG20").text)
        self.assertIn("/route/inter/", self.client.get("/bus/intercity/INTTHB100").text)

    def test_untrusted_names_are_escaped_in_html_and_json_ld(self):
        response = self.client.get("/bus/taipei/TPE001")
        self.assertNotIn("<script>alert", response.text)
        self.assertIn("&lt;script&gt;", response.text)
        script = re.search(r'<script type="application/ld\+json">(.*?)</script>', response.text)
        data = json.loads(script.group(1))
        self.assertEqual(data["@type"], "BreadcrumbList")
        self.assertEqual([entry["position"] for entry in data["itemListElement"]], [1, 2, 3, 4])
        self.assertEqual(data["itemListElement"][-1]["item"], ORIGIN + "/bus/taipei/TPE001")

    def test_alias_redirects_and_unknown_or_empty_routes_return_404(self):
        alias = self.client.get("/bus/taichung/TXGalias?source=foo")
        self.assertEqual(alias.status_code, 301)
        self.assertEqual(alias.headers["location"], ROUTE)
        for path in (
            "/bus/bogus",
            "/bus/taipei/TXG00300",
            "/bus/taichung/TXGempty",
            "/bus/taichung/TXGunknown",
            "/bus/kaohsiung",
            "/sitemap-1.xml",
        ):
            self.assertEqual(self.client.get(path).status_code, 404, path)

    def test_public_crawl_surface_includes_only_canonical_pages(self):
        robots = self.client.get("/robots.txt")
        self.assertIn(f"Sitemap: {ORIGIN}/sitemap.xml", robots.text)
        response = self.client.get("/sitemap.xml")
        self.assertEqual(response.headers["content-type"], "application/xml")
        urls = locations(response.content)
        expected = [
            "/",
            "/about",
            "/privacy-policy",
            "/terms-of-service",
            "/bus",
            "/bus/taichung",
            ROUTE,
            "/bus/taichung/TXG20",
            "/bus/taipei",
            "/bus/taipei/TPE001",
            "/bus/intercity",
            "/bus/intercity/INTTHB100",
        ]
        self.assertCountEqual(urls, [ORIGIN + path for path in expected])
        for url in urls:
            page = self.client.get(url)
            self.assertEqual(page.status_code, 200, url)
            self.assertIn(f'rel="canonical" href="{url}"', page.text)
            self.assertNotIn("x-robots-tag", page.headers)
        for path in (
            "/auth",
            "/auth/complete",
            "/account",
            "/api/v1/privacy-policy",
            "/api/v1/terms-of-service",
        ):
            self.assertEqual(self.client.get(path).headers.get("x-robots-tag"), "noindex", path)
        for path in (
            "/bus",
            ROUTE,
            "/robots.txt",
            "/sitemap.xml",
            "/landing-assets/bus.js",
            "/landing-assets/bus.css",
        ):
            self.assertIs(classify(path), Policy.PUBLIC)
            head = self.client.head(path)
            self.assertEqual(head.status_code, 200, path)
            self.assertEqual(head.content, b"")

    def test_large_catalog_splits_into_nonoverlapping_sitemaps(self):
        urls = locations(self.client.get("/sitemap.xml").content)
        with patch.object(public_bus, "SITEMAP_SIZE", 5):
            index = self.client.get("/sitemap.xml").content
            self.assertTrue(ET.fromstring(index).tag.endswith("sitemapindex"))
            split = []
            for url in locations(index):
                part = locations(self.client.get(url).content)
                self.assertLessEqual(len(part), 5)
                split.extend(part)
            self.assertEqual(split, urls)
            self.assertEqual(self.client.get("/sitemap-4.xml").status_code, 404)

    def test_replacement_snapshot_invalidates_cached_routes(self):
        self.assertIn(ORIGIN + ROUTE, locations(self.client.get("/sitemap.xml").content))
        other = self.settings.db_path.with_name("next.db")
        seed(other)
        with get_connection(other) as db, db:
            db.execute("DELETE FROM routes WHERE routeid='TXG00300'")
        other.replace(self.settings.db_path)
        self.assertNotIn(ORIGIN + ROUTE, locations(self.client.get("/sitemap.xml").content))
        self.assertEqual(self.client.get(ROUTE).status_code, 404)

    def test_unavailable_snapshot_never_creates_a_db_or_caches_empty_results(self):
        self.settings.db_path.unlink()
        for path in ("/sitemap.xml", "/bus", ROUTE):
            response = self.client.get(path)
            self.assertEqual(response.status_code, 503)
            self.assertIn("retry-after", response.headers)
            self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertFalse(self.settings.db_path.exists())
        init_db(self.settings.db_path)
        self.assertEqual(self.client.get("/bus").status_code, 503)
        seed(self.settings.db_path)
        self.assertEqual(self.client.get("/bus").status_code, 200)

    @unittest.skipUnless(os.getenv("RUN_BUS_BROWSER_TESTS") == "1", "Requires Playwright/Chromium")
    def test_mobile_filter_directions_and_on_demand_arrivals(self):
        from playwright.sync_api import sync_playwright

        calls = []

        def bridge(route):
            url = route.request.url
            if url == ORIGIN + "/api/v1/routes/TXG00300/realtime":
                calls.append(url)
                now = int(time.time())
                if len(calls) > 1:
                    route.fulfill(status=503)
                    return
                route.fulfill(
                    json={
                        "eta_reference_at": now - 10,
                        "updated_at": now - 20,
                        "paths": [
                            {
                                "pathid": 0,
                                "stops": [
                                    {"stopid": "1", "eta": 125},
                                    {"stopid": "2", "eta": 20, "updated_at": now - 120},
                                ],
                            },
                            {"pathid": 1, "stops": [{"stopid": "1", "message": "末班駛離"}]},
                        ],
                    }
                )
            elif url.startswith(ORIGIN + "/"):
                response = self.client.get(url)
                route.fulfill(
                    status=response.status_code,
                    body=response.content,
                    content_type=response.headers["content-type"],
                )
            else:
                route.abort()

        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(executable_path=os.getenv("BUS_TEST_BROWSER_EXECUTABLE"))
            page = browser.new_page(viewport={"width": 360, "height": 780})
            page.set_default_timeout(4000)
            page.route("**/*", bridge)
            page.goto(ORIGIN + "/bus/taichung")
            page.locator("#filter").fill("300")
            self.assertEqual(page.locator(".routes li:visible").count(), 1)
            page.locator(".routes a:visible").click()
            self.assertEqual(page.url, ORIGIN + ROUTE)
            self.assertEqual(calls, [])
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
            page.locator("#arrivals").click()
            page.get_by_text("約 2 分").wait_for()
            self.assertEqual(page.locator('[data-path="1"] [data-stop="1"]').text_content(), "末班駛離")
            self.assertEqual(page.locator('[data-path="0"] [data-stop="2"]').text_content(), "—")
            page.locator("#arrivals").click()
            page.get_by_text("暫時無法", exact=False).wait_for()
            self.assertEqual(page.locator('[data-path="0"] [data-stop="1"]').text_content(), "")
            self.assertEqual(len(calls), 2)
            browser.close()
