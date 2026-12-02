from __future__ import annotations

import unittest
from pathlib import Path

from fastapi.responses import FileResponse
from fastapi.testclient import TestClient

from app.api.routes import brand_icon
from app.main import app

PROJECT_ROOT = Path(__file__).resolve().parent
WEB_ROOT = PROJECT_ROOT / "app" / "web"


class BrandPageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.client = TestClient(app, base_url="https://bus.avianjay.sbs", follow_redirects=False)
        self.addCleanup(self.client.close)

    def test_root_serves_landing_page_with_links_and_share_metadata(self) -> None:
        response = self.client.get("/?utm_source=share")

        self.assertEqual(response.status_code, 200)
        self.assertIn("text/html", response.headers["content-type"])
        for markup in (
            'id="hero-title"',
            'rel="canonical" href="https://bus.avianjay.sbs/"',
            'property="og:url" content="https://bus.avianjay.sbs/"',
            'property="og:image" content="https://bus.avianjay.sbs/landing-assets/share.png"',
            'name="twitter:image" content="https://bus.avianjay.sbs/landing-assets/share.png"',
            'href="https://busapp.avianjay.sbs/"',
            'href="https://busapp.avianjay.sbs/search"',
            'href="https://busapp.avianjay.sbs/map"',
            'href="/about#account"',
            'href="/privacy-policy"',
            'href="/terms-of-service"',
        ):
            self.assertIn(markup, response.text)

    def test_landing_assets_are_served_by_the_main_app(self) -> None:
        for path, media_type in (
            ("/landing.css", "text/css"),
            ("/landing-assets/YABus-black.svg", "image/svg+xml"),
            ("/landing-assets/favicon.png", "image/png"),
            ("/landing-assets/share.png", "image/png"),
            *(
                (f"/landing-assets/{name}.webp", "image/webp")
                for name in ("home", "arrival", "map", "modes", "metro")
            ),
        ):
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 200)
                self.assertTrue(response.headers["content-type"].startswith(media_type))
                self.assertEqual(response.content, (WEB_ROOT / path.lstrip("/")).read_bytes())

        for path in ("/", "/landing.css", "/landing-assets/share.png"):
            with self.subTest(path=path):
                response = self.client.head(path)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.content, b"")

        self.assertEqual(self.client.get("/landing-assets/missing.png").status_code, 404)

    def test_brand_icon_returns_png(self) -> None:
        response = brand_icon()

        self.assertIsInstance(response, FileResponse)
        self.assertEqual(
            Path(response.path),
            WEB_ROOT / "static" / "icon_transparent.png",
        )
        self.assertEqual(response.media_type, "image/png")

    def test_about_page_preserves_account_information_and_login_link(self) -> None:
        response = self.client.get("/about")
        self.assertEqual(response.status_code, 200)
        html = response.text

        self.assertIn("<h1 id=\"page-title\">YetAnotherBusApp</h1>", html)
        self.assertIn("應用程式用途", html)
        self.assertIn("Google 或 Discord OAuth", html)
        self.assertIn('href="https://busapp.avianjay.sbs/"', html)
        self.assertIn('href="#features"', html)
        self.assertIn('href="#account"', html)
        self.assertIn('href="/auth"', html)
        self.assertIn('href="/privacy-policy"', html)
        self.assertIn('href="/terms-of-service"', html)
        self.assertIn('aria-label="主要導覽"', html)


if __name__ == "__main__":
    unittest.main()
