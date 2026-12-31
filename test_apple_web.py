"""Exercise the HTTP flow with locally signed ID tokens and no Apple network calls."""

from dataclasses import replace
import html
import json
import logging
import os
import unittest
from unittest import mock
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from cryptography.hazmat.primitives import serialization
from fastapi import FastAPI
from fastapi.testclient import TestClient
import jwt

from app import apple_auth
from app.api import auth
from app.auth_service import OAuthIdentity, _upsert_login, authenticate_token
from app.db import get_connection
from app.main import configure_cors
from app.rate_limit import reset_rate_limit_state
import test_apple_auth as fixtures


SERVICES_ID = "test.example.web"
START = "/api/v1/auth/apple-start"
LINK = "/api/v1/auth/link/apple-start"
CALLBACK = "/api/v1/auth/apple-callback"
CONFIG = "/api/v1/auth/apple-web-config"
WEB = "https://busapp.avianjay.sbs"


class AppleWebTests(fixtures._Case):
    def setUp(self):
        super().setUp()
        reset_rate_limit_state()
        self.settings = replace(
            fixtures._settings(self.db_path, revocation=True),
            apple_sign_in_services_id=SERVICES_ID,
        )
        self.app = FastAPI()
        self.app.state.settings = self.settings
        self.app.include_router(auth.router)
        configure_cors(self.app, (WEB, "http://localhost:8080"))
        self.client = TestClient(
            self.app, base_url=self.settings.auth_public_base_url, follow_redirects=False
        )
        self.addCleanup(self.client.close)
        self.post = self.enterContext(mock.patch.object(apple_auth.requests, "post"))
        self.device = str(uuid4())

    def start(self, **params):
        response = self.client.get(START, params={"device_key": self.device, **params})
        self.assertEqual(response.status_code, 302)
        for flag in ("Secure", "HttpOnly", "SameSite=none", "Max-Age=600"):
            self.assertIn(flag, response.headers["set-cookie"])
        url = urlsplit(response.headers["location"])
        self.assertEqual(url._replace(query="").geturl(), apple_auth.APPLE_AUTHORIZE_URL)
        query = parse_qs(url.query)
        self.assertEqual(query["client_id"], [SERVICES_ID])
        self.assertEqual(query["redirect_uri"], [self.settings.auth_public_base_url + CALLBACK])
        self.assertEqual(query["response_mode"], ["form_post"])
        self.assertEqual(query["response_type"], ["code"])
        self.assertEqual(query["scope"], ["name email"])
        state = query["state"][0]
        self.assertEqual(query["nonce"], [apple_auth.hash_nonce(state)])
        return state

    def token_response(self, state, **claims):
        token = fixtures._identity_token(**{
            "aud": SERVICES_ID, "nonce": apple_auth.hash_nonce(state), **claims,
        })
        self.post.return_value = fixtures._AppleResponse(
            200, {"id_token": token, "refresh_token": "test-refresh"}
        )

    def finish(self, state, **fields):
        response = self.client.post(CALLBACK, data={"state": state, "code": "test-code", **fields})
        self.assertEqual(response.status_code, 303)
        self.assertEqual(response.headers["cache-control"], "no-store")
        location = urlsplit(response.headers["location"])
        self.assertNotIn("test-code", response.headers["location"])
        self.assertNotIn("test-refresh", response.headers["location"])
        return location._replace(fragment="").geturl(), parse_qs(location.fragment)

    def test_disabled_without_dedicated_services_id_and_key(self):
        self.assertEqual(self.client.get(CONFIG).json(), {"enabled": True})
        for changes in (
            {"apple_sign_in_services_id": None},
            {"apple_sign_in_services_id": fixtures.BUNDLE_ID},
            {"apple_sign_in_private_key": None},
            {"auth_public_base_url": "http://example.test"},
        ):
            self.app.state.settings = replace(self.settings, **changes)
            self.assertEqual(self.client.get(CONFIG).json(), {"enabled": False})
            self.assertEqual(self.client.get(START, params={"device_key": self.device}).status_code, 503)
        self.assertEqual(self._count("SELECT count(*) FROM auth_oauth_states"), 0)

    def test_web_login_then_flutter_and_native_share_an_account(self):
        state = self.start()
        self.token_response(state)
        url, params = self.finish(state, user=json.dumps({
            "name": {"lastName": "王", "firstName": "小明"}, "email": "untrusted@example.test"
        }))
        self.assertEqual(url, self.settings.auth_public_base_url + "/auth/complete")
        self.assertEqual(params["provider"], ["apple"])
        self.assertEqual(params["display_name"], ["王小明"])
        self.assertIsNotNone(authenticate_token(self.settings, params["token"][0]))
        self.assertNotIn(auth.APPLE_BROWSER_COOKIE, self.client.cookies)
        self.assertEqual(self.post.call_args.args[0], apple_auth.APPLE_TOKEN_URL)
        data = self.post.call_args.kwargs["data"]
        self.assertEqual(data["redirect_uri"], self.settings.auth_public_base_url + CALLBACK)
        self.assertEqual(data["code"], "test-code")
        self.assertEqual(data["client_id"], SERVICES_ID)
        claims = jwt.decode(
            data["client_secret"],
            serialization.load_pem_private_key(fixtures.EC_KEY_PEM.encode(), None).public_key(),
            algorithms=["ES256"], audience=apple_auth.APPLE_ISSUER,
        )
        self.assertEqual(claims["sub"], SERVICES_ID)
        self.assertEqual(self._count(
            "SELECT count(*) FROM account_apple_tokens WHERE client_id=? AND refresh_token=?",
            SERVICES_ID, "test-refresh",
        ), 1)
        state = self.start(redirect=WEB + "/app/")
        self.token_response(state, email=None)
        url, again = self.finish(state, user="not JSON")
        self.assertEqual(url, WEB + "/app/")
        self.assertEqual(again["account_id"], params["account_id"])
        self.assertEqual(again["display_name"], ["王小明"])
        self.assertEqual(self._count(
            "SELECT count(*) FROM account_oauth_identities WHERE email=?",
            "relay@privaterelay.appleid.com",
        ), 1)
        native = self._apple_login(authorization_code="")
        self.assertEqual(str(native.account_id), params["account_id"][0])

    def test_browser_binding_cancellation_and_replay(self):
        state = self.start(redirect=WEB + "/app/")
        self.assertIn("error", self.finish("another-state")[1])
        url, result = self.finish(state, code="", error="user_cancelled_authorize")
        self.assertEqual(url, WEB + "/app/")
        self.assertEqual(result, {"error": ["user_cancelled_authorize"]})
        self.client.cookies.set(auth.APPLE_BROWSER_COOKIE, state)
        self.assertIn("error", self.finish(state)[1])
        self.post.assert_not_called()

    def test_bad_redirect_or_state_is_rejected_before_exchange(self):
        for params in (
            {"platform": "app"},
            {"redirect": "https://other.example/"},
            {"redirect": "https://busapp.avianjay.sbs:8443/app/"},
        ):
            response = self.client.get(START, params={"device_key": self.device, **params})
            self.assertEqual(response.status_code, 400)
        for field in ("expires_at=0", "provider='google'"):
            state = self.start()
            with get_connection(self.app_db_path) as db:
                db.execute(f"UPDATE auth_oauth_states SET {field}")
                db.commit()
            self.assertIn("error", self.finish(state)[1])
        self.post.assert_not_called()

    def test_exchange_is_required_and_tokens_are_not_interchangeable(self):
        for claims in ({"aud": fixtures.BUNDLE_ID}, {"nonce": "other"}, {"expires_in": -600}):
            state = self.start()
            self.token_response(state, **claims)
            _, result = self.finish(state, id_token=fixtures._identity_token())
            self.assertEqual(set(result), {"error"})
        state = self.start()
        self.post.return_value = fixtures._AppleResponse(400, {"error": "test-code"})
        self.assertIn("error", self.finish(state)[1])
        with self.assertRaises(auth.AuthError):
            self._apple_login(identity_token=fixtures._identity_token(aud=SERVICES_ID))
        self.assertEqual(self._count("SELECT count(*) FROM accounts"), 0)

    def test_link_cors_and_existing_account(self):
        headers = {
            "Origin": WEB, "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "authorization,content-type",
        }
        preflight = self.client.options(LINK, headers=headers)
        self.assertEqual(preflight.headers.get("access-control-allow-credentials"), "true")
        self.assertEqual(preflight.headers.get("access-control-allow-origin"), WEB)
        self.assertNotIn("access-control-allow-credentials", self.client.options(
            "/api/v1/auth/logout", headers=headers
        ).headers)
        headers["Origin"] = "http://localhost:8080"
        self.assertEqual(self.client.options(LINK, headers=headers).status_code, 400)
        self.assertEqual(self.client.post(LINK, json={}).status_code, 401)
        login = _upsert_login(
            self.settings, identity=OAuthIdentity("google", "google-user", None, None, None),
            device_key=self.device, redirect_uri="",
        )
        for expected, redirect in (("linked", WEB + "/app/"), ("already_linked", "")):
            response = self.client.post(
                LINK, headers={"Origin": WEB, "Authorization": "Bearer " + login.token},
                json={"platform": "web", "redirect": redirect},
            )
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.headers.get("access-control-allow-credentials"), "true")
            state = parse_qs(urlsplit(response.json()["authorization_url"]).query)["state"][0]
            self.token_response(state)
            url, result = self.finish(state)
            self.assertEqual(url, redirect or self.settings.auth_public_base_url + "/account")
            self.assertEqual(result, {"provider": ["apple"], "link_status": [expected]})
        self.assertEqual(self._count("SELECT count(*) FROM accounts"), 1)
        self.assertIsNotNone(authenticate_token(self.settings, login.token))

    def test_deleted_link_context_does_not_turn_into_login(self):
        login = self._apple_login(authorization_code="")
        response = self.client.post(LINK, headers={"Authorization": "Bearer " + login.token}, json={})
        state = parse_qs(urlsplit(response.json()["authorization_url"]).query)["state"][0]
        with get_connection(self.app_db_path) as db:
            db.execute("DELETE FROM auth_link_state_contexts")
            db.commit()
        self.assertIn("error", self.finish(state)[1])
        self.post.assert_not_called()
        self.assertIsNotNone(authenticate_token(self.settings, login.token))

    @unittest.skipUnless(os.getenv("RUN_MCP_BROWSER_TESTS") == "1", "Requires Playwright Chromium")
    def test_chromium_cross_site_post_and_account_page(self):
        from playwright.sync_api import sync_playwright

        previous = logging.root.manager.disable
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, previous)
        # Intercept both production-shaped origins so that the Flutter Web
        # link request is cross-origin but same-site, just as in deployment.
        origin = "https://bus.avianjay.sbs"
        self.app.state.settings = replace(self.settings, auth_public_base_url=origin)
        self.enterContext(mock.patch.object(
            apple_auth, "APPLE_AUTHORIZE_URL", "https://apple.example.org/auth/authorize"
        ))
        redirects = []

        def bridge(route):
            request = route.request
            url = urlsplit(request.url)
            if url.hostname == "apple.example.org" and url.path == "/auth/authorize":
                state = parse_qs(url.query)["state"][0]
                self.token_response(state, sub="second-apple" if state.startswith("link.") else "first-apple")
                route.fulfill(
                    content_type="text/html",
                    body=f"""<form method="post" action="{origin}{CALLBACK}">
                    <input name="code" value="test-code">
                    <input name="state" value="{html.escape(state)}">
                    <button>Continue</button></form>""",
                )
            elif request.url.startswith(WEB + "/app/"):
                route.fulfill(content_type="text/html", body="<p>Web app</p>")
            elif request.url.startswith(origin + "/"):
                # Keep only cookies sent by Chromium, not TestClient's own jar.
                self.client.cookies.clear()
                response = self.client.request(
                    request.method, request.url, headers=request.all_headers(),
                    content=request.post_data_buffer,
                )
                headers = dict(response.headers)
                headers.pop("content-length", None)
                if response.is_redirect:
                    # Playwright does not intercept subsequent hops of a
                    # fulfilled redirect on all Chrome versions. Start a fresh
                    # navigation to the actual Location, keeping Set-Cookie.
                    redirects.append((url.path, response.status_code))
                    target = html.escape(headers.pop("location"))
                    headers["content-type"] = "text/html"
                    route.fulfill(
                        status=200, headers=headers,
                        body=f'<meta http-equiv="refresh" content="0;url={target}">',
                    )
                    return
                route.fulfill(status=response.status_code, headers=headers, body=response.content)
            else:
                route.abort()

        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(
                channel="chromium", executable_path=os.getenv("MCP_TEST_BROWSER_EXECUTABLE"),
            )
            try:
                context = browser.new_context()
                context.route("**/*", bridge)
                page = context.new_page()
                page.set_default_timeout(8000)
                page.goto(origin + "/auth")
                page.locator("#appleLogin").click()
                page.locator("button").click()
                page.wait_for_url(origin + "/account")
                page.get_by_text("Apple 已連結", exact=True).wait_for()
                self.assertEqual(redirects, [(START, 302), (CALLBACK, 303)])
                self.assertEqual(self.post.call_count, 1)
                self.assertNotIn("#", page.url)

                # The web app uses a different bearer account than the API's
                # existing session cookie. The callback must link the former.
                login = _upsert_login(
                    self.settings, identity=OAuthIdentity("google", "other", None, None, None),
                    device_key=str(uuid4()), redirect_uri="",
                )
                page.goto(WEB + "/app/")
                page.evaluate(
                    """async ([url, token]) => {
                      const response = await fetch(url, {
                        method: 'POST', credentials: 'include',
                        headers: {Authorization: 'Bearer ' + token, 'Content-Type': 'application/json'},
                        body: JSON.stringify({platform: 'web', redirect: location.href})
                      });
                      location.assign((await response.json()).authorization_url);
                    }""",
                    [origin + LINK, login.token],
                )
                page.locator("button").click()
                page.wait_for_url(WEB + "/app/#*")
                self.assertEqual(parse_qs(urlsplit(page.url).fragment), {
                    "link_status": ["linked"], "provider": ["apple"],
                })
                self.assertEqual(self._count(
                    "SELECT count(*) FROM account_oauth_identities WHERE account_id=? "
                    "AND provider='apple' AND provider_user_id='second-apple'", login.account_id,
                ), 1)
            finally:
                browser.close()
