# YABus MCP and account authorization

This server exposes standard Streamable HTTP MCP for ChatGPT, Claude and Gemini
Connected Apps. Platform enrollment is separate from deploying this code.

## Endpoints

| Endpoint | Access | Tools |
| --- | --- | --- |
| `/mcp/public` | Anonymous, read-only | Route/stop search, nearby stops, route stops, arrivals, station arrivals, service alerts and schedules |
| `/mcp` | OAuth; each tool needs its own scope | All public tools, favorites, and the account tools below |

The separate public endpoint gives clients that authenticate an entire connection
a consistent workflow. It never registers an account tool, with or without a
bearer token. Connecting `/mcp` requires account linking before tools can run.
Both endpoints use the existing transit services and caches. Tool names, input
schemas, annotations, per-tool `securitySchemes` and structured output schemas are
discoverable using `tools/list`; `/mcp` lists every tool to every token, and a
call without the needed scope returns an `insufficient_scope` challenge (below).

### Account tools

| Tool | Scope | Annotations | What it does |
| --- | --- | --- | --- |
| `get_my_favorites`, `get_favorite_arrivals` | `favorites:read` | read-only | Cloud-synced favorites (unchanged) |
| `list_my_devices` | `devices:read` | read-only | Signed-in devices: name, platform, last seen, `can_start_trip`, `can_receive_reminders`, `can_receive_route_share`. Never push tokens, FIDs or locations |
| `request_trip_tracking` | `trips:write` | write, additive, open world | Ask a phone to track route/direction/boarding → destination. The phone shows a notification; tracking starts only after the user confirms there |
| `list_my_trip_requests`, `get_trip_status` | `trips:read` | read-only | Requests from any client, with status and `progress` |
| `cancel_trip_request` | `trips:write` | write, destructive, idempotent | Cancel a request the phone has not started |
| `create_arrival_reminder` | `reminders:write` | write, additive, open world | Weekly window, one-time from now (5–180 min) or one-time window on a date up to 7 days ahead; threshold 1–30 min; channels `app`, `discord` or both |
| `list_my_reminders` | `reminders:read` | read-only | Every reminder of the account with `state`, last trigger and per-channel `delivery` |
| `update_arrival_reminder` | `reminders:write` | write, destructive, idempotent | Pause (`enabled=false`), resume, or change threshold, channels or schedule |
| `delete_arrival_reminder` | `reminders:write` | write, destructive, idempotent | Delete |
| `send_route_to_device` | `notifications:write` | write, additive, open world | Push a route, optionally direction and stop, to one device; tapping it opens that route in YABus, view only |

These tools call the same service layer as the app and the Discord bot
(`app/integrations`: devices, trips, reminders, shares, push). There is no second
reminder or trip system and MCP never goes through the bot. The account comes
from the verified access token (subject and grant); no tool takes an account ID.
An MCP client is its own actor (`AccountActor(kind="mcp")` with client ID, grant
ID and scopes); it cannot use the Discord service token, an app device token or
device-only endpoints, and MCP access tokens are rejected by the REST account API.

**Writes take two calls.** The first call validates everything against server
data (device, capability and sign-in, route, direction, stop order, schedule,
Discord link) and returns `status: confirmation_required`, a summary built from
server data and a `confirmation_token` (10 minutes, single use, bound to this
grant, tool and the exact arguments). Nothing happens until the same call is
repeated with the token, which the assistant must do only after the user
explicitly agreed. Repeating a confirmed call with the same token returns the
stored result (`replayed: true`) instead of acting again, and the service layer
also de-duplicates identical trip requests, route shares (2 minutes) and
reminders. This confirmation step and the tool annotations are there for the
client to ask the user; neither is a security boundary. The boundaries are the
scopes the user approved, the limits, server-side validation and the phone's own
confirmation before any trip tracking.

**Notifications carry no requester text.** Trip requests, reminders and route
shares are built by the server from validated transit data with fixed wording
("AI 助理傳來的…" when an MCP client asked). The registered client name is shown
only as a label on YABus pages and lists, never in a notification. There is no
parameter for free text, URLs or FCM payloads, so `/mcp` cannot be used as a
general push relay.

**Accepted is not delivered.** `push_status: sent` means Firebase accepted the
message. A trip request's `status` is what the phone reported (`delivered` when
it fetched the request, `opened`, `started` only once tracking was confirmed);
a route share becomes `opened` when the app reports the tap. Reminders record
`delivery.app` (`sent` = accepted by FCM) and `delivery.discord` (`queued`,
`delivered` = Discord accepted the DM, `failed`, `skipped:link_inactive`)
separately from `last_status`.

**No silent tracking.** No tool can start location or background tracking. A
trip request is a visible notification; the app starts its existing trip monitor
only after the user taps and confirms, exactly as for requests from Discord.
Route shares open a view-only route screen.

### Limits

| Limit | Default | Setting |
| --- | --- | --- |
| Account tool calls per account (all its AI clients) | 60 / minute | `MCP_ACCOUNT_CALLS_PER_MINUTE` |
| Account tool calls per OAuth client (all accounts) | 1200 / minute | `MCP_CLIENT_CALLS_PER_MINUTE` |
| Confirmed writes per account | 20 / 10 minutes (summaries: 3×) | `MCP_ACCOUNT_WRITES_PER_10_MINUTES` |
| Confirmed writes per OAuth client | 600 / 10 minutes (summaries: 3×) | `MCP_CLIENT_WRITES_PER_10_MINUTES` |
| Trip requests from MCP per account | 5 / 10 minutes, counted in app.db | — |
| Route shares from MCP per account | 10 / 10 minutes, counted in app.db | — |

The per-minute and per-10-minute limits are in process memory like the existing
request limits (each worker counts separately); the two phone-reaching budgets
are counted in the primary's app.db and hold across workers and restarts. The
existing per-IP guard on `/mcp` still applies. A limited confirmed call does not
use up its confirmation token.

The primary's integration engine deletes route shares after 30 days and
confirmation records a day after they expire; trip requests and reminders keep
the existing retention (until the account is deleted).

Favorites are the **last cloud-synced** document, including v1 boarding favorites
and v2 route/station/boarding groups. The result includes revision/update timestamps.
No document means “upload favorites from YABus,” not “this user has no favorites.”
Legacy boarding favorites without a raw StopID return a labelled whole-route result;
the assistant must resolve the stop by name instead of treating a local integer
identifier as a TDX stop ID. Favorite arrival queries are paginated at five entries
per request. Query timestamps are not substituted for source freshness timestamps.

## Deployment

1. Install `requirements.txt` using Python 3.13. MCP SDK 1.30.x handles the protocol,
   OAuth authorization requests and PKCE verification.
2. Configure `AUTH_PUBLIC_BASE_URL` to the public HTTPS **origin** of this server
   (no path/query). The same origin is issuer and basis for the `/mcp` audience.
   Existing Google/Discord login credentials and registered callback URLs are reused.
   Apple is available when [web Sign in with Apple](README.md#sign-in-with-apple)
   is configured. Allow its cross-site POST to `/api/v1/auth/apple-callback`.
3. Start the existing app normally. MCP tables are created idempotently in the
   application SQLite database during startup, never in the downloadable transit DB.
4. Preserve Authorization, Origin, Accept and MCP-Protocol-Version headers through
   the proxy. Permit POST and GET to the MCP endpoints. Configure Uvicorn's trusted
   proxy addresses so HTTPS and client addresses are correct; never trust forwarded
   headers from arbitrary clients. Host/Origin validation uses the configured origin
   and existing allowed app origins. Configure edge rate limits as appropriate.
5. Exclude query strings on `/authorize`, `/oauth/*` and `/api/v1/auth/*` in reverse
   proxy/CDN access logs. The application installs the corresponding Uvicorn log
   filter, and application request logs already record only the path.

HTTP on localhost/127.0.0.1 is allowed for local development only. No new model API
key is needed: the AI client calls YABus; YABus does not invoke a model itself.

## OAuth

Discovery: `/.well-known/oauth-authorization-server` and
`/.well-known/oauth-protected-resource/mcp`. Dynamic registration: `/register`.
Authorization/token/revocation endpoints: `/authorize`, `/token`, `/revoke`.

Supported client authentication: public clients (`none`), `client_secret_post`,
and `client_secret_basic`. Choose DCR or register a client and configure its issued
credentials in the platform. CIMD is not advertised. Redirect URIs are registered
exactly and must use HTTPS (loopback HTTP for development); wildcards are not accepted.
An absent resource parameter defaults to this server; a different resource is rejected.

### Scopes

`favorites:read`, `devices:read`, `trips:read`, `trips:write`, `reminders:read`,
`reminders:write`, `notifications:write`. Discovery (`scopes_supported` in both the
authorization-server and the protected-resource metadata) lists all of them.
A read scope is not implied by the matching write scope.

* An authorization request **without** `scope` gets `favorites:read` only, as before.
  MCP clients that follow the current specification ask for `scopes_supported`.
* The consent page lists every requested permission with what it allows and marks
  write permissions. The user can uncheck any of them; the token response `scope`
  says what was granted. A consent cannot grant a scope that was not requested.
* Each grant stores its approved scopes. Access and refresh tokens carry a subset
  and are intersected with the grant on every load, so **an existing grant never
  gains a scope**. Refresh cannot widen. Grants from before granular scopes have
  no stored scopes and mean exactly `favorites:read`.
* **Re-authorization** for more (or fewer) permissions is a new authorization the
  user approves. Once its code is exchanged, it replaces the same client's older
  grant for that account; open trip requests and route shares move to the new
  grant if it has the matching write scope and are cancelled otherwise. Dynamic
  clients registered before granular scopes may request the new scopes; a new
  registration is bound to the `scope` it registered (all supported scopes when it
  registered none).
* Every tool checks its scope on the server. A missing scope returns an error
  result with `_meta["mcp/www_authenticate"]`:
  `Bearer resource_metadata="…/.well-known/oauth-protected-resource/mcp", error="insufficient_scope", scope="<granted + needed>"`.
  ChatGPT uses this to offer re-authorization; other clients show the error text.
  No HTTP-level 403 is sent, so existing read-only connections keep working.

### Revocation and what outlives it

Revoking a grant (at `/oauth/connections`, with `/revoke`, by refresh-token reuse
detection, or by a replacing re-authorization) happens in one transaction with:

* **Trip requests** the grant created that the phone has not finished are
  cancelled; an old notification can no longer start tracking. Tracking already
  started stays on the phone and is never stopped remotely.
* **Route shares** not yet handed to FCM are cancelled.
* The grant is checked again when a push is built and when the phone fetches
  pending requests, so a revocation or expiry after queuing still wins. A message
  FCM already accepted cannot be recalled.
* **Reminders** the user confirmed belong to the account: they keep notifying
  after the grant is revoked or expires, show `source: mcp` with the client name
  in the app, on Discord and in `/account`, and can be managed there. The
  connection page shows how many active reminders each authorization created and
  offers to pause them together with the revocation. Deleting the account removes
  everything.

The user sees the client name, callback host and each requested permission before approving.
Google/Discord/Apple sign-in completes on the existing server callback, with a browser-bound
state. The temporary application token is immediately revoked and replaced with a
10-minute HttpOnly consent session. Application tokens are never sent to an AI client.
Consent POSTs require a CSRF token and same-origin Origin header.
Consent and authorization-management HTML uses `Referrer-Policy: strict-origin`
so native browser form POSTs keep their Origin while omitting paths/query parameters
from Referer. OAuth redirects retain `no-referrer`. Consent's `form-action` CSP
permits only this server and the registered callback origin for that transaction;
this lets browsers follow the POST redirect back to the AI client.

Authorization codes expire after two minutes and are consumed atomically. Access
tokens last at most one hour; refresh tokens have a 30-day inactivity limit and an
absolute 90-day authorization lifetime. Public clients receive rotating refresh
tokens with reuse detection; authenticated confidential clients receive stable
refresh tokens for Google's persistent account-linking flow. Credentials are stored hashed in SQLite, including
client secrets. Revoking any token invalidates the complete authorization, including
already-issued access tokens. Scopes cannot be expanded by refreshing.

Users can revoke individual authorizations at `/oauth/connections` (which lists
each authorization's permissions), linked from the web account page. Ordinary App device sessions and MCP authorizations are independent;
signing out of one does not implicitly revoke the other. Existing authorized clients
must be revoked here when no longer wanted.

## Connect clients

* **ChatGPT:** add a custom MCP server using the HTTPS `/mcp` URL; select OAuth and
  dynamic registration. The public URL can be connected without authentication.
  See [custom MCP servers](https://developers.openai.com/api/docs/guides/custom-mcp-server)
  and [authorization](https://developers.openai.com/plugins/build/auth).
* **Claude:** add a custom web connector with `/mcp`, select automatic registration,
  then connect with a YABus account. The server must be accessible from Anthropic's
  cloud, including when used from Claude Mobile. See [custom connectors](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp).
* **Gemini:** register the endpoint and OAuth discovery URL in Google Connected
  Console; test in Gemini Developer Mode, then complete Google's preview enrollment
  and publishing review. Do not claim public availability from a successful MCP test.
  See [Connected Apps](https://developers.google.com/connected-apps/mcp) and
  [OAuth](https://developers.google.com/connected-apps/mcp/oauth).

Suggested prompts: “找台北 307 的方向”, “查我的『上班』收藏到站時間”,
“列出我的收藏分類”. The assistant should ask for city/direction when ambiguous.
With account permissions: “把 307 往撫遠街、板橋前站上車到西門的行程傳到我的手機”,
“平日早上 7:30 到 8:30，307 到板橋前站前 5 分鐘用 App 和 Discord 提醒我”,
“暫停我的 307 提醒”, “把 307 往撫遠街的西門站傳到我的平板”. Each write shows a
summary and waits for the user's explicit “yes”.

## Verification

### Reviewer account without Google/Discord verification

For review, use the optional, isolated YABus demo-password login. No account or
login is enabled without operator provisioning or a private bootstrap file.

#### Pterodactyl / hosts without a terminal

Upload the supplied private `mcp-review-bootstrap.json` beside the server's
`app/` directory, then restart after deploying the updated server code. The file
contains a username, a salted password hash and `enabled: true`; it does not
contain the plaintext password. The server creates the isolated sample account
automatically. Store the separately supplied plaintext credentials in your
password manager and in the submission portal's secure reviewer fields. Never
upload those credentials as website content or include them in a public ZIP.

Repeated starts with the same bootstrap file preserve the account, sample
document, password and existing authorizations. A replacement file with a new
password hash rotates access and revokes the previous sessions/authorizations.
The file is excluded from Git. Removing it does not delete or disable an already
provisioned account; to deliberately disable the login without a terminal, set
its `enabled` value to `false` in the panel file manager and restart. Leave it
enabled for ongoing review. Malformed bootstrap configuration prevents startup
without logging its contents.

If using the supplied server-update ZIP, extract it at the server root (the
directory containing `app/`). This is a private deployment bundle, not the
plugin ZIP for OpenAI. It includes the bootstrap file; no terminal or database
editing is required. It does not include a plaintext password.

#### Interactive terminal setup

Alternatively, run this inside the server's Python environment, using its normal
runtime configuration:

```powershell
python -m app.mcp_review setup --username yabus-review
```

Enter a unique 20–256 character password twice at the hidden prompts. The command
creates a separate, ordinary-role account with no Google/Discord identities or
application device tokens. It seeds the `送審示範` group with the Taipei 307 莒光
boarding stops `臺北客運板橋前站(藝文)` and `新月橋`, and a separate `測試其他`
route group. The password is stored only as a salted PBKDF2-SHA256 hash; the
command never prints it or accepts it as a command argument. Run setup again to
rotate the password, reset the sample document and revoke previous demo sessions
and MCP authorizations. This command cannot bind credentials to an existing user.

In the submission portal's secure reviewer fields, choose username/password and
enter the dedicated demo credentials. The login URL is the server's public HTTPS
origin plus `/oauth/review-login`; tenant/workspace is `N/A — isolated YABus demo
account`. Reviewers can sign in there first, then connect YABus from the AI client.
Alternatively, during connection, choose `使用示範帳號登入` on the YABus consent
page. After sign-in they must still approve the requested permissions. The demo
account has no signed-in devices or Discord link, so trip requests and route
shares report `device_not_found` and reminders can use the app channel only
(with a `no_push_device` warning). Sample favorites
are ready to query; no registration, phone, email code or identity-provider login
is needed. Keep these credentials out of source control and plugin ZIPs.

This password grants only a ten-minute, HttpOnly consent session. It cannot be
used for application APIs, changing favorites or accessing another account. The
login form requires the normal same-origin CSRF check and limits attempts per
client and globally. Demo provisioning/login is refused if its account gains a
privileged role, a Google/Discord identity or an application device/session.

Keep the demo login working for ongoing review. Without a bootstrap file, the
terminal command below deliberately disables it and revokes all its sessions
and MCP authorizations. If a bootstrap file is present, set `enabled` to `false`
there as well so a later restart does not re-enable the account:

```powershell
python -m app.mcp_review disable
```

### Automated checks

`python -m pytest test_mcp.py test_mcp_account_tools.py -q` uses temporary
databases, fake transit data, a mock FCM sender and synthetic account identities.
It tests discovery, actual JSON-RPC requests, PKCE, redirect/resource/scope
rejection, CSRF, account isolation, token persistence, refresh, revocation and
public/private separation without contacting an identity provider.
`test_mcp_account_tools.py` covers per-tool scope enforcement and challenges,
consent narrowing, legacy grants and registrations (including the schema
migration), cross-account isolation, device capability and sign-in checks, trip
request confirmation/de-duplication/status/cancel/expiry, one-time and weekly
reminders on app and Discord, route shares, push-token rotation, revocation and
expiry races with queued pushes, rate limits, and replica-to-primary forwarding. Real provider login, platform directory submission and Android Gemini
preview access still require the deployed service and platform account.

Native Chromium form regressions additionally exercise approval, denial and
revocation without injecting an Origin header. They use isolated browser storage,
synthetic accounts and an in-process HTTP bridge; no identity provider is contacted.

```powershell
python -m pip install playwright
python -m playwright install chromium
$env:RUN_MCP_BROWSER_TESTS = "1"
python -m pytest test_mcp_browser.py -q
```

`MCP_TEST_BROWSER_EXECUTABLE` can optionally select an existing Chromium executable.
Without `RUN_MCP_BROWSER_TESTS=1`, these tests are skipped by the offline suite.

For the existing offline suite, exclude the two live TDX probe scripts:

```powershell
python -m pytest -q --ignore=test_tdx_metro.py --ignore=test_tdx_tra_station_of_line.py
```
