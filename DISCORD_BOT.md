# Discord Bot 整合（BusAPI 端）

YABus Discord Bot（獨立 repo：`YetAnotherBusDeveloper/yabus-discord-bot`）只透過本文件描述的 HTTP API 存取使用者資料；BusAPI 是唯一的權威來源，Bot 不直接讀寫資料庫，也不保存使用者的收藏、提醒或裝置資料。

這組 API 並非 Discord 專用：`/api/v1/account/**` 下的收藏、裝置、遠端行程與到站提醒同樣可由 App／Web 以裝置權杖呼叫，Discord 只是其中一個 client。AI 用戶端（MCP，見 [MCP.md](MCP.md)）也透過同一套 `app/integrations` service、資料表與推播管線操作，但不經過 Bot、不使用 Bot 服務權杖，也不呼叫這些 REST 端點。

## 設定

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `DISCORD_BOT_SERVICE_TOKEN_SHA256` | Bot 服務權杖的 SHA-256 hex（逗號分隔，可同時放新舊兩個以輪替）。未設定時所有服務端點回 401 | *(空)* |
| `INTEGRATION_LINK_TTL_SECONDS` | `/yabus link` 連結代碼有效秒數 | `600` |
| `TRIP_REQUEST_TTL_SECONDS` | 遠端行程要求預設有效秒數（單次要求可用 `ttl_seconds` 指定 60–1800） | `600` |
| `REMINDER_ENGINE_ENABLED` | 是否在 primary 上執行到站提醒／行程逾期背景工作 | `true` |
| `REMINDER_ENGINE_INTERVAL_SECONDS` | 背景工作間隔秒數 | `30` |

產生服務權杖與雜湊（伺服器只保存雜湊，明文只放在 Bot 的 `BUSAPI_SERVICE_TOKEN`）：

```bash
python -c "import secrets,hashlib; t=secrets.token_urlsafe(32); print('BUSAPI_SERVICE_TOKEN=' + t); print('DISCORD_BOT_SERVICE_TOKEN_SHA256=' + hashlib.sha256(t.encode()).hexdigest())"
```

App 推播（遠端行程、App 提醒）沿用 `FCM_SERVICE_ACCOUNT_JSON`／`FCM_SERVICE_ACCOUNT_JSON_PATH`。新安裝與舊權杖的差異、iOS 上線開關見 [PUSH.md](PUSH.md)。沒有有效憑證時仍可建立要求，派送結果為 `skipped:push_not_configured`。

## 安全模型

- **服務認證**：Bot 以 `X-YABus-Service-Token` 呼叫；BusAPI 以常數時間比對其 SHA-256。
- **代表哪個使用者**：Bot 以 `X-YABus-Discord-User: <Discord user id>` 指定使用者。這個標頭只有在服務權杖有效時才會被讀取，而且必須存在一個**由使用者在 YABus 網頁核准**、仍有效的連結，該 YABus 帳號也必須仍然擁有同一個 Discord OAuth 身分（取消 Discord 身分或帳號合併後，舊連結自動失效）。因此任何人都無法只靠一個 Discord ID 讀取別人的資料。
- **連結流程**：
  1. 使用者在 Discord 執行 `/yabus link`，Bot 呼叫 `POST /api/v1/integrations/discord/link-requests`，取得一次性代碼與網址 `{AUTH_PUBLIC_BASE_URL}/account#discord_link=CODE`（代碼只以雜湊保存，預設 10 分鐘，單次使用；同一 Discord 使用者再次要求時舊代碼失效）。代碼放在 URL fragment，不會出現在伺服器或 proxy 日誌。
  2. 使用者在帳戶頁登入（未登入時登入後會自動回到核准畫面），看到 Bot 要求的權限後按「允許連結」。
  3. 核准要求目前帳號**已連結同一個 Discord 身分**（否則 403 `discord_identity_mismatch`，頁面會引導先「連結 Discord」）。這可防止別人把自己的代碼轉傳給受害者、騙取受害者核准（consent phishing）。
- **權限範圍（scopes）**：`favorites:read`、`devices:read`、`trips:write`、`reminders:write`。Bot 無法登入、登出、管理裝置、修改收藏或讀取位置。新增的 `trips:read`、`reminders:read`、`notifications:write` 只用於 MCP 授權，不會加到新舊 Discord 連結；Bot 沿用的列表端點仍以 `trips:write`／`reminders:write` 授權，行為不變。
- **取消連結**：網頁帳戶頁「Discord Bot 連結」卡片、`DELETE /api/v1/account/integrations/links/{id}`，或 Bot 的 `/yabus unlink`（`POST /api/v1/integrations/discord/unlink`）。
- **自行刪除帳號**：一併刪除該帳號的連結、裝置推播綁定、提醒、行程要求、事件佇列，以及目前 Discord 身分的連結申請，不必等 Bot 再次輪詢。已送至 Discord 的訊息無法收回。
- **對外派送綁定連結**：提醒的 Discord 通道（`arrival_reminders.discord_link_id`）、遠端行程的狀態回報（`trip_requests.source_link_id`）與每個待送事件（`integration_events.link_id`）都綁定建立時的連結 ID。事件**入列時**與 **Bot 租用時**都會重新確認該連結仍有效：未撤銷、帳號仍存在且仍擁有同一個 Discord 身分、具備對應 scope（提醒 `reminders:write`、行程 `trips:write`）；不符者不入列，或在租用時標為失敗（`last_error=link_inactive`），不會交給 Bot。
- **撤銷時**（App 帳號頁、網頁、`/yabus unlink` 或核准取代舊連結）同一交易會取消未完成的乘車要求、停止該連結事件（含已租用但未 ack 的，`last_error=link_revoked`）、從提醒移除 Discord 通道。僅使用 Discord 的提醒停用並記錄 `discord: link_revoked`。已開始的本機行程和 App 提醒通道不受影響；已交給推播服務或 Discord 的訊息無法收回。合併或刪除帳號時舊連結不會轉移。
- **重新連結不會復活舊項目**：重新連結會產生新的連結 ID，舊事件與已移除的 Discord 通道不會自動恢復；要讓提醒重新送到 Discord，需重新開啟（只有 Discord 的提醒在沒有有效連結時重新開啟會回 422 `discord_not_linked`）或重新設定 `channels`。同一帳號在連結仍有效時再次核准則沿用原連結，不影響既有設定。
- **速率限制**：服務權杖驗證成功後，帳號操作依 `X-YABus-Discord-User` 分桶；連結與取消連結則依請求本文的 `discord_user_id` 計入同一人的額度（每 60 秒 60 次）。事件租用與 ACK 各有獨立的服務額度（各 60 次／60 秒），不依使用者標頭分桶，不與連結流量共用。無效服務權杖不享有這些額度。
- **隱私**：不上傳或保存任何位置資料。遠端行程只把路線／站點傳給使用者自己的手機；到站提醒只使用公開的即時到站資料。
- 所有錯誤回應為 `{"detail": "...", "code": "..."}`，並帶 `Cache-Control: no-store`。

## 多伺服器

所有端點都是 app data：`/api/v1/integrations/**` 與 `/api/v1/account/**` 在 `app/cluster/routing.py` 中為 `PRIMARY`，replica 會轉送給 primary。primary 無法連線時 replica 回 503 `primary_unavailable`（Bot 應顯示「帳號功能暫時無法使用」，公開查詢仍可用）。到站提醒與行程逾期背景工作只在 `is_app_data_authority`（primary）上執行。事件長輪詢最多等待 20 秒，低於 replica→primary 的 30 秒轉送逾時。

## 端點

### Bot 專用（需服務權杖）

| 方法與路徑 | 說明 |
| --- | --- |
| `POST /api/v1/integrations/discord/link-requests` | `{discord_user_id, discord_name?}` → `{code, url, expires_at, scopes}` |
| `POST /api/v1/integrations/discord/unlink` | `{discord_user_id}` → `{ok, revoked}` |
| `GET /api/v1/integrations/discord/events?wait=0..20&limit=1..100` | 租用待送事件（lease 60 秒）→ `{events:[{id, kind, discord_user_id, payload, created_at, expires_at, attempt}], lease_seconds}` |
| `POST /api/v1/integrations/discord/events/ack` | `{delivered:[id], failed:[{id, attempt, error, permanent}]}`；非永久失敗以 15 秒 × 次數退避重試，最多租用 5 次 |

失敗 ACK 應逐筆帶回租用時收到的 `attempt`（從 1 起）。已逾時、已處理或不屬於目前租次的失敗 ACK 會被忽略，不會縮短下一次租期或取消新的派送。為相容舊 Bot，省略 `attempt` 視為第 1 次；重試若仍未帶回租次，必須等租期結束才會再派送。第 5 次租期結束仍未確認時，下次輪詢會標記 `ack_timeout`。成功 ACK 維持只傳事件 ID，已撤銷或失敗的事件不會改寫成成功。

事件種類：

- `trip_request_status`：遠端行程狀態變化（payload 同行程要求物件，`status` 為新狀態）。
- `arrival_reminder`：提醒觸發（提醒物件 + `eta_seconds`、`occurrence`、`fired_at`）。
- `arrival_reminder_expired`：單次提醒到期仍未觸發。

`arrival_reminder` 的永久失敗（例如 Discord 50007 不接受私訊、50278 沒有共同伺服器）會寫入提醒的 `last_delivery_error`，使用者在 `/remind list` 或 App 可看到原因。

### 帳號 API（裝置權杖，或 Bot 代表已連結使用者）

| 方法與路徑 | 權限 | 說明 |
| --- | --- | --- |
| `GET /api/v1/account/integrations/status` | 任一 | 是否已連結、顯示名稱、scopes |
| `GET /api/v1/account/favorites` | `favorites:read` | 雲端收藏（唯讀）：`{has_data, groups, group_kinds, updated_at, revision}` |
| `GET /api/v1/account/devices/targets` | `devices:read` | 可接收遠端行程／提醒的裝置：`can_start_trip`、`can_receive_reminders`、`trip_tracking` |
| `POST /api/v1/account/trip-requests` | `trips:write` | `{device_id, routeid, pathid, board_stopid, dest_stopid, ttl_seconds?}`；201 新建、200 `duplicate:true` |
| `GET /api/v1/account/trip-requests[/{id}]` | `trips:write` | 最近的要求／單一要求 |
| `POST /api/v1/account/trip-requests/{id}/cancel` | `trips:write` | 取消尚未開始的要求 |
| `GET/POST /api/v1/account/reminders`、`PATCH/DELETE .../{id}` | `reminders:write` | 到站提醒 |
| `POST /api/v1/account/route-shares`、`GET .../{id}` | `notifications:write` | 把路線（可選方向、站牌）推送到帳號的裝置，`{device_id, routeid, pathid?, stopid?}`。Discord 連結沒有此 scope（403），目前供裝置權杖與 MCP 使用 |

### 裝置專用（只接受裝置權杖）

| 方法與路徑 | 說明 |
| --- | --- |
| `PUT /api/v1/account/devices/current/push` | `{fid, installation_key, platform: android｜ios｜web, capabilities:{trip_tracking: none｜confirm, notifications, language: zh｜en, app_version?}}`；舊客戶端可用 `token` 取代 `fid`。只能綁定目前的有效登入。 |
| `DELETE /api/v1/account/devices/current/push` | 解除綁定（登出前呼叫） |
| `PUT /api/v1/account/devices/current/foreground-trip` | `{platform: ios｜android, enabled: true｜false}`，目前登入的手機可明確宣告或撤回「到前景時詢問」能力。不得傳入裝置 ID、推播 token 或位置。 |
| `GET /api/v1/account/trip-requests/pending` | 這台裝置尚未處理的要求（無推播時於 App 回到前景時拉取） |
| `POST /api/v1/account/trip-requests/{id}/status` | `{status: delivered｜opened｜started｜declined｜failed, reason?}` |
| `POST /api/v1/account/route-shares/{id}/opened` | 目標裝置（同一登入）回報使用者點開了路線推送 |
| `GET/DELETE /api/v1/account/integrations/links[/{id}]`、`POST /api/v1/account/integrations/link-requests/preview｜approve` | 帳戶頁管理與核准連結 |

## 遠端開始乘車追蹤

1. `/track` 透過 `devices/targets` 列出 `can_start_trip` 的裝置，使用者選擇裝置、路線、上車與下車站。伺服器重新檢查帳號、能力及有效登入；關閉背景乘車提醒的新版裝置不宣告 `confirm`。Web 只能接收到站提醒。
2. BusAPI 驗證站序（上車站必須在下車站之前，否則 422 `invalid_trip`）。同方向重複的 `stopid` 與 Bot 選單一樣取第一站次。同參數且仍有效的未完成要求視為重複（不重複推播）；同一裝置較舊的未完成要求會被 `superseded`，已逾期的則維持 `expired`，即使背景工作還沒掃描。
3. 有推播時，先回 `push_status=queued` 再於背景送高優先可見通知（`type=trip_request`、`request_id`、`link`、`expires_at`；同裝置可折疊）。查詢單一要求可看 `sending`、`sent`、`failed` 或 `skipped:…`。以上都不是裝置執行結果。無推播但已開啟前景詢問時是 `skipped:no_push_device`；拉取只標記 `delivered`。
4. 點擊會以裝置登入回報 `opened`，用伺服器傳回的路線與站點。iOS 的通知本體或「檢視乘車要求」會開啟前景確認，不會直接定位；可選開始或拒絕。Android 沿用點擊後開始。取代既有行程需另行同意。App 在真正啟動前重驗，過期、登出、連結撤銷、取消、已取代或無法驗證都不開始。原生追蹤確認成功才回報 `started`，否則回報 `failed`（`permission_required`、`monitor_disabled`、`route_unavailable`、`unsupported`、`other`）或 `declined`（`user_declined`、`active_trip`）。
5. 狀態以 `trip_request_status` 事件回傳給 Bot；逾時未處理變為 `expired`。

前景能力只綁定目前有效的登入工作階段。使用者在手機「設定 → 使用與更新」開啟「背景乘車提醒」及「開啟 App 時詢問遠端乘車要求」後，App 在前景更新聲明；關閉時傳 `enabled: false`。後者預設關閉，是該帳號的本機選項，不能由雲端同步啟用。未註冊推播時，最近一次聲明和最近使用時間都須在 7 天內，才列為 `can_start_trip=true`、`trip_tracking=confirm`；`push_platform` 仍為空，`can_receive_reminders=false`。裝置名稱、登入與拉取行為本身不代表同意。舊的推播與拉取 API 使用方式不變。

**不支援 `auto`**：收到 FCM 不代表 App 已執行。iOS 不依賴 silent push 喚醒，Android 不從背景擅自建立定位服務。離線、專注模式與系統限制下可能沒有通知；啟用前景詢問才會在回來時檢查未過期要求。網路恢復時會在同一登入工作階段內重試狀態；程序被終止、逾時或撤銷後可能無法回報。

## 到站提醒

- 排程：每週時段（`{weekdays:[1..7], start:"HH:MM", end:"HH:MM"}`，Asia/Taipei，`start < end`，最長 6 小時）、單次（`{once_minutes: 5..180}`，從現在開始），或指定日期的單次時段（`{date:"YYYY-MM-DD", start, end}`，最多 7 天後、最長 6 小時，回應的 `schedule` 為 `{type:"once", from, until}`；舊格式 `from` 為 `null`）。
- `threshold_minutes` 1–30；`channels` 為 `discord`、`app` 或兩者；每個帳號最多 20 個。
- 背景工作（primary，預設每 30 秒）將當輪需要的路線合併查詢，沿用即時服務的城市批次與快取。若整條路線只是因部分站牌過舊而標記 `stale`（`stale_reason=stop_age`），仍逐站判斷；更新失敗、快取逾期或原因不明的 `stale` 資料不觸發。本站必須有觀測時間，觀測與倒數基準都不得超過 90 秒。以 `eta_reference_at` 為倒數基準，取最早到站的車輛。
- 每個時段（每天）最多觸發一次；單次提醒觸發後自動停用，時段結束仍未觸發則送出 `arrival_reminder_expired`。
- `last_status`：`waiting`、`no_realtime`（無即時資料）、`not_operating`（未發車／末班已過等訊息）、`fired`、`expired`。
- App 推播類型 `arrival_reminder`，點擊開啟該站的路線頁。單一裝置或帳號傳送失敗不影響其他收件人；整個帳號都未送達時，`last_delivery_error` 會記錄 `app: failed` 或略過原因。FCM 回報失效時只清除當次傳送使用的綁定，不會刪除裝置剛更新的 token。
- 提醒物件另有附加欄位（舊 client 可忽略）：`state`（`active`、`paused`、`completed`＝單次已觸發、`expired`＝單次時段結束未觸發、`disabled`＝唯一通道 Discord 已取消連結）、`source_name`（AI 用戶端名稱，僅供標示），以及各通道最近一次交付 `delivery.app`（`sent`＝FCM 已接受，不代表裝置收到）與 `delivery.discord`（`queued`、`delivered`＝Discord 已接受私訊、`failed`、`skipped:link_inactive`）。`enabled`、`last_status`、`last_delivery_error` 的意義不變，暫停仍是 `enabled:false`。

## AI 用戶端（MCP）

- MCP 工具直接呼叫同一套 service：提醒、行程要求與路線推送寫入相同資料表，由相同背景工作與推播管線派送。Bot 不代轉 MCP 要求，MCP 也無法取得 Bot 服務權杖或冒用已連結的 Discord 使用者。
- AI 建立的提醒與行程要求 `source` 為 `mcp`，`source_name` 為用戶端註冊的名稱。它們屬於使用者帳號：`/remind list`、App 與網頁都會列出並可管理；撤銷 AI 授權後提醒仍照常運作（使用者可在 `/oauth/connections` 選擇一併暫停）。
- AI 建立含 `discord` 通道的提醒時，與 App 建立時相同，綁定帳號目前有效、具 `reminders:write` 的 Discord 連結；沒有則 422 `discord_not_linked`。觸發時一樣以 `arrival_reminder` 事件交給 Bot，沒有新增事件種類，既有 Bot 不需更新也能送達。
- AI 建立的乘車要求不會以 `trip_request_status` 回報到 Discord（它不是從 Discord 連結建立的）；AI 以 `get_trip_status` 查詢。AI 授權撤銷或過期時，其尚未完成的要求會取消，手機端拉取與推播前也會重新檢查。
- 撤銷 Discord 連結不影響 MCP 授權，撤銷 MCP 授權也不影響 Discord 連結。兩者共用每個帳號 20 個提醒的上限。

## 測試

```bash
python -m pytest test_integrations_api.py test_mcp_account_tools.py test_cluster_config.py -q -p no:cacheprovider
```

`test_integrations_api.py` 以假 FCM sender 驗證連結／身分不符、scope、重複與取代的行程要求、狀態轉換、提醒排程與觸發去重、事件 lease／ack／重試、取消連結後的派送停止（觸發前／觸發後租用前／評估途中／已租用、重新連結、帳號合併、App 通道持續）與舊資料表的欄位遷移，以及與 App 相同的 routeKey／stopId 演算法。
