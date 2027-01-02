
<img src="app/web/static/icon.png" width="90" height="90">
<h1>Bus API Server</h1>

YetAnotherBusApp（YABus）的後端 API 伺服器

<p align="left">
  <img src="https://img.shields.io/badge/Python-3.13-blue">
  <img src="https://img.shields.io/badge/FastAPI-0.115%2B-teal">
  <img src="https://img.shields.io/badge/DB-SQLite-lightgrey">
</p>

## 關於專案

Bus API Server 是一個以 FastAPI 打造的交通資訊後端，整合 [TDX 運輸資料流通服務](https://tdx.transportdata.tw/) 作為主要資料來源，並以 SQLite 儲存靜態路線資料與應用程式資料。它是 [YetAnotherBusApp（YABus）](https://github.com/AvianJay/yetanotherbusapp) App 的官方後端，同時也可獨立部署作為公開的交通資訊 API。

除了公車動態，伺服器也整合了捷運、台鐵／高鐵、YouBike 等資料，並提供帳號系統（Discord / Google / Apple）、雲端收藏同步、推播通知、公告與意見回饋管理等完整功能。

## 功能特色

### AI 助理與 MCP

- `/mcp/public` 提供免登入的路線、站點、到站、班表與警示查詢。
- `/mcp` 支援 OAuth 2.1／PKCE，讓 ChatGPT、Claude 與 Gemini Connected Apps 在使用者逐項勾選的權限內讀取收藏與裝置，並在使用者確認後建立到站提醒、傳送乘車要求或路線到手機。
- 網頁帳號頁可管理與撤銷 AI 授權。部署、平台接入與測試見 [MCP.md](MCP.md)。

### Discord Bot 整合

- 讓 [YABus Discord Bot](https://github.com/YetAnotherBusDeveloper/yabus-discord-bot) 以服務權杖＋使用者在網頁核准的連結，代表 Discord 使用者讀取雲端收藏、建立到站提醒，以及請使用者自己的手機開始乘車追蹤（手機上點通知確認）。
- 到站提醒由 primary 的背景工作判斷，可送到 Discord、App 或兩者；帳戶頁可核准與取消 Bot 連結。設定、安全模型與 API 見 [DISCORD_BOT.md](DISCORD_BOT.md)。

### 多模式交通資料

- 公車即時到站、車輛位置、路線站序、路線線型、班表與假日資訊
- 台中即時到站備援：當 TDX 對台中整個縣市回空時，改由台中市 eBus GraphQL 端點補上到站資料（見[台中即時到站備援](#台中即時到站備援)）
- 捷運（含台北、高雄、桃園等系統）路線、車站、到站看板、班距查詢
- 台鐵（TRA）與高鐵（THSR）車站、時刻表、即時到站看板、列車位置、行車警示
- YouBike 等公共自行車站點與鄰近站點查詢

### 固定日期轉乘規劃

- `POST /api/v1/journeys`：以明確班表與步行連結，回傳最快抵達／較少轉乘的非劣路徑。
- 支援轉乘緩衝、上下車限制、跨午夜班次及連續步行；提供無須憑證的獨立展示程式。
- 正式 API 需設定 `JOURNEY_TIMETABLE_PATH`；內附資料是虛構展示班表。啟動、資料格式及演算法驗證見 [JOURNEYS.md](JOURNEYS.md)。
- GTFS 匯入工具可將自備目錄或 ZIP 轉成指定日期班表與來源／排除報告；以 `uv run --isolated --python 3.13 --with-requirements requirements.txt --with "fastapi==0.115.14" python -m app.journey_gtfs --help` 查看參數。步行連結需明確設定，支援範圍與虛構範例見 [GTFS 匯入說明](JOURNEYS.md#offline-gtfs-import)。

### 帳號系統

- 支援 Discord、Google 與 Apple，無帳號密碼登入
- 以裝置為單位核發登入權杖，可管理已登入裝置並個別登出
- 支援將 Discord 與 Google 連結到同一個帳號

### 雲端收藏同步

- 以命名空間（namespace）儲存使用者資料（例如收藏路線），支援樂觀鎖與衝突策略
- 可跨裝置同步收藏內容

### 推播與公告

- 透過 Firebase Cloud Messaging（Android／iOS／Web）推播公告與帳號通知；舊 TestFlight 只保留 APNs 公告相容層
- 公告可依平台與版本鎖定目標受眾
- 使用者意見回饋收集，並可選擇性轉發至 Discord Webhook

### 管理後台

- 使用者管理（角色調整、強制登出）
- 請求分析儀表板（依端點、平台、版本統計）
- 公告與意見回饋管理頁面

### 下載式資料庫

- 提供精簡過的 SQLite 資料庫下載，方便 App 端離線查詢路線目錄與站牌資料

## 技術棧

- **框架**：FastAPI、Uvicorn
- **資料庫**：SQLite（靜態路線資料庫、應用程式資料庫各自獨立）
- **主要資料來源**：[TDX 運輸資料流通服務](https://tdx.transportdata.tw/)、新北市政府開放資料（公車即時到站的輔助資料來源）、台中市 eBus GraphQL（台中即時到站備援）
- **身份驗證**：Discord OAuth2、Google OAuth2 / Google Sign-In（含原生 Android／iOS）、Sign in with Apple（網頁／原生 iOS）
- **推播**：Apple Push Notification service（APNs）、Firebase Cloud Messaging（FCM）
- **其他**：Cloudflare Tunnel（選用，供無公開 IP 的部署環境使用）

## 快速開始

### 需求

- Python 3.13+（建議與部署環境版本一致）

### Clone

```bash
git clone https://github.com/AvianJay/busapiserver.git
cd busapiserver
```

### 安裝依賴

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

既有環境也必須在啟動前更新依賴；只更新程式碼不會替換已安裝的原生解碼器。
本專案要求 `Brotli >= 1.2.1`（CPython）或 `brotlicffi >= 1.2.1.0`（其他 Python
實作），修補 [CVE-2026-111497 / HTTP2Shell](https://github.com/google/brotli/releases/tag/v1.2.1)。
即使只用 Brotli 壓縮回應，`requests`／`urllib3` 仍可能自動解壓上游的 Brotli 回應。
啟動時會檢查兩種已安裝的解碼器並拒絕舊版，包含 CPython 環境中額外安裝的
`brotlicffi`；若出現版本錯誤，依錯誤訊息升級該套件後，重新啟動所有 API／背景程序。

### 設定環境變數

至少需要 TDX 的 API 憑證。可寫入 shell 環境變數，或在專案根目錄建立 `.env`：

```env
TDX_CLIENT_ID=your_client_id
TDX_CLIENT_SECRET=your_client_secret
CORS_ORIGINS=https://busapp.avianjay.sbs,http://localhost:8080,http://127.0.0.1:8080
```

若需要啟用 OAuth 登入、推播等完整功能，請見下方[環境變數](#環境變數)與[身份驗證與-oauth-設定](#身份驗證與-oauth-設定)。

### Flutter Web 本機開發

Flutter Web 會以瀏覽器的來源呼叫 API。將下列來源保留在 API 部署環境的
`CORS_ORIGINS`，再以固定埠啟動前端，瀏覽器才能通過 CORS 預檢：

```env
CORS_ORIGINS=https://busapp.avianjay.sbs,http://localhost:8080,http://127.0.0.1:8080
```

修改部署環境變數後必須重啟 API 服務。前端以固定埠執行：

```powershell
flutter run -d chrome --web-port 8080
```

不要以 `*` 放寬 CORS，也不要加入隨機的 Flutter 開發埠。

### 初始化並同步資料

初始化資料庫，並從 TDX 同步路線／站牌／線型等靜態資料：

```bash
python -m app.sync_static
```

預設會同步 `TDX_CITIES` 設定中的所有城市（未設定時為全台縣市）。同步完成後：

- 主資料庫 `./bus.db` 保留完整資料（`routes`、`paths`、`stops`、`path_points`）
- `./downloads/bus.db` 為精簡後的路線目錄下載檔（`routes` 含彙總 `path_name`，`paths` 含各方向metadata）
- `./downloads/{City}.db` 只含該城市的 `stops`（不含 `routes`／`paths`／`path_points`）

只同步特定城市：

```bash
python -m app.sync_static --cities Taipei,NewTaipei
```

強制完整刷新並強制版本號遞增：

```bash
python -m app.sync_static --cities Taichung --force
```

抓取單一路線的即時資料並印出 JSON（用於除錯）：

```bash
python -m app.sync_realtime --routeid TPE307
```

`routeid` 為 TDX 的 `SubRouteUID`（例如 `TPE307`）。

#### 用 admin API 手動觸發同步

排程固定在每週一 04:00。若部署環境沒有 shell（只能啟動／關閉服務），可以用 admin
端點觸發 —— **重新啟動伺服器本身不會觸發同步**，開機只會重建 download db 與版本號。

```bash
# 全量同步
curl -X POST https://bus.avianjay.sbs/api/v1/admin/static-sync \
  -H "Authorization: Bearer <admin token>"

# 只同步特定縣市（公路客運一律會跟著跑）
curl -X POST https://bus.avianjay.sbs/api/v1/admin/static-sync \
  -H "Authorization: Bearer <admin token>" \
  -H "Content-Type: application/json" \
  -d '{"cities": ["Hsinchu"]}'

# 查詢進度
curl https://bus.avianjay.sbs/api/v1/admin/static-sync \
  -H "Authorization: Bearer <admin token>"
```

也接受登入用的 `yabus_auth_token` cookie，所以用 admin 帳號登入網站後，直接在瀏覽器
主控台執行即可：

```js
await (await fetch('/api/v1/admin/static-sync', {method: 'POST'})).json()
await (await fetch('/api/v1/admin/static-sync')).json()   // 查進度
```

行為說明：

- 立刻回傳 `202`，實際工作交給既有的排程執行緒 —— 手動同步與週一 04:00 的排程**不可能
  同時跑**（`sync_static` 會換掉 `bus.db.tmp`，並行會互相破壞）。
- 已經在排隊或執行中時再次觸發會得到 `409`。
- 狀態端點回傳 `state`（`idle` / `queued` / `running`）、`started_at`、`finished_at`、
  `duration_seconds`、`last_error`。
- `cities` 只接受 TDX 正式縣市名稱，打錯會回 `422` 而不是安靜地變成 no-op。
- `force` 會強制所有資料庫跳版本（含沒變動的），一般不要用。

#### 去返程合併

部分業者（公路客運／THB 與多數縣市）會把同一條路線的每個方向各給一個
`SubRouteUID`，例如 `THB181501`（去程）與 `THB181502`（返程），同屬
`RouteUID` = `THB1815`。這會讓同一條路線在搜尋結果出現兩筆。

`sync_static` 會依 `(RouteUID, SubRouteName)` 把方向兄弟合併成一條路線、兩個
`pathid`，與六都本來的資料形狀一致。`pathid` 維持等於 TDX 的 `Direction`。

- 存活下來的 `routeid` 是方向最小的成員（通常就是去程），另一個成為別名。
- 別名記錄在 `route_subroutes` 表（`subroute_uid` → `routeid`），單獨成組的路線
  也會有一筆 identity 列。
- 路線詳情類 API 收到別名 `routeid` 時會自動導向存活的路線，並在回應中回傳
  正規 `routeid`，同時附上 `X-Route-Alias-Resolved` 標頭。
- 即時到站會用 `route_subroutes` 展開查詢，確保兩個方向都拿得到資料。
- 字母變體（`1815A`~`1815G`）與環狀線不會被合併；台南把方向寫進 `SubRouteName`，
  因此依資料自然不會被合併。
- 可用 `STATIC_MERGE_DIRECTIONS=false` 關閉合併（產出與合併前位元相同的列）。

合併後若要修正既有雲端收藏中已被吸收的 `routeid`：

```bash
python -m app.migrate_favorite_routeids --dry-run
python -m app.migrate_favorite_routeids
```

### 啟動伺服器

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

啟動後可於 `/info/docs`（Swagger UI）或 `/info/redoc`（ReDoc）瀏覽完整、即時的 API 規格。

## YABus Control Plane

獨立部署後台、Access、D1 佇列、GitHub Actions、CX／NH 移轉、驗證與災難處理請見 [操作手冊](control-plane/README.md)。既有 `/admin/deployments` 只提供狀態檢視。未設定時不影響應用服務。

## 多伺服器部署（Primary／Replica）

未設定任何叢集變數時，伺服器就是單一 primary，行為與過去完全相同。需要多台機器分擔公開流量時，可以把節點分成兩種角色：

| 角色 | 職責 |
| --- | --- |
| `primary`（預設） | `app.db` 的唯一寫入者（帳號、OAuth、裝置權杖、雲端同步、公告／反應、回饋、推播訂閱、管理後台、個人 MCP）；唯一執行 TDX 靜態同步、產生版本號、發佈靜態資料快照 |
| `replica` | 自行提供路線／站牌、即時到站、車輛、時刻表、搜尋、資料庫下載等公開功能；即時資料**直接向 TDX 取得**；帳號相關請求轉送給 primary；定期從 primary 同步靜態資料庫；不保留任何可寫的使用者資料副本 |

### 設定

```env
# primary
SERVER_ROLE=primary
SERVER_NODE_ID=1
PRIMARY_INTERNAL_TOKEN=<至少 32 字元的隨機字串，所有節點相同>

# replica
SERVER_ROLE=replica
SERVER_NODE_ID=2
PRIMARY_SERVER_URL=https://primary.internal.example   # primary 專用端點
PRIMARY_INTERNAL_TOKEN=<與 primary 相同>
REPLICA_SYNC_INTERVAL=300
```

- `PRIMARY_INTERNAL_TOKEN` 可用 `python -c "import secrets; print(secrets.token_urlsafe(48))"` 產生，請當成密碼保管、不要提交到版本控制。primary 只有在設定此值後才會開放內部 API 與發佈快照。
- `PRIMARY_SERVER_URL` **必須是 primary 專用的端點**（內網位址、VPN、或只指向 primary 的獨立 hostname），**不可**使用共用的公開 Cloudflare Tunnel hostname：透過共用 hostname 轉送的請求可能又被分配到 replica 自己（迴圈），內部權杖也會經過公開邊緣。啟動時若它的主機名與 `AUTH_PUBLIC_BASE_URL`、`APP_PUBLIC_BASE_URL` 或 `CLUSTER_PUBLIC_HOSTNAMES` 相同會直接拒絕啟動；URL 不可含帳密、路徑、query；非私有位址必須使用 https（可用 `PRIMARY_ALLOW_INSECURE_HTTP=1` 明確放寬）。
- 所有節點使用同一組 TDX、OAuth、FCM 設定（OAuth callback 仍以 `AUTH_PUBLIC_BASE_URL` 為準，流程可以在不同節點開始與結束，因為 state 都存在 primary）。

### 內部通訊與安全模型

- replica 轉送請求時保留 method、路徑、query、body、`Authorization`、Cookie 與其他標頭，並加上 `x-yabus-internal-token`、`x-yabus-forwarded-by`、`X-Forwarded-Host/Proto`（以及原本沒有時的 `CF-Connecting-IP`）。primary 用常數時間比對權杖，通過後還原原始 Host／scheme，並在回應加上 `x-yabus-served-by`。回應的狀態碼、`Set-Cookie`、`Location`（不跟隨 redirect）與其他標頭原樣傳回。
- 轉送用的 HTTP client 不保存 cookie、不讀取系統 proxy 設定、不跟隨 redirect；body 上限 `PRIMARY_FORWARD_MAX_BODY_BYTES`。
- 任何節點都會移除外部請求帶的 `x-yabus-*` 標頭，僅保留 Bot API 的 `X-YABus-Service-Token` 和 `X-YABus-Discord-User`。這兩個標頭由整合 API 驗證，不能用來存取內部 API。replica 收到帶 `x-yabus-forwarded-by` 的請求一律回 `508 forwarding_loop_detected`。
- replica 在分類前拒絕 `.`、`..` 路徑段與不明確的編碼，轉送時只使用已驗證的路徑。`/internal/v1/*` 只接受帶正確內部權杖、且**不帶** `x-yabus-forwarded-by` 的節點請求。轉送的使用者請求即使被中間的 proxy 改寫，也沒有內部 API 權限。
- MCP 限流依連線來源 IP 計算。replica 將 ASGI 的來源位址放在 `x-yabus-client-ip`，primary 只接受已驗證的 replica 所轉送的位址，不以使用者傳入的 IP 標頭分桶。若前方另有反向代理，請只信任實際的代理位址。

### 哪些請求會轉送給 primary

分類集中在 `app/cluster/routing.py` 的 `ROUTE_RULES`（第一條符合的規則生效）：

- `PRIMARY`：`/api/v1/auth/**`、`/api/v1/account/**`、`/api/v1/admin/**`、`/api/v1/announcements[/**]`、`/api/v1/feedback`、`/api/v1/push/fcm-token`、`/api/v1/analytics`、`/account`、`/admin/**`、個人 MCP 與 OAuth（`/mcp`、`/authorize`、`/token`、`/register`、`/revoke`、`/oauth/**`、`/.well-known/oauth-*`）。
- `PUBLIC`：公開交通資料、下載、靜態頁面、`/mcp/public`、`/api/v1/push/public-config`。
- `NODE`／`NODE_ADMIN`：健康檢查、服務狀態、內部 API；`/api/v1/admin/eta-observations`（各節點自己的 ETA 收集器狀態，管理員身分必須即時向 primary 驗證）。

**新增會讀寫 `app.db` 的端點時**（例如 Discord bot 的帳號連結、雲端收藏、到站提醒訂閱、裝置管理、遠端行程追蹤、通知派送）：放在既有的 `/api/v1/account/**`、`/api/v1/auth/**` 或 `/api/v1/admin/**` 之下即可自動轉送；否則在 `ROUTE_RULES` 中、任何較寬的 `PUBLIC` 規則之前加一條 `Policy.PRIMARY` 規則。會寫入 app data 的背景工作（提醒派送、通知 fan-out）只能在 `ClusterRuntime.is_app_data_authority` 為真（primary）時執行。`test_cluster_config.py` 會檢查每個已註冊的路由都有明確規則，漏掉時測試會失敗。

### Guest mode（primary 無法連線時）

- replica 以背景探測（`/internal/v1/status`，並確認對方角色真的是 primary）加上轉送結果判斷 primary 狀態，具遲滯（`PRIMARY_FAILURE_THRESHOLD`／`PRIMARY_RECOVERY_THRESHOLD`）；primary 恢復後自動回到正常模式。
- 帳號相關請求回 `503`，body 為 `{"detail": "...", "code": "primary_unavailable"}` 並附 `Retry-After`；**不會**因為 primary 無法連線而回 401，也不會撤銷或作廢任何權杖。判定不可用後直接回 503，不再等待逾時。
- 公開端點照常服務。帶權杖的請求在 replica 上只用來選擇速率限制的桶：權杖透過 primary 驗證並短暫快取（`AUTH_INTROSPECTION_CACHE_TTL`），快取未命中時先以匿名身分處理、背景補驗證，所以 primary 停機不會讓公開請求變慢；無法驗證的權杖一律視為匿名，絕不給予任何權限。
- 需要管理員的節點端點必須即時驗證，無法驗證時回 503。
- `GET /api/v1/service-status` 回報角色、節點 ID、`mode`（`normal`／`guest`）、各功能是否可用、primary 狀態、靜態資料 generation／版本／最後同步時間／錯誤代碼、tunnel supervisor 狀態；不含任何網址、權杖或檔案路徑。

### 靜態資料同步

- 發佈前必須具備主資料庫、下載資料庫及 `TDX_CITIES` 中每個縣市的檔案與版本；缺少時保留上一版快照。`BUS_DOWNLOAD_DB_PATH` 可自訂檔名，快照內一律使用 `downloads/bus.db`。
- `route_uids` 和 `route_subroutes` 是伺服器端的別名對照表。只變更別名也會發佈新 generation、刷新 replica 的別名快取，不會因此遞增用戶端的資料庫版本。
- 啟用時，replica 把差量基準和本機資料一起寫入新 generation 的主資料庫。若在 `REPLICA_ACTIVATION_GRACE` 期間重啟，會在載入時離線補算；合併與清除基準是同一筆交易，避免漏算或重複計入。舊格式或缺少格式的快照不會當成資料來源。
- primary 照舊執行每週 TDX 同步與版本計算。設定 `PRIMARY_INTERNAL_TOKEN` 後，排程執行緒會在啟動對帳後、每次同步後、以及每分鐘檢查一次，以 **SQLite 線上備份 API**（包含尚未 checkpoint 的 WAL 內容；不會直接複製正在使用的資料庫檔）建立快照：主資料庫、下載資料庫、各縣市資料庫為同一個 generation。備份出來的檔案只當暫存：會先刪除該檔案靜態 schema 沒定義的所有資料表／view／trigger（例如舊版部署留在 `bus.db` 的帳號資料表），再以 `VACUUM INTO` 重建成新檔，讓已刪除的資料（包括啟動遷移時 `DROP` 掉的舊帳號資料殘留在釋放頁中的內容）不會跟著分發到 replica。複本的 `database_versions` 與每個檔案的內容雜湊都會再驗證一次，附上 SHA-256 與大小寫入 manifest，原子地發佈（保留目前與前一個 generation）。快照與同步跑在同一條執行緒上，不會交錯。
- replica 每 `REPLICA_SYNC_INTERVAL` 秒（±10% 抖動）以 ETag 檢查 manifest；有新 generation 時先檢查磁碟空間，串流下載到暫存目錄並驗證大小、SHA-256、`PRAGMA integrity_check`（`REPLICA_SYNC_INTEGRITY_CHECK=quick` 可改 quick_check）、版本與 manifest 一致，接著把節點本地執行狀態併入，最後**切換新連線使用的路徑**完成啟用：每個 generation 放在獨立目錄，不會把檔案改名蓋過仍有連線或 `-wal`／`-shm` 的資料庫，正在進行的請求在舊 generation 上完成。`active.json` 記錄目前與前一個（last-known-good）generation，重啟後不需 primary 即可繼續服務。
- 失敗時保留目前的 generation，以指數退避加 full jitter（`REPLICA_SYNC_RETRY_BASE`～`REPLICA_SYNC_RETRY_MAX`）重試；同一節點的同步不會重疊。replica 從不自行計算或遞增版本；若 primary 發佈較低的版本（例如從備份還原）會記錄警告並跟隨 primary。
- **節點本地執行狀態**：`stop_travel_times` 中 `source='eta'` 的列是各節點從即時 ETA 學到的旅行時間，`tdx_fetch_state` 中非 `static:*` 的列是各節點的即時抓取紀錄，兩者都不從 primary 複製。啟用新 generation 時，本機的列會帶入新 generation（本機優先；primary 的列只補本機沒有的區段；路線已不存在的列會隨外鍵刪除）；複製之後、切換之前寫入舊 generation 的資料，會在 `REPLICA_ACTIVATION_GRACE` 秒後以樣本數加權的精確差量補進新 generation。從單機轉成 replica 時，第一次啟用會帶入原本 `bus.db` 學到的旅行時間。
- 每個 generation 約佔一份完整資料庫的空間；primary 另外保留兩份快照，replica 保留兩個 generation。建立快照時暫時需要多一份資料庫大小的磁碟空間（暫存備份加上 `VACUUM INTO` 的輸出）。舊格式（未經上述清理）的 generation 不會被載入、重用、保留為前一版或提供下載，primary 下次發佈時會刪除。資料放在 `CLUSTER_DATA_DIR`（預設 `bus.db` 同目錄下的 `cluster/`）。

### 其他背景工作

- 只在 primary：TDX 靜態同步、版本產生、管理員觸發的同步、`app.db` 初始化與一次性遷移、MCP OAuth 初始化與審查帳號建立。
- replica：靜態資料同步、primary 監測、即時資料（各自向 TDX 取得，快取、批次、部分 ETA、過期備援、預算、重試節流、車輛備援、旅行時間學習都照舊）。
- `ETA_OBSERVATIONS_ENABLED` 依節點各自設定。
- 請求分析：replica 先寫入本機 spool（`REPLICA_ANALYTICS_SPOOL_MAX_ROWS` 上限，超過時丟棄最舊的並計數），背景每 `REPLICA_ANALYTICS_SHIP_INTERVAL` 秒依序送給 primary；primary 以（節點、spool epoch、最後 id）水位確保同一批不會重複計入。送出失敗不影響請求。

### 健康檢查與 Cloudflare Tunnel watchdog

- API 曾就緒後，若連線持續被拒或逾時達 `SUPERVISOR_HANG_TIMEOUT`，即使程序仍存活也會重啟；仍能回應 HTTP 503 時只撤下 connector。connector 執行檔無法啟動時會退避重試，不會連帶關閉健康的 API。`tunnel.connector_start_error` 只回報錯誤類型，成功後清除。
- `GET /health/live`：程序存活。`GET /health/ready`：啟動完成且有可用的靜態資料（replica 必須已啟用 generation）時回 200，否則 503。primary 停機**不會**讓 replica 變成未就緒。兩者不受速率限制、不記錄分析，成功時也不寫應用程式的請求日誌。
- 多節點建議改用獨立於 API 程序之外的 supervisor 啟動，而不是 `app/main.py` 內建的 pycloudflared：

```bash
# 預設以 uvicorn app.main:app --host $API_HOST --port $API_PORT 啟動 API。
# 權杖與 SUPERVISOR_* 設定可放在環境變數或專案的 .env（環境變數優先，與 API 相同）。
CLOUDFLARED_TUNNEL_TOKEN=<tunnel token> YABUS_SUPERVISOR_STATUS_FILE=./cluster/supervisor.json \
  python -m app.supervisor
# 或自訂 API 指令
python -m app.supervisor -- uvicorn app.main:app --host 127.0.0.1 --port 8000
```

- supervisor 只在 `/health/ready` 連續成功 `SUPERVISOR_RECOVERY_THRESHOLD`（預設 3）次後才啟動 cloudflared connector；連續失敗 `SUPERVISOR_FAILURE_THRESHOLD`（預設 3）次、API 崩潰（含 SIGSEGV／Windows access violation，會記錄解碼後的結束原因）、結束或卡住（`SUPERVISOR_HANG_TIMEOUT` 秒沒有回應，會被強制終止並重啟）時立即停止 connector。子程序以退避重啟；收到 SIGTERM／Ctrl+C 時先停 connector 再停 API。tunnel 權杖只透過環境變數 `TUNNEL_TOKEN` 交給 cloudflared（不出現在命令列；`.env` 中的其他秘密不會傳給 cloudflared）。supervisor 啟動的 API 程序會帶有 `YABUS_SUPERVISED=1`，且 `CLOUDFLARED_TUNNEL_TOKEN` 被設為空字串——API 載入 `.env` 時只補上**未設定**的變數，因此即使權杖寫在 `.env`，內建 tunnel 也不會和 supervisor 的 connector 同時啟動。cloudflared 執行檔可用 `CLOUDFLARED_PATH` 指定，否則由 pycloudflared 取得。
- 所有節點使用**同一個** tunnel 權杖，由 Cloudflare 在已連線的 connector 之間分配流量；節點未就緒時沒有 connector，就不會收到流量。
- 從內建 tunnel 轉換：改用 `python -m app.supervisor` 啟動即可，權杖可留在 `.env` 或環境變數（supervisor 讀取後只交給 cloudflared，API 的內建 tunnel 由 `YABUS_SUPERVISED=1` 停用）。不要再另外用 uvicorn 啟動帶有權杖的 API，否則會多出一個不受監控的 connector。內建 tunnel 仍保留給單機部署；在 replica 上它會等到節點就緒才連線。

### 遷移與回滾

1. 先更新 primary（設定 `PRIMARY_INTERNAL_TOKEN`，其餘不變），確認 `/api/v1/service-status` 的 `static.generation` 有值（第一次發佈快照需要雜湊驗證，約與一次版本對帳同時間）。
2. 為 primary 建立專用端點，再用 supervisor 啟動 replica，確認 `/health/ready` 為 200、`mode` 為 `normal` 後才讓它加入 tunnel（supervisor 會自動處理）。
3. 回滾：停掉 replica（或移除其 connector），primary 移除叢集變數後重啟即回到單機模式。replica 從不寫入 `app.db`，沒有需要合併回來的使用者資料；`cluster/` 目錄可直接刪除。

### 已知限制

- 速率限制與即時資料快取是各節點各自的記憶體狀態：N 個節點時，單一用戶端可用的總額度約為 N 倍，TDX 即時請求量也約為 N 倍，請依 TDX 點數預算決定節點數。
- primary 是單點：primary 停機期間無法登入、同步收藏、送出回饋或使用個人 MCP（公開功能不受影響）。
- 既有行為未變更：primary 的每週靜態同步仍以改名方式替換 `bus.db`，且不會保留 primary 自己學到的 `source='eta'` 旅行時間（replica 會保留自己的）。
- replica 的 `/api/v1/admin/eta-observations` 需要 primary 可連線才能驗證管理員。

## YABus 宣傳首頁

FastAPI 在 [bus.avianjay.sbs](https://bus.avianjay.sbs/) 的根路徑提供宣傳首頁。
頁面、樣式與圖片位於 `app/web/landing.html`、`app/web/landing.css`、`app/web/landing-assets/`。
原有的帳戶與 OAuth 說明可從首頁連到 `/about#account`，登入入口仍為 `/auth`。

本機可用同一個 Uvicorn 服務預覽 `http://127.0.0.1:8000/`。
上線時先更新現有 BusAPI Server，確認首頁、`/landing.css`、分享圖片
`/landing-assets/share.png`、隱私權政策與服務條款可以存取，再發布
[busapp.avianjay.sbs](https://busapp.avianjay.sbs/) 的 Flutter Web 更新。
這次搬遷沿用現有 Cloudflare Tunnel 設定。

## 環境變數

### TDX 資料來源

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `TDX_CLIENT_ID` | TDX API Client ID（**必填**） | — |
| `TDX_CLIENT_SECRET` | TDX API Client Secret（**必填**） | — |
| `TDX_CITIES` | 逗號分隔的同步城市清單 | 全部支援的 `CityBus` 縣市 |
| `TDX_BASE_URL` | TDX API 基礎網址 | `https://tdx.transportdata.tw/api/basic` |
| `TDX_TOKEN_URL` | TDX OAuth token 端點 | TDX 官方 token URL |
| `TDX_REQUEST_TIMEOUT` | 上游請求逾時秒數 | `30` |
| `TDX_TOKEN_REFRESH_SKEW` | 權杖到期前幾秒預先更新 | `300` |
| `TDX_RETRY_ATTEMPTS` | `429`／`5xx` 最大重試次數 | `6` |
| `TDX_RETRY_BACKOFF` | 重試的基礎退避秒數 | `2.0` |
| `TDX_MIN_REQUEST_INTERVAL` | 每次 TDX 請求間的最小間隔秒數 | `0.5` |
| `STATIC_MERGE_DIRECTIONS` | 是否把每方向各一個 `SubRouteUID` 的路線合併成單一路線 | `true` |

### 資料庫與快取

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `BUS_DB_PATH` | 主資料庫路徑（完整資料） | `./bus.db` |
| `BUS_DOWNLOAD_DB_PATH` | 下載用路線目錄資料庫路徑 | `./downloads/bus.db` |
| `BUS_APP_DB_PATH` | 應用程式資料庫路徑（帳號、分析、公告、回饋、同步資料，與靜態資料庫分離） | `bus.db` 同目錄下的 `app.db` |
| `REALTIME_CACHE_TTL` | 記憶體內即時資料快取秒數 | `15` |
| `REALTIME_TRACK_TTL` | 同城市即時查詢的批次時窗秒數 | `30` |
| `REALTIME_REQUEST_BUDGET_SECONDS` | API 上游等待預算；排隊、權杖取得、節流、重試與各資源共用期限 | `10` |
| `TDX_NEAR_STOP_CITIES` | 到站資料不帶車牌、改由 TDX `RealTimeNearStop` 取得站上車牌的縣市（逗號分隔）；每次更新每 25 條路線多一個 TDX 請求，設為空值可關閉 | `Taipei,NewTaipei` |

### 網路與部署

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `CORS_ORIGINS` | 逗號分隔的允許 CORS 來源。Flutter Web 本機開發請包含 `http://localhost:8080` 與 `http://127.0.0.1:8080` | *(空，停用 CORS)* |
| `CLOUDFLARED_TUNNEL_TOKEN` | 設定後會在啟動時自動建立 Cloudflare Tunnel（以 `python -m app.supervisor` 啟動時改由 supervisor 的 connector 使用，API 內建 tunnel 不啟動） | *(未設定)* |

### 多伺服器（詳見「多伺服器部署」）

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `SERVER_ROLE` | `primary` 或 `replica` | `primary` |
| `SERVER_NODE_ID` | 節點 ID（英數、`.`、`_`、`-`，最多 64 字元） | `1` |
| `PRIMARY_SERVER_URL` | replica 連到 primary 的專用端點（不可為共用公開 hostname） | — |
| `PRIMARY_INTERNAL_TOKEN` | 節點間共用的內部權杖（≥ 32 字元）；primary 設定後才開放內部 API 與快照 | — |
| `REPLICA_SYNC_INTERVAL` | replica 檢查靜態資料的間隔秒數（最少 30） | `300` |
| `CLUSTER_DATA_DIR` | 快照／generation／分析 spool 存放目錄 | `bus.db` 同目錄下的 `cluster/` |
| `CLUSTER_PUBLIC_HOSTNAMES` | 額外的公開 hostname（逗號分隔），`PRIMARY_SERVER_URL` 不可使用 | *(空)* |
| `PRIMARY_ALLOW_INSECURE_HTTP` | 允許對非私有位址使用 http | `false` |
| `PRIMARY_REQUEST_TIMEOUT`／`PRIMARY_CONNECT_TIMEOUT` | 轉送逾時／連線逾時秒數 | `30`／`3` |
| `PRIMARY_HEALTH_INTERVAL` | primary 探測間隔秒數 | `5` |
| `PRIMARY_FAILURE_THRESHOLD`／`PRIMARY_RECOVERY_THRESHOLD` | 判定 primary 不可用／恢復所需的連續次數 | `2`／`2` |
| `PRIMARY_FORWARD_MAX_BODY_BYTES` | 轉送請求 body 上限 | `2097152` |
| `AUTH_INTROSPECTION_TIMEOUT` | 權杖驗證逾時秒數 | `2` |
| `AUTH_INTROSPECTION_CACHE_TTL`／`AUTH_INTROSPECTION_NEGATIVE_TTL` | 權杖驗證結果快取秒數（有效／無效） | `60`／`30` |
| `REPLICA_SYNC_RETRY_BASE`／`REPLICA_SYNC_RETRY_MAX` | 同步失敗重試退避的基礎／上限秒數 | `15`／`900` |
| `REPLICA_SYNC_INTEGRITY_CHECK` | 下載後的完整性檢查：`full` 或 `quick` | `full` |
| `REPLICA_ACTIVATION_GRACE` | 啟用新 generation 後補差量前的等待秒數 | `60` |
| `REPLICA_ANALYTICS_SPOOL_MAX_ROWS`／`REPLICA_ANALYTICS_SHIP_INTERVAL` | 分析 spool 上限列數／送出間隔秒數 | `200000`／`30` |
| `YABUS_SUPERVISOR_STATUS_FILE` | supervisor 狀態檔路徑（API 讀取後顯示於 service-status） | *(未設定)* |
| `YABUS_SUPERVISED` | supervisor 對 API 子程序設為 `1`；值為 `1`／`true`／`yes`／`on` 時 API 一律不啟動內建 tunnel，不論權杖從何而來。通常不需手動設定 | *(未設定)* |
| `API_HOST`／`API_PORT` | supervisor 預設 API 指令的位址與埠 | `127.0.0.1`／`8000` |
| `SUPERVISOR_INTERVAL`／`SUPERVISOR_FAILURE_THRESHOLD`／`SUPERVISOR_RECOVERY_THRESHOLD`／`SUPERVISOR_HANG_TIMEOUT`／`SUPERVISOR_STARTUP_TIMEOUT` | supervisor 探測間隔、門檻與逾時 | `2`／`3`／`3`／`15`／`300` |
| `CLOUDFLARED_PATH` | supervisor 使用的 cloudflared 執行檔 | 由 pycloudflared 取得 |

### 身份驗證（OAuth）

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `AUTH_PUBLIC_BASE_URL` | API 伺服器的對外網址（OAuth callback 會以此為基準） | `https://bus.avianjay.sbs` |
| `AUTH_STATE_TTL_SECONDS` | OAuth state 有效秒數 | `600` |
| `AUTH_SNOWFLAKE_NODE_ID` | 帳號 ID 產生用的 Snowflake node ID | `0` |
| `DISCORD_OAUTH_CLIENT_ID` | Discord OAuth Client ID | — |
| `DISCORD_OAUTH_CLIENT_SECRET` | Discord OAuth Client Secret | — |
| `GOOGLE_OAUTH_CLIENT_ID` | Google OAuth Web Client ID | — |
| `GOOGLE_OAUTH_CLIENT_SECRET` | Google OAuth Web Client Secret | — |
| `GOOGLE_NATIVE_OAUTH_CLIENT_IDS` | 逗號分隔，Android／iOS 原生 Google Sign-In 允許的 ID token `aud` | *(空)* |
| `APPLE_SIGN_IN_CLIENT_IDS` | 逗號分隔，Sign in with Apple 允許的 identity token `aud`（App 的 Bundle ID） | `tw.avianjay.taiwanbus.flutter` |
| `APPLE_SIGN_IN_SERVICES_ID` | 網頁版專用的 Apple Services ID，不是原生 Bundle ID | *(未設定時不顯示網頁版 Apple 登入)* |
| `APPLE_TEAM_ID` | Apple Developer Team ID | *(未設定)* |
| `APPLE_SIGN_IN_KEY_ID` | Sign in with Apple 金鑰（.p8）的 Key ID | *(未設定)* |
| `APPLE_SIGN_IN_PRIVATE_KEY` | .p8 金鑰內容（單行時可用 `\n` 表示換行） | *(未設定)* |
| `APPLE_SIGN_IN_PRIVATE_KEY_PATH` | .p8 金鑰檔路徑，`APPLE_SIGN_IN_PRIVATE_KEY` 未設定時使用 | *(未設定)* |
| `APP_PUBLIC_BASE_URL` | App／Web 前端的對外網址 | `https://busapp.avianjay.sbs` |

`GOOGLE_OAUTH_CLIENT_ID` 也會被接受為原生 Google ID token 的合法 audience，方便 App 以 Web Client ID 作為 `serverClientId` 使用。

### 跨平台推播（FCM HTTP v1）

先部署後端，再開放新版 App。三平台共用同一個 Firebase 專案、OAuth 快取與 HTTP v1 sender。新客戶端用 Firebase Installation ID（FID）；舊 Android／Web registration token 仍獨立支援。iOS 經 FCM 轉送 APNs；**必須先在 Firebase Console 設定 iOS App 與 APNs 金鑰**。Apple 登入及 `/api/v1/auth/apple-notifications` 與此無關。

建立公告時選擇推播，與公告同一筆交易排入 `app.db`，回應 `push_notification.state=queued`。只有 primary 會派送。管理頁重新整理或以管理者讀 `/api/v1/announcements/all` 可看結果；`sent` 是供應商接受，不是手機已收到。舊 APNs 僅支援公告，不接收 Discord 操作。

完整 API、環境設定範例、部署順序、回退與退場條件見 [PUSH.md](PUSH.md)。`public-config` 的旗標只表示設定狀態，不是外部送達測試。

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `APNS_TOPIC` | iOS 主程式 Bundle ID；設為空字串可停用 APNs，不影響登入 | `tw.avianjay.taiwanbus.flutter` |
| `FCM_IOS_ENROLLMENT_ENABLED` | Firebase／Apple 設定完成才開放新 iOS 安裝遷移；已遷移的裝置仍能更新 | `false` |
| `LEGACY_APNS_ENABLED` | 舊 TestFlight 匿名 APNs 公告相容層 | `true` |
| `FCM_PROJECT_ID` | Firebase 專案 ID | `yabus-111c1` |
| `FCM_SERVICE_ACCOUNT_JSON` | FCM 服務帳戶 JSON 內容（伺服器端發送推播用） | — |
| `FCM_SERVICE_ACCOUNT_JSON_PATH` | FCM 服務帳戶 JSON 檔案路徑（與上者擇一） | — |
| `FCM_WEB_API_KEY` | Web push 用的 Firebase API Key | 專案預設值 |
| `FCM_WEB_AUTH_DOMAIN` | Firebase Auth Domain | 專案預設值 |
| `FCM_WEB_STORAGE_BUCKET` | Firebase Storage Bucket | 專案預設值 |
| `FCM_WEB_MESSAGING_SENDER_ID` | Firebase Messaging Sender ID | 專案預設值 |
| `FCM_WEB_APP_ID` | Firebase Web App ID | 專案預設值 |
| `FCM_WEB_MEASUREMENT_ID` | Firebase Measurement ID | 專案預設值 |
| `FCM_WEB_VAPID_KEY` | Web push 訂閱用的 VAPID key | *(空)* |

`FCM_WEB_*` 屬於公開的用戶端設定值，會透過 `GET /api/v1/push/public-config` 提供給前端；`FCM_SERVICE_ACCOUNT_JSON`／`FCM_SERVICE_ACCOUNT_JSON_PATH` 才是需要保密的伺服器端憑證。

### 帳號雲端同步

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `ACCOUNT_SYNC_MAX_PAYLOAD_BYTES` | 單一同步文件的最大位元組數 | `524288`（512 KiB） |
| `ACCOUNT_SYNC_MAX_FAVORITES` | 單一帳號最多可同步的收藏數量 | `25` |
| `ACCOUNT_SYNC_MAX_GROUP_NAME_LENGTH` | 收藏群組名稱最大長度 | `120` |
| `ACCOUNT_SYNC_MAX_JSON_DEPTH` | 同步 payload 允許的最大 JSON 巢狀深度 | `16` |

### Discord Bot 整合（詳見 [DISCORD_BOT.md](DISCORD_BOT.md)）

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `DISCORD_BOT_SERVICE_TOKEN_SHA256` | Bot 服務權杖的 SHA-256 hex，逗號分隔（可輪替）；未設定時停用 Bot 端點 | *(空)* |
| `INTEGRATION_LINK_TTL_SECONDS` | Bot 連結代碼有效秒數 | `600` |
| `TRIP_REQUEST_TTL_SECONDS` | 遠端乘車追蹤要求的預設有效秒數 | `600` |
| `REMINDER_ENGINE_ENABLED` | 在 primary 執行到站提醒背景工作 | `true` |
| `REMINDER_ENGINE_INTERVAL_SECONDS` | 背景工作間隔秒數 | `30` |

### 意見回饋

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `FEEDBACK_DISCORD_WEBHOOK_URL` | 新意見回饋通知用的 Discord Webhook（選用） | — |

新回饋通知只會包含 metadata 與後台連結，不會把使用者填寫的標題／內容原文送到 Discord。

### 即時資料全空警報

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `REALTIME_ALERT_DISCORD_WEBHOOK_URL` | 縣市即時資料全空／恢復的通知 Webhook；未設定時改用 `FEEDBACK_DISCORD_WEBHOOK_URL` | — |
| `REALTIME_EMPTY_ALERT_AFTER_SECONDS` | 某縣市的 ETA 刷新要連續沒有資料多久才通知；`0` 關閉 | `900` |

TDX 可能整個縣市都回 `200 []`，但不會出錯（2026-10 高雄就這樣好幾天，最後是使用者回報才發現）。伺服器會檢查原本就在做的 ETA 刷新，不會額外打 TDX。某縣市在門檻時間內，每次刷新都沒有任何一筆對得上路線的資料，而且期間至少涵蓋 3 條不同路線，就通知一次；之後一拿到資料就再通知「已恢復」。單一路線本來就沒資料不會觸發。收到通知時，可以不加 `$filter` 直接查該縣市的 TDX ETA：也是 0 筆代表上游沒資料，有資料則代表我們的路線篩選或對映壞了。

台中另有備援（見下節）：若 TDX 空、但備援正在供料，這則通知會降級為黃色「上游空、已切備援」的資訊級提示（使用者其實沒有看到空白）；若備援之後也補不上，才會升級成紅色「使用者看到空白」告警。

### 台中即時到站備援

TDX 的台中 ETA 曾在 2026-11/12 整整空白約 25 小時，所有台中路線的到站時間對使用者整片空白。為此新增一個被動備援來源：**台中市 eBus GraphQL**（`citybus.taichung.gov.tw/ebus/graphql`，即官方台中 Go App 使用的同一端點）。

- 只在 TDX 對某路線「完全沒有可對應資料」時才啟用；TDX 有資料時**永遠優先**，備援不覆蓋。
- 路線以「顯示名稱」對到 eBus 的整數路線 id（例：`105副 → 1051`）；站牌以 eBus 的 `sid` 直接對到本地 `stopid`；方向以站序比對回本地 `pathid`。
- 同時補上車輛即時位置（`buses`），讓地圖與 backfill 在 TDX 空白時也能運作。
- 備援資料標記 `_source=taichung_ebus`，**不會**寫入 ETA 觀測訓練集；任何備援失敗都被吞掉，不影響主流程。
- 請求有每路線 TTL 快取與單次補量上限，避免整城空白時一次爆量打上游。

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `TAICHUNG_FALLBACK_ENABLED` | 啟用台中 eBus 備援 | `true` |
| `TAICHUNG_EBUS_BASE_URL` | eBus GraphQL 端點 | `https://citybus.taichung.gov.tw/ebus/graphql` |
| `TAICHUNG_EBUS_CACHE_TTL` | 每路線 payload 快取秒數 | `20` |
| `TAICHUNG_EBUS_TIMEOUT` | 上游逾時秒數（未設時沿用 `TDX_REQUEST_TIMEOUT`） | `30` |
| `TAICHUNG_EBUS_MAX_ROUTES_PER_REFRESH` | 單次刷新最多補幾條路線 | `60` |

### ETA 觀測資料收集（預設關閉）

| 變數 | 說明 | 預設值 |
| --- | --- | --- |
| `ETA_OBSERVATIONS_ENABLED` | 是否保存後端原本就取得的 TDX 預估到站資料 | `false` |
| `ETA_OBSERVATIONS_CITIES` | 逗號分隔，要收集的縣市 | `Taichung` |
| `ETA_OBSERVATIONS_DB_PATH` | 獨立 SQLite 檔案路徑 | `app.db` 同目錄下的 `eta_observations.db` |
| `ETA_OBSERVATIONS_RETENTION_DAYS` | 原始資料保留天數 | `30` |
| `ETA_OBSERVATIONS_MAX_BYTES` | 資料庫加上 `-wal`／`-shm` 的大小上限；超過時先刪最舊的資料 | `1073741824` |
| `ETA_OBSERVATIONS_MIN_FREE_BYTES` | 磁碟剩餘空間低於此值時暫停收集 | `2147483648` |
| `ETA_OBSERVATIONS_QUARANTINE_MAX_BYTES` | 所有隔離副本（含 `-wal`／`-shm`）合計的大小上限；放不下時不隔離，改為暫停收集。`0` 表示永不自動隔離 | `1073741824` |

開啟後，即時到站每次向 TDX 取得新資料時，會把該路線的原始預估（觀測時間、上游更新時間、路線、方向、站牌、車牌、秒數、狀態碼）交給背景執行緒寫入獨立資料庫。不會多打任何 TDX 請求，也不保存帳號、裝置或 IP。寫入失敗、佇列滿或磁碟不足只會少存資料，不影響 API 回應。關閉時不建立檔案、不啟動執行緒。

`GET /api/v1/admin/eta-observations`（admin）回報收集狀態：寫入與重複筆數、佇列丟棄數、寫入失敗數、最後錯誤、暫停原因、檔案大小與剩餘空間。

回應中的 `worker_pid` 是回答這次請求的 worker 程序，`counters_scope` 固定為 `single_worker`：所有計數、狀態與錯誤訊息都只屬於那一個 worker，**不是**各 worker 的加總。多 worker 部署時要多查幾次，用 `worker_pid` 分辨是哪一個。`quarantined_copies`／`quarantine_bytes` 是查詢當下目錄內隔離副本的份數與總大小，每個 worker 看到的都一樣。

`eta_predictions.list_pos` 只是該站在單一快照內的排序，不是車輛識別；跨時間追蹤同一台車要用 `plate`。

故障處理：

- 資料庫被鎖住、磁碟或資料庫已滿、I/O 錯誤、無法開檔，一律只是少存資料並在 30 秒後重試（已滿時暫停到空間恢復），**不會**搬動或重建資料庫。
- 只有 SQLite 回報 `CORRUPT`／`NOTADB`，而且重新開檔跑 `PRAGMA integrity_check` 仍然不通過，才會把資料庫連同 `-wal`／`-shm` 改名為 `eta_observations.db.corrupt-<時間>*` 後重新建立；不刪除任何檔案。
- 隔離副本不會自動刪除，所以隔離前有四道限制。任何一道不通過就**不隔離**：損壞的資料庫留在原地，收集暫停（`paused_reason=corrupt`），原因記在 `quarantine_blocked`：
  - `too_soon`：每小時最多隔離一次。
  - `too_many_copies`：目錄內已有 3 份隔離副本。
  - `copies_over_budget`：現有副本加上這次要隔離的檔案（含 `-wal`／`-shm`），合計會超過 `ETA_OBSERVATIONS_QUARANTINE_MAX_BYTES`。
  - `low_disk_space`：磁碟剩餘空間低於 `ETA_OBSERVATIONS_MIN_FREE_BYTES`，或讀不到剩餘空間。
- 因 `corrupt` 暫停後不會自行恢復。請先把 `*.corrupt-*` 副本（或損壞的資料庫本身）複製到別處或刪除，再重新啟動服務。ETA 收集最多約佔用 `ETA_OBSERVATIONS_MAX_BYTES` 加 `ETA_OBSERVATIONS_QUARANTINE_MAX_BYTES`（預設合計 2 GiB），設定時請連同 `ETA_OBSERVATIONS_MIN_FREE_BYTES` 與磁碟上的其他資料一起算。
- `eta_observations.db-guard` 是 0 位元組的鎖檔：每個 worker 開著資料庫時持有共享鎖，隔離前必須取得獨占鎖，所以不會在其他 worker 還開著資料庫時把檔案移走（`quarantine_deferred` 計數）。請勿刪除。用 `sqlite3` 等外部工具直接開啟正式資料庫不受這個鎖保護，分析請先複製檔案。
- 正常關閉最多等 6 秒把佇列寫完，寫不完的計入 `dropped_on_shutdown`。程序被強制終止時，記憶體佇列中尚未寫入的快照（最多 256 筆）會遺失，已提交的資料不受影響；每批寫入是單一交易，不會留下寫到一半的快照。主機當機或斷電可能遺失最後幾筆交易（`synchronous=NORMAL`），資料庫本身保持一致。
- 多個 worker 可共用同一個檔案，同一份快照只會存一次；各 worker 的計數各自獨立，狀態端點回報的是處理該請求的那個 worker（回應中的 `worker_pid`）。

#### 預估準確度統計

寫入執行緒每 60 秒（`accuracy_interval`）從已存的快照算出公車實際到站的時間，跟當初顯示的預估比較，結果給 `GET /api/v1/routes/{routeid}/eta-accuracy`（格式見下方「公車預估準確度回應格式」）。程式在 `app/eta_accuracy.py`，不另外打 TDX，也不需要新的環境變數；`ETA_OBSERVATIONS_ENABLED` 開著就會做。

怎麼判斷到站（逐台車用車牌追蹤，沒有車牌的資料用不到，例如雙北）：

- 這台車第一次在某站被標「進站」（`VehicleStopStatus` 1）：到站時間取它上一次被看到和這一次的中點，兩次相隔最多 120 秒，否則這次不算。
- 沒標進站：這台車已經不列在該站，而且它還列著的站全在該站之後，就算過站；時間取前後兩次的中點，同樣最多相隔 120 秒，而且最後一次的 `EstimateTime` 要在 240 秒內。車在離站還遠的時候消失不算過站。
- 被截斷（`truncated`）的快照不拿來判斷，缺的那幾列會被誤認成「已經過站」。

誤差 = 實際到站 − （預估的上游時間 + `EstimateTime`），正值代表比顯示的晚。每次到站在每個「顯示幾分鐘」區間（1–3、3–5、5–10、10–20 分）只算一個值，是這台車對這站在該區間所有預估的平均，所以常被看到的車不會比只被看到幾次的車權重大。區間依「伺服器收到時倒數到多少」來分，也就是乘客實際看到的數字。

儲存（同一個 `eta_observations.db`，只增加資料表，schema 版本不變）：

- `eta_accuracy_bins`：每條路線、方向、天、區間，誤差每 10 秒一格有幾次到站。模擬的熱門路線（60 站、雙向各約 10 台車在跑）4 小時約 100 列。
- `eta_accuracy_days`：每條路線、方向、天，有幾次到站（同一次到站只算一次）。
- `eta_accuracy_progress`：每條路線算到哪個時間。快照至少要 10 分鐘前的才算（等晚到的寫入），累積滿 1 小時才算一次，一次最多 3 小時，並往前多讀 1 小時的預估。
- `eta_accuracy_lease`：多 worker 時同一時間只有一個在算，租約 3 分鐘；持有者停了，別的 worker 會接手。兩個 worker 真的同時算到同一段，也只會存一次（以進度做 compare-and-set）。

每次最多花 2 秒（`accuracy_budget_seconds`），超過就留到下一輪；一條路線的一段可能超過（熱門路線 3 小時約 1 秒），這段時間新的快照在佇列裡等。收集暫停中（磁碟不足、損壞等）或寫入失敗正在退避時不算。統計資料依天數保留，跟著 `ETA_OBSERVATIONS_RETENTION_DAYS` 刪；空間不足時刪的是原始快照，不刪統計。

狀態端點多了 `accuracy_windows`、`accuracy_arrivals`、`accuracy_samples`、`accuracy_failures`、`accuracy_lease_held_elsewhere`（因為別的 worker 在算而跳過的次數）與 `last_accuracy_at`，一樣只屬於回答的那個 worker。

## 公開公車路線頁與 Sitemap

首頁的「依縣市瀏覽公車路線」連到 `/bus`，再由縣市目錄（例如 `/bus/taichung`）進入 `/bus/{city}/{routeid}`。縣市代碼沿用 TDX 城市英文名稱的小寫形式，公路客運使用 `intercity`。請從目錄取得連結，路線顯示名稱可能重複，網址使用資料庫中的正規 ID。合併方向留下的別名以 301 導向正規頁。

FastAPI 在每個節點用 Jinja2 渲染本機靜態資料。頁面包含至少有兩站的方向、站序、營運業者與可辨識的起站發車時間或班距。按「查即時到站」才會呼叫既有即時 API。尚未同步時，目錄與 Sitemap 回傳 503 和 `Retry-After`，請先檢查靜態同步或 replica 快照。

部署時在每個節點更新 `requirements.txt` 的依賴，並一併部署 `app/web/bus/` 與 `app/web/landing-assets/`。不需要新增環境變數或執行資料庫遷移。正式站沿用 `AUTH_PUBLIC_BASE_URL=https://bus.avianjay.sbs` 與 `APP_PUBLIC_BASE_URL=https://busapp.avianjay.sbs`，請確認各節點設定一致。自架到其他網域時，首頁、關於和法律頁的靜態 canonical 與分享網址也要一起改。

部署後驗收

1. 由公開網域讀取 `/robots.txt` 與 `/sitemap.xml`，確認回應為 200、內容為正確的純文字與 XML，且未被代理層的機器人驗證頁或規則取代。
2. 從目錄抽查兩個縣市和公路客運的路線，停用 JavaScript 仍須看得到站序。重新啟用後測試即時到站與開啟 App。
3. 在 Google Search Console 提交 `https://bus.avianjay.sbs/sitemap.xml`，再用網址審查測試一條路線。超過 50,000 個網址時，主檔會自動改為分檔索引。資料同步後不需逐條重新提交。

本機執行 `python -m pytest -q test_public_bus.py test_brand_page.py`。已安裝 Playwright 與 Chromium 時，可設 `RUN_BUS_BROWSER_TESTS=1` 加跑手機版互動測試，也可用 `BUS_TEST_BROWSER_EXECUTABLE` 指定 Chromium 執行檔。

## API 端點

所有端點皆掛在同一個 FastAPI 應用下，完整、即時的請求／回應規格請直接查看：

- `GET /info/docs` — Swagger UI
- `GET /info/redoc` — ReDoc
- `GET /info/openapi.json` — OpenAPI schema

以下依模組列出主要端點：

<details>
<summary><strong>公車（Bus）</strong></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/downloads/bus.db` | 下載路線目錄資料庫 |
| GET | `/downloads/{name}.db` | 下載指定城市的站牌資料庫（如 `Taipei`） |
| GET | `/api/v1/routes` | 跨城市搜尋路線 |
| GET | `/api/v1/cities/{city}/routes` | 依城市搜尋路線 |
| GET | `/api/v1/cities/{city}/stops/nearby` | 查詢城市內鄰近站牌 |
| GET | `/api/v1/stops/search` | 依中英文站名搜尋行經路線與方向，可一次指定多個城市 |
| GET | `/api/v1/routes/{routeid}/realtime` | 單一路線即時到站 |
| GET | `/api/v1/batchroutes/{routeids}/realtime` | 批次查詢多條路線即時到站（同城市共用一次 TDX 請求） |
| GET | `/api/v1/routes/{routeid}/realtime/buses` | 路線上所有公車目前位置 |
| GET | `/api/v1/routes/{routeid}/eta-accuracy` | 過去約 30 天，顯示的到站時間和公車實際到站差多少（需開啟 ETA 觀測） |
| GET | `/api/v1/cities/{city}/buses` | 整個城市的公車即時位置（全公車地圖）|
| GET | `/api/v1/routes/{routeid}/stops` | 路線站序清單 |
| GET | `/api/v1/routes/{routeid}/paths/{pathid}/points` | 路線線型座標點 |
| GET | `/api/v1/routes/{routeid}/schedule` | 路線班表 |
| GET | `/api/v1/routes/{routeid}/operators` | 路線所屬客運業者 |
| GET | `/api/v1/routes/{routeid}/stop-estimated-times` | 各站牌估計行車時間 |
| GET | `/api/v1/routes/{routeuid}/alerts` | 路線警示資訊 |
| GET | `/api/v1/stops/{stopid}/passby` | 會停靠指定站牌的路線與預估到站時間 |
| GET | `/api/v1/holidays` | 假日資訊（用於判斷是否採用假日班表） |
| GET | `/api/v1/database/{name}/version` | 資料庫版本查詢（`main`／`download`／城市名稱） |

</details>

<details>
<summary><strong>捷運（Metro）</strong> — 前綴 <code>/api/v1/metro</code></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/systems` | 支援的捷運系統清單 |
| GET | `/{system}/lines` | 路線清單 |
| GET | `/{system}/stations` | 車站清單 |
| GET | `/{system}/station-of-line` | 路線行經車站 |
| GET | `/{system}/lines/{line_id}/liveboard` | 列車到站看板 |
| GET | `/{system}/lines/{line_id}/eta` | 列車到站預估時間 |
| GET | `/{system}/lines/{line_id}/shape` | 路線線型 |
| GET | `/{system}/frequency` | 班距資訊 |
| GET | `/{system}/s2s-traveltime` | 站間行駛時間 |
| GET | `/{system}/station-timetable` | 車站時刻表 |

</details>

<details>
<summary><strong>台鐵／高鐵（Rail）</strong> — 前綴 <code>/api/v1</code></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/thsr/stations` | 高鐵車站清單 |
| GET | `/thsr/timetable/od` | 高鐵起訖站時刻表 |
| GET | `/thsr/timetable/today` | 高鐵當日時刻表 |
| GET | `/thsr/seats/{station_id}` | 高鐵座位供需狀況 |
| GET | `/thsr/alerts` | 高鐵行車警示 |
| GET | `/thsr/shape` | 高鐵路線線型 |
| GET | `/tra/stations` | 台鐵車站清單 |
| GET | `/tra/lines` | 台鐵路線清單 |
| GET | `/tra/station-of-line` | 台鐵各路線的站序清單 |
| GET | `/tra/timetable/od` | 台鐵起訖站時刻表 |
| GET | `/tra/liveboard/{station_id}` | 台鐵車站即時到站看板 |
| GET | `/tra/train-positions/{station_id}` | 台鐵列車位置 |
| GET | `/tra/shape` | 台鐵路線線型 |
| GET | `/tra/alerts` | 台鐵行車警示 |

</details>

<details>
<summary><strong>YouBike／公共自行車（Bike）</strong> — 前綴 <code>/api/v1/bike</code></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/cities` | 支援公共自行車系統的城市 |
| GET | `/stations` | 站點與即時可借還車輛數 |
| GET | `/nearby` | 依座標查詢鄰近自行車站 |

</details>

<details>
<summary><strong>身份驗證（Auth）</strong></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/api/v1/auth/discord-start` | 開始 Discord OAuth 流程 |
| GET | `/api/v1/auth/google-start` | 開始 Google OAuth 流程 |
| GET | `/api/v1/auth/apple-web-config` | 是否已啟用網頁版 Apple 登入（僅回傳 `enabled`） |
| GET | `/api/v1/auth/apple-start` | 開始網頁版 Apple 登入 |
| POST | `/api/v1/auth/apple-callback` | Apple 授權回呼（`form_post`） |
| GET | `/api/v1/auth/discord-callback` | Discord OAuth callback |
| GET | `/api/v1/auth/google-callback` | Google OAuth callback |
| POST | `/api/v1/auth/google-native` | 原生 Android／iOS Google Sign-In（驗證 ID token） |
| GET | `/api/v1/auth/me` | 取得目前登入帳號資訊 |
| GET | `/api/v1/auth/devices` | 列出目前帳號已登入的裝置 |
| POST | `/api/v1/auth/link/discord-start` | 將 Discord 連結到目前帳號 |
| POST | `/api/v1/auth/link/google-start` | 將 Google 連結到目前帳號 |
| POST | `/api/v1/auth/link/apple-start` | 網頁版將 Apple 連結到目前帳號（需 Bearer token） |
| GET | `/api/v1/auth/link/pending` | 查詢待確認的連結請求 |
| POST | `/api/v1/auth/link/confirm` | 確認帳號連結 |
| POST | `/api/v1/auth/logout` | 登出目前裝置 |
| POST | `/api/v1/auth/logout-all` | 登出目前帳號的所有裝置 |

</details>

<details>
<summary><strong>帳號雲端同步（Account Sync）</strong></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/api/v1/account/sync` | 取得所有同步命名空間的狀態摘要 |
| GET | `/api/v1/account/sync/{namespace}` | 取得指定命名空間的內容（如收藏） |
| PUT | `/api/v1/account/sync/{namespace}` | 上傳／合併同步內容（支援 `base_revision`／`base_etag` 樂觀鎖與衝突策略） |

</details>

<details>
<summary><strong>推播（Push）</strong></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/api/v1/push/public-config` | 取得 `apns_enabled`、`fcm_enabled` 與公開的 FCM Web 設定 |
| POST | `/api/v1/push/apns-token` | 註冊 iOS 裝置：`token`（十六進位）、`environment`（`sandbox` 或 `production`） |
| POST | `/api/v1/push/fcm-token` | 三平台 FCM 安裝註冊／更新偏好：`fid` 與相容的 `token` 二擇一 |
| DELETE | `/api/v1/push/fcm-token` | 以安裝金鑰撤回這台裝置的推播註冊，或只解除帳號綁定 |

</details>

<details>
<summary><strong>公告（Announcements）</strong></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/api/v1/announcements` | 依平台／版本取得有效公告 |
| GET | `/api/v1/announcements/all` | 取得全部公告，含已過期（mod／admin） |
| POST | `/api/v1/announcements` | 建立公告（mod／admin） |
| PATCH | `/api/v1/announcements/{announcement_id}` | 更新公告（mod／admin） |
| GET | `/admin/announcements` | 公告管理後台頁面 |

</details>

<details>
<summary><strong>意見回饋（Feedback）</strong></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| POST | `/api/v1/feedback` | 提交意見回饋 |
| GET | `/api/v1/admin/feedbacks` | 意見回饋清單（admin） |
| GET | `/admin/feedbacks` | 意見回饋管理後台頁面 |

提交需要登入，每個帳號每分鐘限一次。必填 `title`（1–100 字）與 `content`（1–4000 字）。以下欄位皆可省略或傳入 `null`，舊版 App 的請求仍相容：

| 選填欄位 | 格式 |
| --- | --- |
| `category` | `bug`、`data`、`feature` 或 `other` |
| `route_context` | 相關地區、路線、方向或站牌，最多 200 字；空白視為未提供 |
| `contact` | 用戶自行填寫的聯絡方式，最多 200 字；空白視為未提供 |
| `diagnostics` | 用戶主動選擇附上的 App 與顯示資訊，格式如下；省略時不自動建立 |

```json
{
  "title": "到站資訊有誤",
  "content": "307 公車到站後仍顯示 5 分鐘。",
  "category": "data",
  "route_context": "臺北市 307，往板橋，臺北車站",
  "contact": "rider@example.test",
  "diagnostics": {
    "app_version": "1.2.3",
    "build_number": "45",
    "commit_hash": "abcdef0",
    "platform": "android",
    "locale": "zh-TW",
    "screen_width": 390,
    "screen_height": 844,
    "text_scale": 1.2,
    "brightness": "dark"
  }
}
```

提供 `diagnostics` 時，上例的九個欄位皆必填，且不接受額外欄位。`app_version`、`build_number`、`commit_hash`、`locale` 分別最多 100、40、64、35 字；`platform` 為 `android`、`ios`、`macos`、`windows`、`linux`、`fuchsia` 或 `web`。畫面寬高使用邏輯像素的正整數（上限 100000）；`text_scale` 是以 14pt 文字計算的縮放比例（大於 0、最多 10）；`brightness` 為 `light` 或 `dark`。

管理員清單回傳上述欄位，管理後台可顯示、搜尋補充資訊。原有的請求 User-Agent 與帳號資訊仍依既有流程記錄；選填資訊僅儲存於應用資料庫，Discord 通知維持只包含中繼資料。

部署時先更新後端，再發布新版 App。啟動時 `init_app_db()` 會自動補上可空的欄位，保留歷史資料；舊回饋的新增欄位回傳 `null`。尚未更新的後端會拒絕新增欄位。

</details>

<details>
<summary><strong>管理與分析（Admin / Analytics）</strong></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/api/v1/admin/users` | 使用者清單（admin） |
| PATCH | `/api/v1/admin/users/{account_id}` | 變更使用者角色（admin） |
| POST | `/api/v1/admin/users/{account_id}/logout-all` | 撤銷該使用者所有裝置登入（admin） |
| GET | `/api/v1/admin/analytics` | 請求分析彙總（admin） |
| GET | `/admin/user_manage` | 使用者管理後台頁面 |
| GET | `/admin/analytics` | 分析儀表板頁面 |

</details>

<details>
<summary><strong>法律頁面（Legal）</strong></summary>

| Method | Path | 說明 |
| --- | --- | --- |
| GET | `/api/v1/terms-of-service` | 服務條款（JSON） |
| GET | `/api/v1/privacy-policy` | 隱私權政策（JSON） |
| GET | `/terms-of-service` | 服務條款頁面 |
| GET | `/privacy-policy` | 隱私權政策頁面 |

</details>

### 站名搜尋

`GET /api/v1/stops/search` 使用既有靜態資料庫，不呼叫 TDX 即時來源。

```bash
curl --get https://bus.avianjay.sbs/api/v1/stops/search \
  --data-urlencode "query=市政府" \
  --data-urlencode "cities=Taipei,NewTaipei" \
  --data-urlencode "limit=40"
```

- `query` 必填，最多 120 字元；支援中英文、大小寫與「台／臺」正規化。`%`、`_` 與引號皆視為文字。
- `cities` 選填，接受以逗號分隔的正式城市名稱或代碼，如 `Taipei,NWT,InterCity`；省略代表全台。無效或空白城市項目回傳 `422`。
- `limit` 預設 40，上限 100。每個 `(routeid, pathid)` 回傳最符合的一站，先精確比對，再前綴、部分比對；同方向重複站牌不會占用多個結果名額。
- 每筆包含 `routeid`、`route_name`／`route_name_en`、`pathid`、`path_name`／`path_name_en`、`stopid`、`stop_name`／`stop_name_en`、`seq`、`lat`、`lon` 與 `city_code`。`stopid` 保留原字串，包括前導零。
- 合法查詢沒有結果時回傳 `200` 與空陣列；原有全域 rate limit 同樣適用。

### 公車即時到站回應格式

```bash
curl http://127.0.0.1:8000/api/v1/routes/TPE307/realtime
```

每個站牌物件包含：

- `eta`：該站最近一班的到站秒數（向下相容欄位）
- `eta_reference_at`：`eta`／`etas[].eta` 的計算基準時間（Unix 秒）。前端倒數只能扣除此時間之後的經過秒數。
- `updated_at`：上游觀測更新時間，用於判斷資料新鮮度；不要再拿它扣一次 ETA。單路線、批次、站牌及整站查詢均保留這兩種時間。
- `message`：站牌狀態文字（向下相容；`eta` 有值時通常為空）
- `buses`：預估最快抵達本站的車輛車牌（每輛車只會出現一次）
  - `source`：`tdx`（原生逐站到站資料）或 `backfill_buses`（原本在 TDX 到站資料中出現、後來消失的車輛，暫時以 `/realtime/buses` 車輛位置回補）
  - 雙北的到站資料不帶車牌，車牌改取自 TDX `RealTimeNearStop`（`source` 仍為 `tdx`）：車在站上就列在該站，已離站則列在下一站；該站的 `etas[].plate` 仍為 `null`
- `etas`：本站所有有效預估到站清單，每筆包含：
  - `plate`：車牌（若有）
  - `eta`：預估到站秒數
  - `is_arriving`：是否標記為即將進站
  - `source`：同上，`tdx` 或 `backfill_buses`
  - `estimated`：是否為由車輛位置回推合成的到站時間，而非 TDX 直接提供

車輛位置查詢：

```bash
curl http://127.0.0.1:8000/api/v1/routes/TPE307/realtime/buses
```

```json
[
  {
    "id": "ABC-1234",
    "direction": 0,
    "lat": 25.0478,
    "lon": 121.5319,
    "speed": 32,
    "azimuth": 120,
    "status": 0,
    "time": 1712654400
  }
]
```

所有 API 回傳的時間戳皆為 Unix timestamp（秒）。

即時路線快取的備援壽命上限為 90 秒；更新失敗或 `304` 只會延後下次嘗試，不會重設觀測時間或備援壽命。超過上限後單路線查詢回報上游失敗，批次查詢保留其他成功的路線。成功取得的回應中，來源時間超過 90 秒的站牌仍保留最後一次的 ETA／車輛資訊，僅在快照層級標記 `stale`。車輛位置來源失敗時，仍提供此次成功取得的到站資料。

路線詳情可使用 `GET /api/v1/routes/{routeid}/realtime?prefer_cached=true`：當伺服器快取超過一般 TTL，但 ETA 的來源時間與快照都仍在 90 秒內時，先回傳標記 `stale: true` 的原始快照，並在背景合併同城市的更新。首次查詢若 TDX 已提供來源時間有效的 ETA，會先回傳 `partial: true` 的 ETA 快照，同一筆刷新繼續取得車輛位置、回補與寫入行車時間；後續查詢取得完整快照。沒有可用原生 ETA 時，會等車輛位置及必要備援（例如新北公車）完成。回傳舊快照不會重設 `eta_reference_at`、`updated_at` 或 90 秒備援壽命；未帶參數的舊客戶端維持原有行為。

`REALTIME_REQUEST_BUDGET_SECONDS` 限制各階段的上游等待與重試；同步 HTTP 讀取仍受底層網路 timeout 行為影響，因此不是整個 API 回應的硬性 SLA。背景靜態同步沿用原有長時間重試設定。

### 公車預估準確度回應格式

```bash
curl http://127.0.0.1:8000/api/v1/routes/TXG300/eta-accuracy
```

```json
{
  "routeid": "TXG300",
  "generated_at": 1795611231,
  "window_days": 30,
  "paths": [
    {
      "pathid": 1,
      "arrivals": 412,
      "bands": [
        {"min_seconds": 60, "max_seconds": 180, "arrivals": 120, "p10": -62, "p50": -29, "p90": 18}
      ]
    }
  ]
}
```

- `pathid` 跟 `/realtime` 的方向相同；`arrivals` 是這個方向有多少次到站。
- 每個 band 是「顯示 `[min_seconds, max_seconds)` 秒」時的預估，`arrivals` 是其中幾次到站，`p10`／`p50`／`p90` 是誤差（秒，實際到站減預估到站，正值代表比顯示的晚）的第 10、50、90 百分位。誤差以 10 秒一格累計，百分位最多差 5 秒。
- 以整天計算，實際涵蓋 `window_days` 到多一天。
- 收集中但資料還不夠時回 `200`，`paths` 為空陣列。伺服器沒開 ETA 觀測、路線所在縣市不在 `ETA_OBSERVATIONS_CITIES`、或路線不存在時回 `404`。讀不到資料庫時回 `503`。
- 同一個 worker 對同一條路線的結果會沿用 10 分鐘。App 端顯示規則（區間少於 30 次到站顯示「紀錄不足」等）在 App 決定，伺服器照實回報。

## 身份驗證與 OAuth 設定

此服務支援 Discord、Google 與 Apple 登入，沒有帳號密碼登入機制。

### Discord OAuth App

在 [Discord Developer Portal](https://discord.com/developers/applications) 建立應用程式，並新增以下 Redirect：

```text
https://bus.avianjay.sbs/api/v1/auth/discord-callback
```

主機需與 `AUTH_PUBLIC_BASE_URL` 一致。所需 scope：

```text
identify email
```

### Google OAuth Clients

建立一個 **Web** OAuth client 供 API 伺服器使用，並新增以下 Authorized redirect URI：

```text
https://bus.avianjay.sbs/api/v1/auth/google-callback
```

主機需與 `AUTH_PUBLIC_BASE_URL` 一致。所需 scope：

```text
openid email profile
```

Web client 的 ID／Secret 對應到 `GOOGLE_OAUTH_CLIENT_ID`／`GOOGLE_OAUTH_CLIENT_SECRET`；Web client ID 也可以傳給 Flutter App 作為 `YABUS_GOOGLE_WEB_CLIENT_ID`（`serverClientId`），但 Secret 絕對不能放進 App。不需要把 `yabus://auth-callback` 加入 Google Cloud——Google 只需要上述 API callback，App 端的最終導向由 API 伺服器在交換完授權碼後處理。

若要支援 Android 原生 Google Sign-In，額外建立一個 Android OAuth client：

```text
Package name: tw.avianjay.taiwanbus.flutter
SHA-1:        debug／release 簽章憑證指紋
```

若要支援 iOS 原生 Sign-In，額外建立一個 iOS OAuth client：

```text
Bundle ID: tw.avianjay.taiwanbus.flutter
```

再把 Google Cloud（或 `GoogleService-Info.plist`）提供的 iOS reversed client ID 加入 `ios/YABus/Info.plist` 的 `CFBundleURLTypes`，並保留原有的 `yabus` URL scheme：

```xml
<dict>
  <key>CFBundleTypeRole</key>
  <string>Editor</string>
  <key>CFBundleURLSchemes</key>
  <array>
    <string>com.googleusercontent.apps.your-ios-reversed-client-id</string>
  </array>
</dict>
```

Android／iOS 的 OAuth client 不需要設定 Authorized redirect URI。Android client ID 也不需要寫進 Dart 程式碼，Google Cloud 會依 package name 與 SHA 指紋自動比對。

### Sign in with Apple

**網頁版**（`/auth`、`/account`、Flutter Web、MCP 授權頁）：

1. 在 Apple Developer 的 Identifiers 新增或選擇 **Services ID**，啟用 Sign in with Apple，關聯現有 iOS App 的 Primary App ID，讓同一個 Apple 帳號沿用既有身分。
2. 在 Website URLs 註冊 `bus.avianjay.sbs` 和 `busapp.avianjay.sbs`，Return URL 填入 `https://bus.avianjay.sbs/api/v1/auth/apple-callback`。自架時改用 `AUTH_PUBLIC_BASE_URL` 的 HTTPS 網域；開始登入及接收回呼必須使用同一主機。這不是下方的通知端點，也不是 Flutter 的最終返回頁。
3. 後端設定 `APPLE_SIGN_IN_SERVICES_ID`、`APPLE_TEAM_ID`、`APPLE_SIGN_IN_KEY_ID` 及 `.p8` 金鑰。Services ID 不要加入原生 `APPLE_SIGN_IN_CLIENT_IDS`。Flutter Web 另需在 `CORS_ORIGINS` 明列 `https://busapp.avianjay.sbs`，只有 Apple 連結起點允許此來源攜帶 Cookie。
4. 更新依賴並先部署後端；啟動時自動升級舊的 OAuth state 資料表。確認 `GET /api/v1/auth/apple-web-config` 回傳 `{"enabled":true}`，再部署 Flutter Web。此旗標只檢查設定是否齊全，不代表 Apple 已接受網域或金鑰。請分別在帳號頁與 Flutter Web 完成實際登入測試。

Apple 透過跨站表單 POST 回傳授權碼，代理須保留 `Cookie`／`Set-Cookie`、允許此路徑接收表單，且不要記錄表單內容。伺服器核對瀏覽器、一次性 state，換取並驗證符合 Services ID 與 nonce 的 ID token，再以 303 回到原頁面。

**原生 iOS**：

App Store 版的 iOS App 提供 Sign in with Apple。App 以原生介面取得 identity token 後呼叫 `POST /api/v1/auth/apple-native`（登入）或 `POST /api/v1/auth/link/apple`（連結到目前帳號），伺服器以 Apple 公鑰驗證 token 與 nonce。

只驗證原生登入不需要金鑰。若設定了 `APPLE_TEAM_ID`、`APPLE_SIGN_IN_KEY_ID` 與 .p8 金鑰，伺服器會用授權碼換取 refresh token，並在帳號刪除時向 Apple 撤銷。金鑰絕對不能放進 repo。

在 Apple Developer 的 App ID → Sign in with Apple → Configure，將 Server-to-Server Notification Endpoint 設為：

```text
https://bus.avianjay.sbs/api/v1/auth/apple-notifications
```

使用者在 iPhone 設定中停止讓 App 使用 Apple ID（`consent-revoked`）時，該帳號所有裝置會被登出，但 Apple ID 仍保持連結；刪除 Apple ID（`account-delete`）時會移除這個登入方式，若帳號已沒有其他登入方式則整個帳號一併刪除。

### 刪除帳號

`DELETE /api/v1/auth/account` 會刪除目前登入的帳號與所有屬於它的資料（同步資料、意見回饋、裝置、AI 授權與操作確認紀錄、Discord Bot 連結與待送事件、到站提醒、遠端乘車要求及路線推送等）。App 的帳號頁面與網頁版 `/account` 都有刪除按鈕。

### Redirect 白名單

API 伺服器只接受導向以下位址：

```text
yabus://...
https://busapp.avianjay.sbs/...
```

登入成功／失敗的資料會放在 URL 的 fragment 中，例如：

```text
yabus://auth-callback#token=...&account_id=...&device_id=...&role=user
```

使用 fragment 是為了避免 token 以一般 query string 的形式被送到 Web callback 伺服器。

### Token 與速率限制

Token 格式：

```text
base64(snowflake).base64(timestamp).random_secret
```

伺服器只保存 `sha256(token)`，不會保存原始 token。每個裝置只有一個有效 token；同一裝置重新登入會撤銷該裝置先前的 token。

一般 API 共用全域速率限制，非個別端點各自計算：

```text
已登入：每帳號 ID 每 60 秒最多 60 次請求
未登入：每個用戶端 IP 每 60 秒最多 60 次請求
```

超過限制會回傳 `429`，並附上 `Retry-After` 標頭。

[Discord Bot](DISCORD_BOT.md) 通過服務認證後，帳號操作與連結請求按 Discord 使用者計算；
事件租用與 ACK 各有獨立服務額度（各 60 次／60 秒）。

全公車地圖 `/api/v1/cities/{city}/buses` 每 15 秒左右輪詢一次，
若計入全域額度會吃掉其他功能的配額，因此它有自己的 `city-buses` 額度
（預設每 60 秒 30 次，`CITY_BUSES_RATE_LIMIT_REQUESTS` 可調），不佔用上面的 60 次。

### 全公車地圖設定

一個城市的即時車位只會向 TDX 抓一次並快取，所有客戶端共用同一份快照，
上游負載由 TTL 決定而不是由開著地圖的人數決定。

| 環境變數 | 預設 | 說明 |
| --- | --- | --- |
| `CITY_BUSES_CACHE_TTL` | `15` | 每個城市的快照保鮮秒數（多 worker 部署請乘上 worker 數）|
| `CITY_BUSES_STALE_MAX_SECONDS` | `120` | 上游失敗後還願意續供舊快照的上限，超過就回 502 讓客戶端退避 |
| `CITY_BUSES_PAGE_SIZE` | `1000` | 未過濾查詢的 `$top`（實測台北 777、新北 633、台中 328 筆一頁可拿完）|
| `CITY_BUSES_RATE_LIMIT_REQUESTS` | `30` | 地圖專屬額度，每 60 秒 |

日誌中值得警戒的兩行：`city buses page cap detected`（TDX 悄悄截斷分頁）與
`city buses item count dropped sharply`（車輛數異常腰斬）。

### 角色與權限

角色儲存於 `accounts.role`，可為：

```text
admin
mod
user
```

新帳號預設為 `user`。已有管理員後，可透過管理後台（`/admin/user_manage`）或 `PATCH /api/v1/admin/users/{account_id}` 升級其他帳號；但**建立第一個管理員**仍須直接在 SQLite 操作：

```sql
UPDATE accounts SET role = 'admin', updated_at = strftime('%s', 'now')
WHERE id = 123;
```

### Flutter App 端設定

App 端**不需要** Discord 或 Google 的 client secret，請勿把 secret 放進 Flutter。公開的 Google client ID 可以放在 App 內供原生 Android／iOS Google Sign-In 使用。

正式環境的預設值已經寫死在 App 中：

```text
YABUS_API_BASE_URL=https://bus.avianjay.sbs
YABUS_APP_AUTH_REDIRECT_URI=yabus://auth-callback
YABUS_WEB_AUTH_REDIRECT_URI=https://busapp.avianjay.sbs/
```

Build 時可覆寫：

```bash
flutter build windows --dart-define=YABUS_API_BASE_URL=https://bus.avianjay.sbs
flutter build macos --dart-define=YABUS_API_BASE_URL=https://bus.avianjay.sbs
flutter build apk --dart-define=YABUS_API_BASE_URL=https://bus.avianjay.sbs
```

可選的 redirect 覆寫：

```bash
--dart-define=YABUS_APP_AUTH_REDIRECT_URI=yabus://auth-callback
--dart-define=YABUS_WEB_AUTH_REDIRECT_URI=https://busapp.avianjay.sbs/
```

Android／iOS 原生 Google Sign-In 用的 defines：

```bash
--dart-define=YABUS_GOOGLE_WEB_CLIENT_ID=web-client-id.apps.googleusercontent.com
--dart-define=YABUS_GOOGLE_IOS_CLIENT_ID=ios-client-id.apps.googleusercontent.com
```

`YABUS_GOOGLE_WEB_CLIENT_ID` 會作為 Google Sign-In 的 `serverClientId`；Android 不需要在 Dart 中設定 Android client ID（由 package name 與 SHA 指紋比對），iOS 則使用 `YABUS_GOOGLE_IOS_CLIENT_ID` 作為 App client ID。

各平台登入方式：

```text
Android: App 內原生 Google Sign-In
iOS:     App 內原生 Google Sign-In
Web:     瀏覽器 OAuth 流程
Desktop: 瀏覽器 OAuth 流程
Discord: 所有平台皆為瀏覽器 OAuth 流程
```

App 首次啟動時會產生一組 UUIDv4 裝置金鑰並存於本機持久化儲存；重新安裝 App 會視為新裝置。App 不會讀取 MAC 位址、序號或其他硬體指紋。

### 桌面應用程式 URL Scheme

macOS 與行動裝置的 URL scheme 已在 App 專案內設定完成。

Windows 封裝版會在 NSIS 安裝程式中註冊 `yabus://` protocol：

```text
HKCU\Software\Classes\yabus
```

Linux `.deb` 套件內含：

```text
MimeType=x-scheme-handler/yabus;
Exec=yabus %u
```

安裝後腳本會刷新桌面資料庫並嘗試設定為預設處理程式。AppImage 的 URL scheme 是否自動註冊視系統的桌面整合工具而定；若未自動整合，可改安裝 `.deb` 套件，或手動註冊內附的 `.desktop` 項目。

App 進程會以參數形式收到完整的 callback URL；Dart 進入點已會解析啟動參數中的 `yabus://auth-callback#...`。

在 Windows 上進行本機開發、尚未透過安裝程式安裝時，可手動註冊 debug 或 release 執行檔：

```powershell
reg add HKCU\Software\Classes\yabus /ve /d "URL:YABus Protocol" /f
reg add HKCU\Software\Classes\yabus /v "URL Protocol" /d "" /f
reg add HKCU\Software\Classes\yabus\shell\open\command /ve /d "\"D:\yetanotherbusapp\build\windows\x64\runner\Debug\YetAnotherBusApp.exe\" \"%1\"" /f
```

若測試的是 release build，記得改成對應的執行檔路徑。

### App 帳號頁面

App 的「設定」中有一個帳號頁面，可用來：

```text
使用 Discord 登入
使用 Google 登入
使用 Apple 登入（網頁版及 App Store 版 iOS）
將 Discord、Google 或 Apple 連結到目前的裝置帳號
重新整理已連結的登入方式狀態
只登出目前這台裝置
永久刪除帳號
```

## 資料同步與版本控制

- TDX 身份驗證採用 `client_credentials`；access token 會快取在記憶體中，接近到期前才重新取得
- 靜態資料同步使用 TDX 的 `Last-Modified`／`If-Modified-Since` 做條件式請求；同步狀態記錄在 `tdx_fetch_state`
- `--force` 會停用 `If-Modified-Since`，並強制該次同步的資料庫版本遞增
- 若一個城市的三項靜態資源（`Route`、`StopOfRoute`、`Shape`）皆回傳 `304`，該城市會被跳過
- 靜態同步以「路線」為單位做原子性替換
- 伺服器啟動時**不會**自動執行靜態同步，但會在**每週一凌晨 04:00（伺服器本機時間）**自動執行一次
- 資料庫版本記錄在 `database_versions`，並附帶內容雜湊；版本從 `1` 開始，只有在追蹤的資料表內容變動時才遞增
- 支援查詢版本的名稱：`main`、`download`，以及各城市名稱（如 `Taichung`）
- 即時資料快取在伺服器記憶體中；同一城市內的即時查詢會依 `REALTIME_TRACK_TTL` 批次成一次 TDX `$filter` 查詢，涵蓋該城市當下所有被追蹤的路線（但只回傳被請求的那條路線，其餘路線的快取會一併更新）
- 即時批次抓取的狀態同樣存於 `tdx_fetch_state`，key 為 `realtime_eta:{city}:...` 與 `realtime_buses:{city}:...`
- 新北市（NewTaipei）的公車即時資料除了 TDX 外，也會輔以新北市政府開放資料平台作為補充來源

## 記錄與監控

- Runtime 日誌寫入 `./logs/app.log`，每日輪替，超過 7 天自動清除
- 日誌內容包含本機時間、等級與 logger 名稱
- API 請求分析由背景執行緒批次寫入 `app.db` 的 `request_analytics`，不在事件迴圈內等待 SQLite。佇列上限 2,048 筆、每批最多 64 筆、正常約 250 ms 刷寫；滿載或資料庫故障時採 best-effort 並記錄丟棄數量。關機最多等待 6 秒收尾。
- App 端會傳送 `YABus/version-commitHash (Platform)` 格式的 User-Agent，會與一般瀏覽器 User-Agent 分開解析
- `GET /api/v1/admin/analytics` 提供彙總後的請求分析（僅限 admin）
- `GET /admin/analytics` 提供對應的視覺化儀表板頁面

## 測試

專案內含大量以 `TestClient` 撰寫的測試檔（`test_*.py`）。測試相依套件（例如 `pytest`）未列在 `requirements.txt` 中，需另外安裝：

```bash
pip install pytest httpx
python -m pytest --ignore=test_tdx_metro.py --ignore=test_tdx_tra_station_of_line.py
```

`test_tdx_metro.py`、`test_tdx_tra_station_of_line.py` 是需真實憑證的手動探測腳本；上述指令執行其餘離線回歸套件。

## 隱私權與服務條款

服務的隱私權政策與服務條款分別在 [PRIVACY.md](PRIVACY.md) 與 [TERMS.md](TERMS.md)，部署後也可透過 `GET /privacy-policy` 與 `GET /terms-of-service` 存取對應頁面。

## Acknowledgements

- TDX 運輸資料流通服務
- 新北市政府資料開放平台
- FastAPI
- Discord、Google、Apple（OAuth 提供者）
- Apple Push Notification service、Firebase Cloud Messaging
