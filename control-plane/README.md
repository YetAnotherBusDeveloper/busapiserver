# YABus Control Plane · 操作與復原手冊

**預設不部署。** 合併只交付程式。啟用以下正式資源、修改既有 startup 或資料目錄前，先取得變更核准；先在隔離的測試帳號與空白節點演練。範例主機名、ID、角色與金鑰參照均非正式資訊。

## 邊界與資料流

```text
管理員 ── Access (MFA) ── admin.avianjay.sbs ── Worker + private assets
BusAPI /admin/deployments ── Access (viewer) ──── /api/view │
                                           D1 jobs / events / audit / probes
                        Cron ── 每分鐘監測節點、對帳、發派 ──┘
                        ↓ GitHub REST workflow_dispatch (main)
Actions yabus-production ── Access (engine) + HMAC ── /api/engine
     ├─ Pterodactyl Client API ── launcher ── supervisor → API + connector
     └─ Calagopus Client API ──── launcher ── supervisor → API + connector
                                              ↓ 公開共用 tunnel
                                             bus.avianjay.sbs
```

- `src/index.ts` 只有短請求、Cron 與靜態資產；D1 是唯一權威，沒有記憶體 lease、`app.db`、瀏覽器 keepalive、BusAPI primary 或共用 tunnel 依賴。即使節點全黑仍可登入、檢視最後探測、排程、發出 start；滾動變更依設計會在缺少安全基線時拒絕。Actions 或 GitHub 中斷時狀態保留，不把未知當成功。
- `migrations/0001_control.sql`：`seq` FIFO，條件 `UPDATE ... RETURNING` 和唯一常數 partial index 在同一 D1 primary 序列化所有變更。D1 batch 原子寫入管理設定與稽核，trigger 記錄狀態／探測異常轉換。這個規模不需要額外 Durable Object、KV、Queues、第二份協調狀態或 Actions concurrency。不要啟用無一致性保證的讀取副本。無排程時最多等一個 tick；結束後下個 tick 才派下一筆。
- UI 每次操作送 UUID 和確認旗標，伺服器驗證身分、Origin、JSON、綁定 session 的 CSRF 及參數。重送相同 key 取得原 deployment ID，同時待處理的相同 plan 只准一筆。Node ID、端點、角色、provider、secret ref 只允許受控 inventory。後台只能改顯示名稱與 Canary 優先序，**不提供**任意網址、腳本、憑證或線上切換 primary。
- `queued → dispatching → running → success | failed | attention`。派送前就取鎖；只 POST 一次。固定 repository、`main` 與 workflow，`run-name` 精確對應 UUID。使用 REST 2026-03-10 回傳的 run ID；回應遺失則按 workflow、branch、event、名稱找回，或由已簽署的 claim 綁定。15 分鐘仍找不到且尚未 claim 的列標記失敗，遲到的 run 無法取得 lease。已知 run 不按時間釋放；人工 dispatch 不帶 ID 只會入列，**真正的第二次 run** 也必須一次性 claim 且不可用 Re-run。無任何自動 cancel。
- 回報是 Access 限定的 POST，而非公開 webhook。每次以獨立 HMAC-SHA256 簽 `timestamp + LF + UUID + LF + method + LF + path + LF + 原始 body`，允差 120 秒，D1 去重 300 秒；viewer 的 GET body 為空。Worker 只接收列舉事件、節點及 SHA，GitHub run metadata 二次驗證。即使回報完成也等 GitHub 顯示 completed 才放鎖；已 claim 卻中斷、回滾不確定或狀態矛盾一律進 `attention`。不要盲目重送。
- `/admin` 及 `/admin/deployments` 使用既有登入與 admin role，replica 照舊轉送 primary，只有讀取該頁才會查 Worker，5 秒上限；不把 BusAPI token 交給 Worker。應用程式、帳戶、公告、分析及回饋維持原位。切至獨立 UI 必須重新經 Access。

## 初始化（需另行批准）

1. 在 Cloudflare Zero Trust 先建立 **三個** self-hosted Access applications。`admin.avianjay.sbs` 全站只 Allow 指定管理員、啟用 MFA；更精確的 `/api/engine`、`/api/view` 分別只設 Service Auth，各使用獨立 service token，不要 Bypass 或共用 audience。三個 AUD 與 `https://<team>.cloudflareaccess.com`（無尾斜線）填進 `wrangler.jsonc`。Worker 強制 exact hostname、HTTPS、JWT RS256/JWKS、issuer、audience、exp/iat 及管理員 allowlist；`workers_dev=false`、`preview_urls=false`、`assets.run_worker_first=true`。不可用會跳過驗證的備用網域。為 `/api/*`、節點探測關閉一切快取與內容改寫，設邊緣 rate limits，不記錄 header、cookie、body 或完整錯誤。
2. 在 Cloudflare 新增 D1 `yabus-control`，填入真正的 database ID，於此目錄 `npm ci`；確認帳號與 zone 無誤後才可 `npx wrangler d1 migrations apply DB --remote`。**不是** BusAPI DB。預先設定 Secrets，確認路由與 Access 後再 `npx wrangler deploy`。自訂網域由 Workers Custom Domain 建立 DNS/TLS；先確認 `admin` 沒有衝突 A/AAAA/CNAME，不覆蓋既有記錄、不把它指向共用 tunnel。檢查 Access 能否將 service-token 驗證後的 JWT 傳給 Worker。管理員 UI 手動刷新、60 秒 Cron 及 Actions 回報都要驗證。若需撤回，先停新請求、等在途 run 與 trial 結束，再回上一個 Worker，切勿回復舊 D1 使已執行命令復活。
3. GitHub 保護 `main`，要求審查工作流程、`deployment/`、依賴與遷移，禁止 force-push；建立 `yabus-production` Environment，只允許 main、限制誰能核准，必要時加 required reviewers。**所有下列 Actions Secrets 使用環境級**，不給 pull_request、fork 或其他分支。存 repo Actions 變數 `YABUS_OPERATORS`（GitHub login 的 JSON array，預設空）；`YABUS_AUTO_DEPLOY` 不設或 `false`。只有明確設成 `true` 才在本 repo main push 的 Control Plane CI 全部成功後排入該 SHA，不接受 PR artifact。新的 workflow 必須已在預設分支才能 dispatch。
4. `NODES_JSON` 參照 [nodes.example.json](nodes.example.json)，兩處以**同一份** UTF-8 單行 JSON 設定，trim 後雜湊需相同。1–16 個節點，正好一個 primary；順序為 replica 優先、priority 小者先、ID 打破平手，最後 primary。不要從主機商名稱推論角色。`id` 必須等於 `SERVER_NODE_ID`，`role` 等於 `SERVER_ROLE`；`panel` 及唯一的 `origin` 限信任的專用 HTTPS 公開 DNS origin，不含 path、port、redirect、private IP 或共用 `bus`。上線前確認 DNS 控制權、TLS 及解析，避免可由第三人變更的名稱。`timeout` 是 readiness 秒數 (30–600)。增加節點先完成 bootstrap，再在佇列清空時同步更新兩處 inventory；移除反向做，ID 不可重用。新 provider 實作 `deployment/engine/providers.py` 的介面、註冊 `PROVIDERS` 並同步擴充 Worker 驗證、連結及契約測試。
5. 各節點另備只送到該節點的 HTTPS health origin，僅開 `/health/ready` 與 `/health/deployment`，後者另外驗 `X-Control-Probe`。例如獨立、常駐且不隨公共 connector 關閉的專用 ingress；不能經 Load Balancer、共用 bus、或僅靠正被撤下的 connector。`PRIMARY_SERVER_URL` 仍走既有獨立主節點入口。健康判斷包括角色、ID、程序啟動時 SHA、ready、實際 supervisor 狀態、replica 最近成功聯絡 primary、sync 無錯和相同 generation。UI 顯示 cgroup v2 的 CPU 取樣、RAM 與所在檔案系統磁碟用量（非 Panel 配額；缺值顯示 —），Panel 資源與電源狀態另由 Actions 查詢。Tunnel 指 supervisor 回報 connector 程序運行，不等於 Cloudflare 邊緣送達證明。

### 憑證與資源清單

隨機 HMAC/probe 值至少 32 bytes 熵，獨立產生，直接使用 dashboard 或互動 `wrangler secret put NAME`；勿放命令列、截圖、repo、前端、Run inputs 或 debug log。不得將 Panel key 放在 BusAPI 或 Worker。

|位置|名稱 / 用途|
|---|---|
|Worker Secrets|`GITHUB_TOKEN` 固定 repo fine-grained token，Actions read/write（派送／查 run）、Contents read（ref/release/compare）、Metadata read；設定期限與輪替。`ADMINS` 逗號分隔允許的 email；`CSRF_KEY`、`ACTIONS_SIGNING_KEY`、`VIEW_KEY`、`PROBE_KEY`、`NODES_JSON`。|
|GitHub Environment Secrets|`NODES_JSON`、`PROBE_KEY`、`ACTIONS_SIGNING_KEY` 同上；`CONTROL_ENGINE_ID`、`CONTROL_ENGINE_SECRET` 是 engine Access token；`PANEL_KEYS` 為每個 `secret` 參照指向 `{panel,launcher}` 的 JSON map，例如 `{"CX":{"panel":"<CX Client key>","launcher":"<CX signing key>"},"NH":{"panel":"<NH Client key>","launcher":"<NH signing key>"}}`。不同節點不同權限／key。|
|Panel 容器環境|`LAUNCHER_KEY` 對應該節點的 `launcher`，由 launcher 取走、不傳給子程序；不是 Panel key。勿透過 Startup 參數展開。|
|BusAPI 共用資料夾內既有配置|`CONTROL_PROBE_KEY` 同 `PROBE_KEY`；只有 primary 的後台需要 `CONTROL_VIEW_KEY` 同 `VIEW_KEY`，`CONTROL_VIEW_ID`、`CONTROL_VIEW_SECRET` 為 viewer Access token。保留既有 TDX/OAuth/cluster 等設定。|

Panel 使用受限 Client 帳號，只開本機資源讀取、`control.start/stop/restart`、files read/content/write/create，能限制目錄時只允許 `/deployment/state` 交接檔；禁止 console、application 管理權。Panel file write 本身是高權限能力，與主機管理員同等信任，不能以同一 Linux UID 作為強隔離邊界。Access token 於到期前更換；輪替簽章或 inventory 前先等佇列清空。

### Panel 契約（上線前用非正式帳號重驗主機商版本）

|Client API `/api/client/servers/{server}`|Pterodactyl v1.15.3|Calagopus release-1.2.11|
|---|---|---|
|識別 / 認證|8 位 hex identifier，Bearer|完整 UUID，Bearer|
|GET `/resources`|`attributes.current_state`、`attributes.resources`|`resources.state`、`resources`|
|POST `/power`|`signal`|`action`，不用相容 alias|
|POST `/files/write?file=…` / GET `/files/contents?file=…`|raw text，成功可無 body|raw text，受 file manager size 上限限制，成功可 JSON|

僅上傳 192 KiB 分段的 base64 與固定 JSON 信箱，無 shell、無下載 URL、無 redirect、無變數檔案路徑，Panel 上限至少 256 KiB。官方來源：[Pterodactyl OpenAPI](https://github.com/pterodactyl/documentation/blob/master/openapi.json)、[routes](https://github.com/pterodactyl/panel/blob/v1.15.3/routes/api-client.php)、[Stats](https://github.com/pterodactyl/panel/blob/v1.15.3/app/Transformers/Api/Client/StatsTransformer.php)、[Calagopus API 文件與路由](https://github.com/calagopus/website/blob/main/web/docs/panel/extensions/concepts/routing.md)、[官方 utoipa OpenAPI 定義與 handler](https://github.com/calagopus/panel/tree/release-1.2.11/backend/src/routes/api/client/servers/_server_)、[Wings resource schema](https://github.com/calagopus/panel/blob/release-1.2.11/api-clients/wings-api/src/lib.rs)。

## 首次移轉 / 維護時段

1. 在隔離環境驗證 Linux x86_64、Python 3.13 + venv/ensurepip、glibc、PyPI HTTPS、Panel TTL/grace、SIGTERM、容器持久化、已驗證的 `cloudflared` binary（`CLOUDFLARED_PATH` 絕對路徑）與磁碟配額。停用 egg 的 auto-update、git pull、自動安裝及另一個 watchdog；Launcher 必須為前景 PID，不可額外起 uvicorn。Launcher 只依賴標準庫。managed 版停用內建 pycloudflared，避免可變的 git 依賴；只用現有 supervisor。
2. 在可信任乾淨 checkout 取已合併並通過 CI 的 `main` SHA，離線產生 `git archive --format=tar.gz --output=bootstrap.gz <FULL_SHA> app TERMS.md PRIVACY.md deployment/compat.json deployment/runtime.lock`，以 `sha256sum bootstrap.gz` 或 PowerShell `Get-FileHash` 確認完整性；從同一 SHA 上傳 `deployment/launcher/{agent,release}.py` 與 `deployment/bootstrap.gz`。不得使用 GitHub 自動 source zip 或未追蹤檔案。Launcher 更新也需要獨立維護時段，滾動包不能替換它。
3. 先盤點每個實際 DB、路徑、角色、static 同步和設定，保留原程式與啟動命令。先 replica、最後 primary；兩端版本無法並存就改為維護時段。先備份並驗證 SQLite（`sqlite3.Connection.backup`／SQLite `.backup`，不是熱複製主檔）及整個持久化目錄，保留離機可回復副本。先停舊 supervisor，確認 connector、API、scheduler、寫入者全停，再以 Panel 檔管在**同一持久卷**移動完整資料集、相關 WAL/SHM/guard 等至下列路徑，不得遺漏隱藏檔、OAuth/推播檔、原本自訂路徑或把 primary app.db 配給 replica。

```text
/home/container/
  deployment/launcher/     # 穩定程式
  deployment/releases/<SHA>/{app,.venv,deployment}
  deployment/state/{active.json,reply.json,supervisor.json,backups/<id>/}
  shared/.env              # 每台各自管理，不隨 release 替換
  shared/{app.db,bus.db,eta_observations.db,downloads/,logs/,cluster/}
  shared/cluster/{snapshots/,generations/,analytics-spool.db}
```

`shared` 就是資料根目錄，launcher 固定此處的 DB/ETA/download/cluster，**蓋過舊路徑**，其餘相對設定如外部 credentials 應改為 shared 下絕對路徑。primary 必須已有 app.db、bus.db；replica 必須已有可用 generation。全新空機先按根目錄 README 的普通叢集程序完成初始化、同步、正常停機後才移轉。舊版首次遷移 `app.db` 的一次性資料搬移與重建表須先於副本演練、確認帳戶筆數、外鍵與 integrity，禁止藉 rolling 自動處理。

4. 依 `SERVER_NODE_ID`、`SERVER_ROLE` 代入實際值；使用 Panel 既有可選擇 Python/入口的 egg，若啟動欄只接受程式名就請供應方設定同等 argv（無需 shell）。CX Pterodactyl Startup 與 NH Calagopus Startup 分別為：

```text
python3.13 deployment/launcher/agent.py --node <CX_ID> --role <CX_ROLE> --bootstrap <SHA> <SHA256>
python3.13 deployment/launcher/agent.py --node <NH_ID> --role <NH_ROLE> --bootstrap <SHA> <SHA256>
```

初次成功後去掉 `--bootstrap <SHA> <SHA256>`，核對 journal、專屬探測、guest mode、帳戶與 Tunnel 後再處理下一台。不要在 journal 遺失時盲目 bootstrap。避免復用舊 automation 的 startup、外部 tunnel daemon 或從 main checkout 資料目錄執行測試。

## 平時操作

- 先在 Overview 核對 primary、各節點檢查時間與 SHA。Nodes 管理設定、啟停、開啟 Panel、依節點檢視歷史。部署中心先跑 Dry Run（只核對 Panel、健康、來源、角色、同步與相容性；不寫節點，也不保證磁碟、套件下載或備份成功）。選全部或子集、`main`、完整 40 碼小寫 SHA、或已發行 tag；Release 解析至 SHA，必須在 main 歷史中。檢查確認視窗再送出。若只更新 primary，需先手動驗證 canary。全叢集無備援不應安排無中斷更新。
- Runner 用受保護的工作流 SHA 進行 `git merge-base --is-ancestor`，從 Git object 打包 `app`、`TERMS.md`、`PRIVACY.md`、compat、lock，不執行目標版本的 Actions／腳本。MAC 綁定節點、角色、部署 ID、遞增 serial、120 秒時戳與 SHA-256。Launcher 以 parent-death SIGTERM 加上 supervisor、API、connector 共同繼承的核心檔案鎖隔開前後兩棵程序樹（90 秒內未清空即拒絕啟動），另有 launcher 排他鎖、拒重播、白名單解包、hash 驗證、隔離 venv 安裝 `--only-binary --require-hashes`，全部 staging 成功後才逐台撤流。`deployment/runtime.in` 與普通 requirements（去掉僅供 embedded tunnel 的 git 依賴）保持一致，調整後在 repo 根目錄用 `uv pip compile deployment/runtime.in --no-header --only-binary :all: --generate-hashes --python-version 3.13 --python-platform x86_64-manylinux_2_28 -o deployment/runtime.lock` 更新，審核後執行 Linux smoke。
- 變更前檢查備份容量（所有 shared DB + WAL 的 115% 加安裝 1 GiB 餘量；另核對 Panel 配額）。每台獨立 SIGTERM supervisor，等 `stopped` 且 connector 與 API 都結束，對各 SQLite Online Backup、`quick_check`、完成標記。active 指標、pending、previous、good、serial 在**同一個** `active.json` fsync + rename，不依賴 symlink。新候選先不加入 tunnel，Actions 檢查所有節點與專用端點，允許 expose 後再驗 connector 和叢集，確認才更新 LKG。primary 中斷期間保留 replica 公開資料與 guest mode，絕不升主。正常版本變更保留 current 與 previous，成功確認後清除其他 SHA 程式目錄；備份不自動刪，管理員定期離機驗證與輪替。
- `Retry` / `Redeploy` 建立新 ID 並使用原固定 SHA；手動回滾可選子集、全叢集、相容歷史 SHA、release 或 `lkg`（已健康時取各台 previous，實際 SHA 記於節點時間線；重試與重部署永遠沿用原逐節點 SHA，不再讀取移動的 previous；預檢未完成時須重建新請求）。觸發前確認各節點 previous 是否相同，若要統一請指定 SHA。錯誤處理只回滾故障節點一次，不動之前成功的節點。關閉瀏覽器不影響工作，詳細紀錄從部署 ID 與 GitHub run 連結追查。

## 故障復原與演練

|事故|處置|
|---|---|
|全站離線|直接用 Access 後台，不走 `/admin`。確認兩 Panel 獨立可達，先 Start 已確認角色的 primary，再逐台 replica；無 primary 時可先啟動有 generation 的 replica 提供 guest。設備啟動失敗則核對 Panel 狀態與啟動日誌，不重複發派。|
|GitHub 未回應或工作未啟動|核對 `main` workflow、token、Environment approval、Actions 額度與 D1 `dispatching`。不要手動再發同一 ID 或取消 in-flight。未綁定 run 才會在確認查無 run 後逾時；GitHub API 本身故障則等恢復。|
|中斷 / 節點回滾失敗|檢查該節點 `active.json` 的 current、good、pending、serial 與 supervisor 狀態。未確認 trial 在 timeout+150 秒、supervisor 意外退出或 launcher 重啟時回到 good；不碰使用者資料。若無法啟動，保持該節點撤流、停止佇列，人工檢查空間、權限、套件與備份，勿無限重啟。**只有**確認 GitHub 已終止、沒有待處理指令或 trial、無其他寫入者、修好節點並逐台驗健康後，才能在 attention 輸入完整 ID 解除。先核對剩餘佇列。|
|版本不相容|`deployment/compat.json` 與 `release.CONTRACT` 對 DB、MCP、快照、analytics、ETA 遷移檔逐一比對。保守拒絕變更；新遷移路徑必須列入 CONTRACT 或提升 schema/protocol。無 force 開關。先建立維護計畫、凍結寫入與排程、完整備份並在隔離副本跑 `init_db`、`init_app_db` 和必要 migration，檢查所有受影響資料、`integrity_check`/`foreign_key_check`，人工作出允許停機與復原決定後才以核准新版 launcher 和獨立 bootstrap 目錄切換。無法向後相容採 forward fix，**禁止**自行降 schema、直接換回舊 DB 或丟失新寫入。|
|D1／Access 異常|既有 BusAPI 繼續服務。查 AUD、JWKS、時鐘與授權、D1 用量。若需 D1 復原，先隔離 engine service token 和 Cron、核對所有 GitHub run 與本機 journal、輪替 callback key 並剔除過期指令，經雙人覆核才恢復發派。|

## 測試、限制與成本

- Worker：Node 24+，本目錄 `npm ci && npm run check && npm test && npm run build`。`npx wrangler d1 migrations apply DB --local` 只改 local。測試使用本地 D1、模擬 GitHub/探測、測試金鑰的 JWT，不設 dev auth bypass。`wrangler deploy --dry-run` 不連正式環境。
- 根目錄使用隔離 Python 3.13 安裝 requirements、pytest、playwright 和 Chromium。設 `RUN_CONTROL_BROWSER_TESTS=1 RUN_BUS_BROWSER_TESTS=1 RUN_MCP_BROWSER_TESTS=1`，`python -m pytest -q --ignore=test_tdx_metro.py --ignore=test_tdx_tra_station_of_line.py`；這兩個檔案是 import 時直接讀 TDX 的外部腳本，沒有 pytest cases。`python -m deployment.tests.linux_smoke` 只在乾淨 Linux checkout，測試 HEAD 封裝、解壓與隔離安裝。正式切換前另測非正式 CX/NH 帳戶權限、檔案限制、SIGTERM、密鑰輪替、拒絕錯誤身分、失聯、兩台全停、WAL 恢復及 rollback drill；本機模擬不是供應商驗收。
- Workers Free 以 100,000 requests/day、10 ms CPU、50 external subrequests/invocation 做容量規劃；Cron 每日 1,440 ticks，16 節點最多 23,040 筆探測 upsert/日（另有 index、nonce、audit）；D1 Free 每日 500 萬讀取列、10 萬寫入列、帳戶共 5 GB。前端可見時每 15 秒更新。監控 CPU、查詢列數和備份量，增加節點前分批探測／降低頻率；接近上限先升級或降頻，Free 用完可能中斷。保留歷史需定期匯出封存；勿把 D1 刪除當輪替。可能費用：Workers Paid、D1 超額／儲存、Access 席次、日誌／Tracing、DNS、Panel 容量／備份、GitHub Actions 分鐘與 artifact、出站流量，依帳戶方案確認。沒有要求 R2、DO 或長駐付費 Worker。
- 參考：[Workers 設定](https://developers.cloudflare.com/workers/wrangler/configuration/)、[靜態資產路由](https://developers.cloudflare.com/workers/static-assets/binding/)、[Cron](https://developers.cloudflare.com/workers/configuration/cron-triggers/)、[Access JWT](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/authorization-cookie/validating-json/)、[Service tokens](https://developers.cloudflare.com/cloudflare-one/access-controls/service-credentials/service-tokens/)、[Custom domains](https://developers.cloudflare.com/workers/configuration/routing/custom-domains/)、[Workers limits](https://developers.cloudflare.com/workers/platform/limits/)、[D1 計費](https://developers.cloudflare.com/d1/platform/pricing/)、[D1 batch](https://developers.cloudflare.com/d1/worker-api/d1-database/)、[Actions dispatch](https://docs.github.com/en/rest/actions/workflows)、[workflow runs](https://docs.github.com/en/rest/actions/workflow-runs)、[觸發事件](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows)。
