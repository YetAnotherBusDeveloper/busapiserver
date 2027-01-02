# YABus 推播部署與遷移

適用於 `busapiserver` 搭配 `yetanotherbusapp` 的 FlutterFire 17 版。正式操作前請先在測試專案、測試 Apple App ID 與隔離的 `app.db` 驗證，**不要用正式訂閱者試推**。App 的 Console、簽署與實機驗收見 [App 操作手冊](https://github.com/YetAnotherBusDeveloper/yetanotherbusapp/blob/main/docs/push.md)。

## 1. 設定範例（放入部署平台，不提交實值）

```ini
FCM_PROJECT_ID=yabus-111c1
FCM_SERVICE_ACCOUNT_JSON_PATH=/run/secrets/yabus-fcm-service-account.json
FCM_IOS_ENROLLMENT_ENABLED=false
LEGACY_APNS_ENABLED=true
APNS_TOPIC=tw.avianjay.taiwanbus.flutter
REMINDER_ENGINE_ENABLED=true
REMINDER_ENGINE_INTERVAL_SECONDS=30
TRIP_REQUEST_TTL_SECONDS=600
```

- 仍支援 `FCM_SERVICE_ACCOUNT_JSON`，與檔案路徑二擇一。只授權目標專案所需的 FCM 傳送權限，啟用 Firebase Cloud Messaging API（HTTP v1）。既有 `FCM_WEB_*`、VAPID 公鑰及 Bot 服務權杖雜湊不變。不要把服務帳號、Apple 私鑰、Bot 服務權杖交給 App 或打包進 Actions artifact。
- 舊 iOS 仍需 `APPLE_TEAM_ID`、`APPLE_SIGN_IN_KEY_ID`、`APPLE_SIGN_IN_PRIVATE_KEY` 或 `APPLE_SIGN_IN_PRIVATE_KEY_PATH`，以及支援 APNs 的既有金鑰。這是過渡期的直接 APNs；Firebase Console 建議上傳分開管理的 APNs 金鑰，**不是** App Store Connect 金鑰或 Apple 登入 OAuth client secret。
- 所有節點對外的專案、公開 Web 設定與功能旗標保持一致。`public-config` 是 public，不是健康檢查；`push/**` 的寫入、帳號、整合及公告均路由 primary。僅 app-data authority 啟動公告派送和提醒引擎。不要同時啟用兩個獨立的 primary。

## 2. 合約與資料流

| 操作 | 欄位及規則 |
| --- | --- |
| `POST /api/v1/push/fcm-token` | 舊路徑保留。新客戶端傳 `fid`、`platform`（`android`、`ios`、`web`）、`installation_key`（64 字元小寫 hex）、`enabled`（僅指公告）。iOS 另傳 `environment`（`sandbox`、`production`）、`apns_digest`（SHA-256 的小寫 hex；輸入為 APNs token 的小寫十六進位字串，UTF-8）。 |
| 舊 FCM | 舊客戶端繼續傳 `token`，不能同時有 `fid`；舊 Android、Web 可不提供安裝金鑰，僅限尚未升級的註冊。iOS 使用傳統 FCM token 時一樣須附安裝證明與 APNs 指紋。新 SDK **不能混用**兩套 API。 |
| `PUT /api/v1/account/devices/current/push` | 先完成安裝註冊，再帶裝置 Bearer、同一 `fid` 與 `installation_key`、`platform` 及 `capabilities`；不接受外部帳號、Discord 或裝置 ID。App 關閉公告但仍接收帳號推播時保留 `enabled=false` 的註冊。`capabilities.route_share: true` 表示這版 App 能開啟路線推送；舊伺服器會以 422 `invalid_capabilities` 拒絕未知鍵，新 App 遇到時會不帶此鍵重試。 |
| `DELETE /api/v1/account/devices/current/push` | 登出前只解除目前登入的帳號綁定。伺服器撤銷登入時也會清除綁定、取消仍待處理的行程。 |
| `DELETE /api/v1/push/fcm-token` | JSON body 傳 `installation_key`；可用 `account_only=true` 完成離線登出後的解除，或附 `fid` 限制只移除收到 unregistered 回呼的舊識別。兩種推播均關閉或權限撤回時移除整筆註冊。代理需轉送 DELETE body。 |
| `POST /api/v1/push/apns-token` | 僅舊版，接受原有 `token` 與 `environment`。停用相容層後回 410。 |

安裝金鑰不是帳號認證。原生端使用排除備份的隨機標記，Web 限同源儲存；伺服器只存金鑰摘要。已認領的識別碼不能被另一把金鑰覆寫，舊格式不能繞過；帳號綁定必須通過有效裝置登入、安裝與平台核對。識別碼不是可驗證的 Firebase 登入憑證：首次註冊採先認領，不能證明特定實體手機，已外洩且尚未認領的舊權杖無從追溯。保護 HTTPS、DB 與備份，代理、APM 和錯誤追蹤都不要記錄請求本文或認證標頭。

`app/push_payloads.py` 只負責內容與平台差異；`app/fcm.py` 供公告與帳號共用。依目標種類送至 HTTP v1 `message.fid` 或 `message.token`，不以長度猜測。每個程序共用有鎖的 OAuth 快取，提早兩分鐘換發；遇真正 OAuth 401 再刷新一次。暫時性 429、部分 5xx、連線逾時只在有效期限及等待上限內重試一次，尊重 Retry-After 並加隨機延遲；過長就不重試。讀取逾時無法知道是否已送達，不盲目重播。只有明確 `UNREGISTERED` 依當次 revision 清除，普通 404、參數或 APNs 憑證錯誤不清除。結果只保留計數與有限的安全錯誤碼。

- 公告發佈與工作入列同交易。worker 讀取當下公告內容、期限與目標；FCM 和舊 APNs 用同一讀取快照，避免遷移讀到兩筆。版本篩選使用可辨識的 App User-Agent；舊 APNs 沒有版本資料，無法對其實施精準版本限制。公告沒有期限時保留一天，FCM 最長四週。併發有上限；`/api/v1/announcements/all` 僅編輯者可見 `state`、`sent/failed/invalidated` 及各 provider 結果。
- 同一 `app.db` 以條件更新認領工作。重啟可繼續 `queued`；若傳送中崩潰可能停在 `running`，結果不明，**不自動重播**。先核對程序與紀錄再處理，不能假設所有收件人都沒收到。公開公告 API 不回傳推播統計。
- Discord 參考 [DISCORD_BOT.md](DISCORD_BOT.md)。行程寫入後才排程通知，推播失敗不抹掉要求，`pending` 可供已選擇前景詢問的手機拉取。提醒依伺服器 occurrence 去重；推播最長十分鐘，短 ETA 只保留到預估到站後 30 秒。`sent` ≠ delivered、opened 或 started。已交給供應商的訊息不可撤回。
- AI 用戶端（MCP，見 [MCP.md](MCP.md)）觸發的行程要求、提醒與路線推送走同一條管線與同一組檢查：送出前重新確認登入、推播綁定 revision、要求狀態，以及建立它的 MCP 授權仍有效（撤銷或過期則不送）。通知文字全由伺服器以驗證過的路線資料產生，AI 來源只加固定字樣「AI 助理傳來的…」，不含用戶端名稱或任何 AI 提供的文字、網址或 payload。

### 路線推送（`type=route_share`）

- 只送到宣告 `route_share: true` 的裝置（`devices/targets` 的 `can_receive_route_share`）。未宣告的舊版 App 會回 409 `device_needs_update`，不會收到一則點了沒反應的通知。
- `data`：`type=route_share`、`share_id`、`link`（App 內路線頁路徑 `/route/<provider>/<routeKey>?routeId&pathId&stopId`）、`expires_at`、`title`、`body`。不含 `announcement_id`、`request_id`，iOS 不設 `yabus_trip_request` category（沒有「檢視乘車要求」按鈕），`thread-id=route_share`；Android 沿用 `yabus_remote` 頻道；Web 以 `fcm_options.link` 開啟同一路徑。
- 點擊只開啟**僅檢視**的路線頁，不啟動乘車追蹤、定位或背景監控；App 以 `POST /api/v1/account/route-shares/{id}/opened` 回報點開（同一登入才可回報）。
- 有效 30 分鐘，同裝置折疊（collapse key `route-share-<device>`）；同路線、方向、站牌 2 分鐘內重送視為同一筆，不重複推播。狀態：`push_status`（`queued`→`sending`→`sent`｜`failed`｜`skipped:…`｜`cancelled`，`sent` 只代表 FCM 已接受）與 `status`（`pending`→`opened`，或 `cancelled`／`expired`）分開記錄。目標登入登出時未開啟的推送會取消。

## 3. 上線和回退

1. 先確認配對版本，維護窗口中用 SQLite 備份機制備份 **primary `app.db`**（不要只複製熱資料庫而漏掉 WAL）。在副本演練 `init_app_db`、重啟兩次、`PRAGMA foreign_key_check`。將本版本部署到 primary，再更新 replicas。避免不同版 primary 混跑。
2. 啟動自動取得 SQLite writer lock，交易內重建舊兩平台 CHECK、保留原 token 與時間，加入安裝/環境摘要、目標種類、偏好、revision；補舊 APNs 摘要索引、帳號唯一 token、有效登入及行程工作階段、撤銷 trigger 和 `announcement_push_jobs`。無法確定的重複或已失效帳號綁定不移植，開 App 後重新綁定。靜態路線資料庫不存這些識別。
   MCP 帳號工具版本另外自動新增 `route_shares` 表、行程與提醒的 `source_grant_id` 等欄位，以及 MCP 授權的 `scopes`、`scope_policy` 欄位；舊列以 NULL／`legacy` 保留原本意義（舊授權仍只有 `favorites:read`）。先部署 primary 與 replicas，再發佈宣告 `route_share` 的新版 App；server 回退時新版 App 會收到 422 並改以不含該鍵的能力重新註冊。
3. 保留 `LEGACY_APNS_ENABLED=true`，先測舊版 iOS、Android、Web 與 replica 轉送。Firebase Console 和 Apple 設定確認後，於隔離環境先設 `FCM_IOS_ENROLLMENT_ENABLED=true`，驗證 development、production 各一台；再開正式入口，最後才分批更新 App。沒有開啟時新 iOS 註冊回 503，既有 APNs 不變；既已遷移的安裝仍可更新。
4. 新 iOS 在同一交易內移除**精確環境＋摘要**對應的舊 APNs，寫入 FCM。失敗整筆回滾；回應遺失可重試。舊版重新註冊同一 APNs 對時反向切換、解除 FCM 帳號推播。安裝金鑰識別 FID 輪替；重裝而 APNs 不變可重新配對。兩者同時改變時無法證明同機，不能用帳號、IP 或名稱刪掉另一台裝置；依舊註冊失效回應清理。Android／Web 在同一登入裝置升級時移除可精確識別的舊 token；無關聯的匿名舊 token 也不能猜測配對。
5. **回退**：先暫停新版分發、將 `FCM_IOS_ENROLLMENT_ENABLED=false`，保留相容後端，修復 Firebase 或讓使用者回到舊版並重新開啟。不要把 `message.fid` 資料直接交給只懂 `message.token` 的舊後端。若必須回退資料庫，停寫、保存現況、回復配對的舊程式和備份，先評估所有帳號／撤銷狀態的資料差異，避免復活已撤銷的登入；不可直接覆蓋線上 DB。舊版無法收到 FID，必須重新註冊。

只檢視彙總，不匯出識別：

```sql
SELECT platform, target_kind, enabled, count(*) FROM announcement_push_tokens GROUP BY 1,2,3;
SELECT environment, count(*), max(last_seen_ms) FROM announcement_apns_tokens GROUP BY 1;
SELECT state, count(*), min(updated_at) FROM announcement_push_jobs GROUP BY 1;
SELECT platform, target_kind, count(*) FROM account_device_push GROUP BY 1,2;
```

## 4. 退場

舊 TestFlight build 全數過期或已禁止使用，且跨過回退期、至少 30 天沒有舊 APNs 註冊，先關 `LEGACY_APNS_ENABLED` 觀察兩個發佈週期。確認不需復原後，以新 migration 移除舊表、相容端點、摘要欄位與 `app/apns.py`，移除 App 上報摘要和舊點擊相容分支，檢查完其他用途再清 `APNS_TOPIC`、HTTP/2 相依。**保留 Apple 登入金鑰和 Firebase 正在用的 APNs 金鑰**。舊 Android/Web FCM token 是另一個獨立退場條件，不要一併刪除。

[Firebase FID 遷移](https://firebase.google.com/docs/cloud-messaging/migrate/tokens-to-fids) · [HTTP v1](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages) · [錯誤碼](https://firebase.google.com/docs/cloud-messaging/error-codes) · [重試](https://firebase.google.com/docs/cloud-messaging/scale-fcm)
