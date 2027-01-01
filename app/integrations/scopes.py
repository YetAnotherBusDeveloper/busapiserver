"""Account-access scopes shared by integration links and MCP authorizations.

Discord links keep the four scopes they have always been granted
(:data:`app.integrations.links.DEFAULT_SCOPES`); an existing link is never
widened. MCP authorizations use the granular set below: each tool checks its
own scope on the server, whatever the tool metadata says.
"""

from __future__ import annotations

SCOPE_FAVORITES_READ = "favorites:read"
SCOPE_DEVICES_READ = "devices:read"
SCOPE_TRIPS_READ = "trips:read"
SCOPE_TRIPS_WRITE = "trips:write"
SCOPE_REMINDERS_READ = "reminders:read"
SCOPE_REMINDERS_WRITE = "reminders:write"
SCOPE_NOTIFICATIONS_WRITE = "notifications:write"

# Display order on the consent and connection pages.
MCP_SCOPES: tuple[str, ...] = (
    SCOPE_FAVORITES_READ,
    SCOPE_DEVICES_READ,
    SCOPE_TRIPS_READ,
    SCOPE_TRIPS_WRITE,
    SCOPE_REMINDERS_READ,
    SCOPE_REMINDERS_WRITE,
    SCOPE_NOTIFICATIONS_WRITE,
)
# What an MCP authorization meant before scopes were granular, and what an
# authorization request without a scope parameter still gets.
LEGACY_MCP_SCOPE = SCOPE_FAVORITES_READ
WRITE_SCOPES = frozenset({SCOPE_TRIPS_WRITE, SCOPE_REMINDERS_WRITE, SCOPE_NOTIFICATIONS_WRITE})

MCP_SCOPE_LABELS = {
    SCOPE_FAVORITES_READ: "讀取收藏",
    SCOPE_DEVICES_READ: "列出已登入裝置",
    SCOPE_TRIPS_READ: "查看乘車要求",
    SCOPE_TRIPS_WRITE: "傳送乘車要求",
    SCOPE_REMINDERS_READ: "查看到站提醒",
    SCOPE_REMINDERS_WRITE: "管理到站提醒",
    SCOPE_NOTIFICATIONS_WRITE: "傳送路線到裝置",
}
MCP_SCOPE_DESCRIPTIONS = {
    SCOPE_FAVORITES_READ: "讀取最近一次同步到 YABus 的收藏與分類，並查詢收藏站牌的到站時間。",
    SCOPE_DEVICES_READ: "列出已登入裝置的名稱、平台與可用功能，用來選擇要傳送到哪支手機。不包含推播權杖或位置。",
    SCOPE_TRIPS_READ: "查看乘車追蹤要求及手機回報的狀態。",
    SCOPE_TRIPS_WRITE: "請你指定的手機開始乘車追蹤，或取消尚未開始的要求。手機上仍需你點選確認才會開始，不會在背景自動定位。",
    SCOPE_REMINDERS_READ: "查看到站提醒的設定、觸發與派送狀態。",
    SCOPE_REMINDERS_WRITE: "建立、修改、暫停、恢復與刪除到站提醒，透過 YABus App 或已連結的 Discord 通知你。",
    SCOPE_NOTIFICATIONS_WRITE: "把伺服器驗證過的公車路線、方向與站牌傳送到你指定的裝置。AI 無法自訂通知文字或網址。",
}


def normalize_scopes(values) -> tuple[str, ...]:
    """Known scopes only, de-duplicated, in display order."""
    wanted = {f"{value}".strip() for value in values or () if f"{value}".strip()}
    return tuple(scope for scope in MCP_SCOPES if scope in wanted)
