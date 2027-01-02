"use strict";
const $ = (id) => document.getElementById(id);
const esc = (v) =>
  String(v ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );
const fmt = (t) =>
  t
    ? new Date(t * 1000).toLocaleString("zh-TW", {
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hour12: false,
      })
    : "—";
const size = (v) =>
  v == null
    ? "—"
    : v > 2 ** 30
      ? (v / 2 ** 30).toFixed(1) + " GiB"
      : Math.round(v / 2 ** 20) + " MiB";
const time = (v) =>
  v == null ? "—" : `${Math.floor(v / 3600)}h ${Math.floor(v / 60) % 60}m`;
const sha = (s) =>
  s ? `<code title="${esc(s)}">${esc(s.slice(0, 12))}</code>` : "—";
const labels = {
  deploy: "滾動部署",
  rollback: "回滾",
  "dry-run": "預檢",
  start: "啟動",
  stop: "停止",
  restart: "重新啟動",
  retry: "重試",
  redeploy: "重新部署",
  settings: "節點設定",
  acknowledge: "人工解除鎖定",
  queued: "排隊中",
  dispatching: "等待 Actions",
  running: "執行中",
  success: "成功",
  failed: "失敗",
  attention: "需人工介入",
  checked: "已預檢",
  staging: "準備版本",
  staged: "已備妥",
  draining: "撤下連線及備份",
  checking: "檢查健康狀態",
  healthy: "驗證通過",
  rolled_back: "已回滾",
  rollback_failed: "回滾失敗",
  confirmed: "版本已確認",
  verified: "已驗證",
  offline: "離線",
  stale: "資料過期",
  guest: "訪客模式",
  identity: "身分不符",
  sync: "同步異常",
  tunnel: "Tunnel 異常",
  not_ready: "未就緒",
  compatibility: "版本不相容，需維護部署",
  backup: "備份或磁碟空間不足",
  launch_failed: "工作未成功啟動",
  dispatch_timeout: "派送逾時",
  health: "健康檢查失敗",
  config: "設定不符",
  provider: "Panel 或 launcher 未確認",
  cluster: "叢集檢查失敗",
  interrupted: "工作中斷",
  unconfirmed: "無法確認版本",
  engine: "引擎錯誤",
  preflight: "預檢失敗",
};
const label = (s) => esc(Object.hasOwn(labels, s) ? labels[s] : s);
const badge = (text, style = "") =>
  `<span class="tag ${style}">${label(text)}</span>`;
const btn = (op, id = "", text = label(op), style = "") =>
  `<button class="${style}" data-op="${op}" data-id="${esc(id)}">${text}</button>`;
const metric = (k, v) =>
  `<div class="metric"><small>${k}</small><strong>${v}</strong></div>`;
const pairs = (entries) =>
  `<dl>${entries.map(([k, v]) => `<dt>${k}</dt><dd>${v}</dd>`).join("")}</dl>`;
const live = (j) =>
  ["queued", "dispatching", "running", "attention"].includes(j.state);
let data,
  before = "",
  filter = "",
  pending,
  loading = false;
function nodeCard(n, full) {
  const info = [
    [
      n.lastSha || n.problem === "stale" ? "上次觀測版本" : "執行版本",
      sha(n.sha || n.lastSha),
    ],
    ["Tunnel", n.tunnel && n.problem !== "stale" ? "已啟動" : "未確認"],
  ];
  if (full)
    info.push(
      ["已驗證版本 LKG", sha(n.good)],
      ["上次正常版本", sha(n.previous)],
      ["靜態資料代次", `<code>${esc(n.generation || "—")}</code>`],
      ["運作時間", time(n.uptime)],
      ["最後部署", fmt(n.last)],
      ["上次取得遙測", fmt(n.observed)],
      ["最後檢查", fmt(n.checked)],
    );
  return `<article class="panel"><div class="row"><div><h3>${esc(n.name)} · ${esc(n.role)}</h3><p>${esc(n.id)} / ${esc(n.provider)}</p></div>${badge(n.problem || "健康", n.problem ? (n.guest ? "wait" : "bad") : "")}</div>
 <div class="metrics">${metric("CPU", n.cpu == null ? "—" : n.cpu.toFixed(1) + "%")}${metric("記憶體", size(n.ram))}${metric("磁碟", size(n.disk))}</div>${pairs(info)}
 ${full ? `<div class="row start actions divider">${btn("start", n.id)}${btn("restart", n.id)}${btn("stop", n.id, "停止", "danger")}${btn("deploy", n.id, "部署", "primary")}${btn("rollback", n.id)}</div><div class="row statusrow">${btn("settings", n.id, "設定")}${btn("logs", n.id, "部署記錄")}<a rel="noreferrer" href="${esc(n.panel)}">Panel ↗</a></div>` : ""}</article>`;
}
function jobCard(j) {
  const power = ["start", "stop", "restart"].includes(j.action);
  const tags = j.nodes
    .map((id) => {
      const e = j.events.filter((e) => e.node === id).at(-1);
      return `<span>${esc(id)} · ${label(e?.phase || "等待中")}</span>`;
    })
    .join("");
  const timeline = j.events
    .map(
      (e) =>
        `<div class="log"><small>${fmt(e.at)}</small><span>${esc(e.node)} · ${label(e.phase)}</span>${sha(e.sha)}</div>`,
    )
    .join("");
  return `<article class="panel"><div class="row"><h3>${label(j.action)}　${sha(j.sha) || ""}</h3>${badge(j.state, j.state === "success" ? "" : j.state === "failed" || j.state === "attention" ? "bad" : "wait")}</div><p>${esc(j.actor)} · ${fmt(j.created)}</p><div class="row start statusrow">${tags}</div>${j.error ? `<p class="danger">${label(j.error)}</p>` : ""}
 <details id="job-${esc(j.id)}"><summary>進度與記錄</summary>${pairs([
   ["部署 ID", `<code>${esc(j.id)}</code>`],
   ["指定版本", esc(j.target || "—")],
   ["Commit", esc(j.sha || "見各節點")],
   ["開始", fmt(j.started)],
   ["結束", fmt(j.ended)],
 ])}<div class="stack">${timeline}</div><div class="row start statusrow">${j.link ? `<a rel="noreferrer" target="_blank" href="${esc(j.link)}">GitHub Actions ↗</a>` : ""}${j.state === "failed" && !power ? btn("retry", j.id) : ""}${j.state === "success" && !power ? btn("redeploy", j.id) : ""}${j.state === "attention" ? btn("acknowledge", j.id) : ""}</div></details></article>`;
}
const list = (jobs) =>
  `<div class="list">${jobs.map(jobCard).join("") || '<p class="empty">尚無部署記錄</p>'}</div>`;
function render() {
  if (!data) return;
  const open = Array.from(
    document.querySelectorAll("details[open]"),
    (d) => d.id,
  );
  const hash = location.hash || "#overview";
  document
    .querySelectorAll("nav a")
    .forEach((a) =>
      a.hash === hash
        ? a.setAttribute("aria-current", "page")
        : a.removeAttribute("aria-current"),
    );
  const { nodes, jobs, audit } = data;
  const good = nodes.filter((n) => !n.problem).length,
    primary = nodes.find((n) => n.role === "primary");
  const mixed = new Set(nodes.map((n) => n.sha).filter(Boolean)).size > 1;
  const active = jobs.filter(live);
  const heading = (title, op = "") =>
    `<div class="row"><div><div class="eyebrow">YABUS / OPERATIONS</div><h1>${title}</h1></div>${op}</div>`;
  const deploy = btn("deploy", "", "＋ 新增部署", "primary");
  let html = "";
  if (hash === "#nodes")
    html =
      heading("叢集節點", deploy) +
      `<div class="section grid">${nodes.map((n) => nodeCard(n, true)).join("")}</div>`;
  else if (hash === "#deployments")
    html =
      heading("部署中心", deploy) +
      `<div class="section row start">${btn("dry-run", "", "執行預檢")}${btn("rollback", "", "滾動回滾")}${filter ? btn("logs", "", esc(filter) + " ×") : ""}</div>` +
      list(jobs.filter((j) => !filter || j.nodes.includes(filter))) +
      `<div class="section row">${before ? btn("latest", "", "最新記錄") : ""}${data.next ? btn("older", "", "更早記錄") : ""}</div>`;
  else if (hash === "#audit")
    html =
      heading("稽核紀錄") +
      `<div class="panel section">${audit.map((a) => `<div class="log"><small>${fmt(a.at)}</small><div>${esc(a.actor)} · ${label(a.action)}</div><code>${esc(a.subject)}</code></div>`).join("") || "尚無記錄"}</div>`;
  else
    html =
      heading("叢集總覽", deploy) +
      `<section class="hero ${good === nodes.length && !mixed ? "" : "alert"}"><div class="row"><h2>${good === nodes.length ? "所有節點運作正常" : `${nodes.length - good} 個節點需要檢查`}</h2><small>最後探測 ${fmt(Math.max(...nodes.map((n) => n.checked || 0)))}</small></div><p>${mixed ? "版本不一致，請查看滾動部署進度。" : nodes.every((n) => n.sha) ? "所有節點版本一致。" : "部分版本尚未確認。"}</p></section>
 <section class="stats">${metric("健康節點", good + " / " + nodes.length)}${metric("Primary", primary && !primary.problem ? "可用" : "未確認")}${metric("Tunnel", nodes.filter((n) => n.tunnel && n.problem !== "stale").length + " / " + nodes.length)}${metric("待處理部署", active.length)}</section>
 ${active.length ? '<h2 class="section">目前部署</h2>' + list(active) : ""}<div class="row section"><h2>節點狀態</h2><a href="#nodes">管理節點 →</a></div><div class="grid">${nodes.map((n) => nodeCard(n, false)).join("")}</div><div class="row section"><h2>最近部署</h2><a href="#deployments">所有記錄 →</a></div>${list(jobs.filter((j) => !live(j)).slice(0, 3))}`;
  $("content").innerHTML = html;
  open.forEach((id) => {
    if ($(id)) $(id).open = true;
  });
  $("actor").textContent = data.actor;
}
async function refresh() {
  if (loading) return;
  loading = true;
  try {
    const r = await fetch("/api/state" + (before ? "?before=" + before : ""), {
      cache: "no-store",
    });
    if (!r.ok) throw Error();
    data = await r.json();
    $("message").textContent = "";
    render();
  } catch {
    $("message").textContent =
      "無法更新狀態。資料可能已過期，請重新整理或登入 Access。";
  } finally {
    loading = false;
  }
}
function edit(action, id) {
  const n = data.nodes.find((n) => n.id === id),
    job = data.jobs.find((j) => j.id === id);
  pending = { action, id, key: crypto.randomUUID(), confirm: true };
  $("error").textContent = "";
  $("title").textContent = labels[action];
  let fields = "";
  if (action === "settings")
    fields = `<label>顯示名稱<input id="name" maxlength="60" required value="${esc(n.name)}"></label><label>Canary 順序（數字小者優先）<input id="priority" required type="number" min="0" max="999" value="${n.priority}"></label><p>Primary 永遠最後更新。變更角色、端點或憑證需更新受信任的節點清單。</p>`;
  else if (action === "acknowledge")
    fields = `<p>僅限已檢查 GitHub 結果、所有節點 journal、資料一致性及健康狀態後操作。輸入部署 ID 以恢復佇列：</p><code>${esc(id)}</code><input id="verification" required autocomplete="off">`;
  else if (job)
    fields = `<p>沿用原始目標與節點。<br>${esc(job.sha || job.target)}<br>${esc(job.nodes.join("、"))}</p>`;
  else if (["start", "stop", "restart"].includes(action))
    fields = `<p>${esc(n.name)} · ${esc(n.role)}<br>此操作可能中斷服務。</p>`;
  else
    fields = `<fieldset><legend>目標節點</legend><label><input type="checkbox" id="all" ${id ? "" : "checked"}> 全部節點</label>${data.nodes.map((node) => `<label><input type="checkbox" name="nodes" value="${esc(node.id)}" ${!id || id === node.id ? "checked" : ""}> ${esc(node.name)} · ${esc(node.role)}</label>`).join("")}</fieldset>
 <label>來源<select id="source">${action === "rollback" ? '<option value="lkg">上一個已驗證版本</option>' : '<option value="main">main · 排入時固定 SHA</option>'}<option value="sha">指定 Commit</option><option value="release">GitHub Release</option></select></label>
 <input id="target" aria-label="指定版本" hidden><p>${action === "dry-run" ? "僅比對健康、Git 來源與版本相容性，不寫入節點。" : "依序更新 Replica，最後更新 Primary。版本不相容時將阻擋操作。"}</p>`;
  $("fields").innerHTML = fields;
  if ($("source")) {
    const boxes = Array.from(document.querySelectorAll("[name=nodes]"));
    $("all").onchange = () =>
      boxes.forEach((b) => (b.checked = $("all").checked));
    boxes.forEach(
      (b) =>
        (b.onchange = () => ($("all").checked = boxes.every((x) => x.checked))),
    );
    $("source").onchange = () => {
      const t = $("target"),
        s = $("source").value;
      t.hidden = ["main", "lkg"].includes(s);
      t.required = !t.hidden;
      t.placeholder = s === "sha" ? "40 位 Git SHA" : "Release tag";
      t.value = "";
      t.pattern =
        s === "sha" ? "[0-9a-f]{40}" : "[a-zA-Z0-9_][a-zA-Z0-9_.\\x2d]{0,79}";
    };
  }
  $("editor").showModal();
}
$("form").onsubmit = (e) => {
  e.preventDefault();
  const p = pending;
  const j = data.jobs.find((j) => j.id === p.id);
  if ($("source")) {
    p.nodes = new FormData(e.target).getAll("nodes");
    if (!p.nodes.length) {
      $("error").textContent = "請選擇節點";
      return;
    }
    const source = $("source").value;
    p.target =
      source === "release"
        ? "release:" + $("target").value
        : source === "sha"
          ? $("target").value
          : source;
  } else if (p.action === "settings") {
    p.name = $("name").value;
    p.priority = Number($("priority").value);
  } else if (p.action === "acknowledge") {
    p.verification = $("verification").value;
  } else if (!j) {
    p.nodes = [p.id];
    p.target = "";
  }
  $("description").textContent = [
    labels[p.action],
    p.nodes?.join("、") || j?.nodes.join("、") || p.id,
    p.target || j?.sha || j?.target || p.name,
  ]
    .filter(Boolean)
    .join("\n");
  $("confirm").showModal();
};
$("review").onsubmit = async (e) => {
  e.preventDefault();
  $("submit").disabled = true;
  try {
    const r = await fetch("/api/request", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-CSRF": data.csrf },
      body: JSON.stringify(pending),
    });
    const result = await r.json();
    if (!r.ok) throw Error(result.error);
    $("editor").close();
    before = "";
    filter = "";
    location.hash = pending.action === "settings" ? "nodes" : "deployments";
    await refresh();
  } catch (err) {
    $("error").textContent =
      "未確認送出結果：" + err.message + "。請先查閱部署紀錄。";
  } finally {
    $("confirm").close();
    $("submit").disabled = false;
  }
};
$("back").onclick = () => $("confirm").close();
$("cancel").onclick = () => $("editor").close();
$("refresh").onclick = refresh;
$("content").onclick = (e) => {
  const { op, id } = e.target.dataset;
  if (!op) return;
  if (op === "logs") {
    filter = id;
    location.hash = "deployments";
    render();
  } else if (["older", "latest"].includes(op)) {
    before = op === "older" ? data.next : "";
    refresh();
  } else edit(op, id);
};
window.onhashchange = () => {
  if (location.hash !== "#deployments") {
    filter = "";
    if (before) {
      before = "";
      refresh();
    }
  }
  render();
  window.scrollTo(0, 0);
};
refresh();
setInterval(() => {
  if (!document.hidden) refresh();
}, 15000);
