"use strict";

const filter = document.querySelector("#filter");
if (filter) {
  const normalize = s => s.normalize("NFKC").toLowerCase().replaceAll("臺", "台").trim();
  const rows = Array.from(document.querySelectorAll(".routes li"), row => [row, normalize(row.textContent)]);
  const count = document.querySelector("#count");
  filter.hidden = false;
  function applyFilter() {
    const query = normalize(filter.value);
    let matches = 0;
    for (const [row, label] of rows) {
      row.hidden = !label.includes(query);
      if (!row.hidden) matches++;
    }
    count.textContent = matches ? `共 ${matches} 條路線` : "找不到路線，請試試其他名稱或起訖站。";
  }
  filter.addEventListener("input", applyFilter);
  applyFilter();
}

const button = document.querySelector("#arrivals");
if (button) {
  const updated = document.querySelector("#updated");
  const maxAge = Number(button.dataset.maxAge);
  const cells = Array.from(document.querySelectorAll("[data-stop]"));
  const key = (path, stop) => JSON.stringify([String(path), String(stop)]);
  const keys = cells.map(cell => key(cell.closest("[data-path]").dataset.path, cell.dataset.stop));
  // A stop may be visited twice on a loop. The API has no visit number.
  const seen = new Set();
  const ambiguous = new Set();
  for (const id of keys) {
    if (seen.has(id)) ambiguous.add(id);
    seen.add(id);
  }
  let timer;
  function clear(message) {
    clearTimeout(timer);
    for (const cell of cells) cell.textContent = "";
    updated.textContent = message;
  }

  function show(snapshot) {
    const stops = new Map();
    for (const path of snapshot.paths) {
      for (const stop of path.stops) stops.set(key(path.pathid, stop.stopid), stop);
    }
    const reference = snapshot.eta_reference_at;
    const clock = new Date(reference * 1000).toLocaleTimeString("zh-TW", {
      hour12: false, timeZone: "Asia/Taipei"
    });
    updated.textContent = `${snapshot.stale ? "快取資料" : "更新於"} ${clock}（台灣時間）`;
    function render() {
      const now = Math.floor(Date.now() / 1000);
      const elapsed = Math.max(0, now - reference);
      let visible = 0;
      cells.forEach((cell, i) => {
        const stop = stops.get(keys[i]);
        let label = "";
        const observed = stop?.updated_at ?? snapshot.updated_at ?? reference;
        if (stop && !ambiguous.has(keys[i]) && Number.isFinite(reference) &&
            elapsed < maxAge && now - observed < maxAge) {
          const seconds = stop.eta - elapsed;
          if (Number.isFinite(stop.eta) && stop.eta >= 0 && seconds >= -15) {
            label = seconds < 60 ? "即將到站" : `約 ${Math.ceil(seconds / 60)} 分`;
          } else if (stop.message) {
            label = stop.message;
          }
        }
        if (cell.textContent !== (label || "—")) cell.textContent = label || "—";
        if (label) visible++;
      });
      if (!visible) {
        clear("暫無有效到站資訊，請稍後再查。");
        return;
      }
      // Only the countdown runs locally. Browsing or waiting never polls TDX.
      timer = setTimeout(render, 1000);
    }
    render();
  }

  button.hidden = false;
  button.addEventListener("click", async () => {
    button.disabled = true;
    clear("正在查詢到站時間…");
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 20000);
    try {
      const response = await fetch(button.dataset.url, { cache: "no-store", signal: controller.signal });
      if (!response.ok) throw new Error("Arrival request failed");
      show(await response.json());
    } catch {
      clear("暫時無法查詢到站時間，請稍後再試。");
    } finally {
      clearTimeout(timeout);
      button.disabled = false;
      button.textContent = "更新到站時間";
    }
  });
}
