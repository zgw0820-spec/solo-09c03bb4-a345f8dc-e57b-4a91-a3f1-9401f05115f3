const $ = (sel) => document.querySelector(sel);
const capture = () => $("#capture").value.trim() || "demo";

function setMsg(text, kind) {
  const el = $("#upload-msg");
  el.textContent = text;
  el.className = kind || "";
}

async function api(path, opts) {
  const res = await fetch(path, opts);
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    const detail = typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail ?? body);
    throw new Error(`${res.status}: ${detail}`);
  }
  return body;
}

function fmt(v) {
  return typeof v === "number" ? v.toFixed(6) : String(v);
}

const REASONS = {
  "switch-out-runnable": "切出时仍可运行，从切出计时",
  "first-wakeup": "睡眠后从首次唤醒计时",
  "none": "缺起点证据",
};

const REVIEW = {
  "no-channel-evidence": "该核没有任何档",
  "lost-records": "该核有丢记录区间",
  "missing-coverage": "该核缺档",
  "no-start-evidence": "找不到起点（切出状态 / 唤醒记录）",
  "no-switch-in-evidence": "找不到切入记录",
};

$("#upload-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const form = ev.target;
  const btn = form.querySelector("button[type=submit]");
  const fd = new FormData(form);
  const cid = capture();
  btn.disabled = true;
  setMsg("上传中…（旧结果仍可查）", "");
  try {
    const out = await api(`/api/captures/${encodeURIComponent(cid)}/segments`, { method: "POST", body: fd });
    setMsg(`已写入 cpu ${out.core} · ${out.records} 条记录 · [${fmt(out.covered_start)}, ${fmt(out.covered_end)})`, "ok");
    await reloadSegments();
    await reloadThreads();
  } catch (err) {
    setMsg(`上传失败，旧档保留：${err.message}`, "err");
  } finally {
    btn.disabled = false;
  }
});

async function reloadSegments() {
  const cid = capture();
  try {
    const data = await api(`/api/captures/${encodeURIComponent(cid)}/segments`);
    const box = $("#segments");
    if (!data.segments.length) {
      box.innerHTML = `<span class="hint">该采集还没有任何档。先上传核 0 和核 1 的 CSV。</span>`;
      return;
    }
    box.innerHTML = data.segments.map((s) => {
      const gaps = s.gaps.length
        ? s.gaps.map((g) => `[${fmt(g[0])}, ${fmt(g[1])})`).join(" ")
        : "无";
      return `<div class="seg-row">
        <span class="pill">cpu ${s.core}</span>
        <span>覆盖 [${fmt(s.covered_start)}, ${fmt(s.covered_end)})</span>
        <span class="hint">丢记录：${gaps}</span>
        <span class="hint">上传于 ${new Date(s.uploaded_at * 1000).toLocaleTimeString()}</span>
      </div>`;
    }).join("");
  } catch (err) {
    $("#segments").innerHTML = `<span class="hint">读取失败：${err.message}</span>`;
  }
}

async function reloadThreads() {
  const cid = capture();
  const sel = $("#thread");
  try {
    const data = await api(`/api/captures/${encodeURIComponent(cid)}/threads`);
    const items = data.threads.filter((t) => t.pid != null);
    if (!items.length) {
      sel.innerHTML = `<option value="">(没有线程)</option>`;
      return;
    }
    const prev = sel.value;
    sel.innerHTML = items
      .map((t) => `<option value="${t.thread}|${t.pid}">${t.thread} (pid ${t.pid}) · 切入 ${t.switch_in_count} 次 · 唤醒 ${t.wake_count} 次</option>`)
      .join("");
    if ([...sel.options].some((o) => o.value === prev)) sel.value = prev;
    await reloadCutIns();
  } catch (err) {
    sel.innerHTML = `<option value="">(读取失败)</option>`;
  }
}

function selectedThread() {
  const raw = $("#thread").value;
  if (!raw) return null;
  const [thread, pid] = raw.split("|");
  return { thread, pid: pid ? Number(pid) : null };
}

async function reloadCutIns() {
  const cid = capture();
  const t = selectedThread();
  const sel = $("#cut-in");
  if (!t) { sel.innerHTML = `<option value="">(先选线程)</option>`; return; }
  try {
    const q = `thread=${encodeURIComponent(t.thread)}${t.pid != null ? `&pid=${t.pid}` : ""}`;
    const data = await api(`/api/captures/${encodeURIComponent(cid)}/cut-ins?${q}`);
    if (!data.cut_ins.length) {
      sel.innerHTML = `<option value="">(没有切入记录)</option>`;
      return;
    }
    sel.innerHTML = data.cut_ins.map((c) =>
      `<option value="${c.ts}">${fmt(c.ts)} s · cpu ${c.core} · 自 ${c.from_thread}</option>`
    ).join("");
    $("#ts-manual").value = "";
  } catch (err) {
    sel.innerHTML = `<option value="">(读取失败：${err.message})</option>`;
  }
}

$("#thread").addEventListener("change", reloadCutIns);

function resultHtml(w) {
  const timed = w.status === "timed";
  const dur = timed ? `${w.duration_ms.toFixed(3)} ms` : "待核对（不计时）";
  const ev = w.evidence || { cores: {}, span: {} };
  const coreRows = Object.entries(ev.cores).map(([core, cov]) => {
    const covTxt = cov.covered.map((i) => `[${fmt(i.start)}, ${fmt(i.end)})`).join(" ") || "无";
    const holeTxt = cov.holes.map((h) => `[${fmt(h.start)}, ${fmt(h.end)}) ${REVIEW[h.reason] || h.reason}`).join("；") || "无";
    return `<tr><td>cpu ${core}</td><td>${covTxt}</td><td>${holeTxt}</td></tr>`;
  }).join("");
  const span = ev.span && ev.span.start != null
    ? `<tr><td>等待段</td><td colspan="2">[${fmt(ev.span.start)}, ${fmt(ev.span.end)})</td></tr>`
    : "";
  return `<div class="card ${w.status}">
    <div class="big ${timed ? "ok" : "warn"}">${dur}</div>
    <div class="hint">
      <span class="badge ${w.status}">${timed ? "已计时" : "待核对"}</span>
      线程 <b>${w.thread}</b>${w.pid != null ? ` (pid ${w.pid})` : ""} 切入于 ${fmt(w.end_ts)} s，落在 <b>cpu ${w.target_core}</b>
    </div>
    <table>
      <tr><th>起点</th><td>${w.start_ts != null ? fmt(w.start_ts) : "—"}</td><td>${REASONS[w.start_reason] || w.start_reason}</td></tr>
      ${w.wake_core ? `<tr><th>唤醒核</th><td colspan="2">cpu ${w.wake_core}</td></tr>` : ""}
      ${w.review_reason ? `<tr><th>待核对原因</th><td colspan="2">${REVIEW[w.review_reason] || w.review_reason}</td></tr>` : ""}
      ${span}
      <tr><th>证据</th><th>覆盖</th><th>缺档 / 丢记录</th></tr>
      ${coreRows}
    </table>
  </div>`;
}

$("#query").addEventListener("click", async () => {
  const cid = capture();
  const t = selectedThread();
  const ts = $("#ts-manual").value || $("#cut-in").value;
  if (!t || !ts) {
    $("#result").innerHTML = `<span class="hint">先选线程和切入时段。</span>`;
    return;
  }
  try {
    const q = `thread=${encodeURIComponent(t.thread)}&ts=${encodeURIComponent(ts)}${t.pid != null ? `&pid=${t.pid}` : ""}`;
    const w = await api(`/api/captures/${encodeURIComponent(cid)}/waits?${q}`);
    $("#result").innerHTML = resultHtml(w);
  } catch (err) {
    $("#result").innerHTML = `<span class="hint">查询失败：${err.message}</span>`;
  }
});

$("#refresh-all").addEventListener("click", async () => {
  await reloadSegments();
  await reloadThreads();
});

reloadSegments();
reloadThreads();
