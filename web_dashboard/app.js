/* Dashboard client: REST initial state + WebSocket real-time updates with
 * reconnection backoff and polling fallback. Vanilla JS, no dependencies.
 * All values render from coordinator JSON — nothing is fabricated locally. */
"use strict";

const $ = (id) => document.getElementById(id);
const wsUrl = "ws" + location.protocol.slice(4) + "://" + location.host + "/ws";

let selId = null;           // selected worker id in details panel
let lastDataAt = 0;         // epoch ms of last successful data render
let allWorkers = [];        // last full worker list (for details lookup)
let lastSnap = null;        // last full snapshot (for re-render without data)
let verified = false;       // in-browser sha256(found) == target, when possible


/* ---------- formatting ---------- */
function fmtNum(n) {
  if (n === null || n === undefined || isNaN(n)) return "0";
  if (n >= 1e12) return (n / 1e12).toFixed(2) + " T";
  if (n >= 1e9) return (n / 1e9).toFixed(2) + " B";
  if (n >= 1e6) return (n / 1e6).toFixed(2) + " M";
  if (n >= 1e4) return Math.round(n).toLocaleString();
  return Number(n).toLocaleString();
}
function fmtRate(r) {
  if (r === null || r === undefined) return "0 H/s";
  if (r >= 1e9) return (r / 1e9).toFixed(2) + " G/s";
  if (r >= 1e6) return (r / 1e6).toFixed(2) + " M/s";
  if (r >= 1e3) return (r / 1e3).toFixed(1) + " K/s";
  return r + " H/s";
}
function fmtAgo(ms) {
  if (ms === null || ms === undefined) return "never";
  const d = Date.now() - ms;
  if (d < 2000) return "just now";
  if (d < 60000) return Math.round(d / 1000) + "s ago";
  if (d < 3600000) return Math.round(d / 60000) + "m ago";
  return Math.round(d / 3600000) + "h ago";
}
function fmtTime(ms) {
  if (!ms) return "-";
  try { return new Date(ms).toLocaleTimeString(); } catch (e) { return String(ms); }
}
function esc(s) {
  return String(s === null || s === undefined ? "" : s)
    .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

/* ---------- in-browser result verification ----------
 * Confirms sha256(found) === target digest. Uses crypto.subtle when available
 * (secure context: https or localhost); otherwise a pure-JS SHA-256 fallback
 * (validated against RFC 6234 test vectors). Runs once per found value. */
async function sha256Hex(text) {
  if (globalThis.crypto && crypto.subtle) {
    try {
      const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
      return Array.from(new Uint8Array(buf)).map(b => b.toString(16).padStart(2, "0")).join("");
    } catch (e) { /* fall back below */ }
  }
  return sha256HexPure(text);
}

// Pure-JS SHA-256 (works over http, no DOM API required). Canonical K constants.
function sha256HexPure(input) {
  function rotr(x, n) { return (x >>> n) | (x << (32 - n)); }
  var K = [0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
    0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
    0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
    0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
    0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
    0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
    0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
    0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2];
  function utf8bytes(s) {
    var out = "";
    for (var i = 0; i < s.length; i++) {
      var c = s.charCodeAt(i);
      if (c < 0x80) out += String.fromCharCode(c);
      else if (c < 0x800) out += String.fromCharCode(0xC0 | (c >> 6), 0x80 | (c & 63));
      else out += String.fromCharCode(0xE0 | (c >> 12), 0x80 | ((c >> 6) & 63), 0x80 | (c & 63));
    }
    return out;
  }
  var msg = utf8bytes(input);
  var blen = BigInt(msg.length) * 8n;
  msg += "\x80";
  while (msg.length % 64 !== 56) msg += "\x00";
  for (var hi = 7; hi >= 0; hi--) msg += String.fromCharCode(Number((blen >> BigInt(8 * hi)) & 255n));
  var H = [0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19];
  for (var off = 0; off < msg.length; off += 64) {
    var W = new Array(64);
    for (var i = 0; i < 16; i++) W[i] = ((msg.charCodeAt(off + 4 * i) << 24) | (msg.charCodeAt(off + 4 * i + 1) << 16) | (msg.charCodeAt(off + 4 * i + 2) << 8) | msg.charCodeAt(off + 4 * i + 3)) | 0;
    for (var i = 16; i < 64; i++) {
      var s0 = rotr(W[i - 15], 7) ^ rotr(W[i - 15], 18) ^ (W[i - 15] >>> 3);
      var s1 = rotr(W[i - 2], 17) ^ rotr(W[i - 2], 19) ^ (W[i - 2] >>> 10);
      W[i] = (W[i - 16] + s0 + W[i - 7] + s1) | 0;
    }
    var a = H[0], b = H[1], c = H[2], d = H[3], e = H[4], f = H[5], g = H[6], h = H[7],
        t1, t2, S0, S1, ch, maj;
    for (var i = 0; i < 64; i++) {
      S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
      ch = (e & f) ^ (~e & g);
      t1 = (h + S1 + ch + K[i] + W[i]) | 0;
      S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
      maj = (a & b) ^ (a & c) ^ (b & c);
      t2 = (S0 + maj) | 0;
      h = g; g = f; f = e; e = (d + t1) | 0; d = c; c = b; b = a; a = (t1 + t2) | 0;
    }
    H[0] = (H[0] + a) | 0; H[1] = (H[1] + b) | 0; H[2] = (H[2] + c) | 0; H[3] = (H[3] + d) | 0;
    H[4] = (H[4] + e) | 0; H[5] = (H[5] + f) | 0; H[6] = (H[6] + g) | 0; H[7] = (H[7] + h) | 0;
  }
  return H.map(x => (x >>> 0).toString(16).padStart(8, "0")).join("");
}

async function verifyResult(found, target) {
  const el = $("result-digest");
  if (!target) { el.hidden = true; return; }
  el.hidden = false;
  el.textContent = "Verifying SHA-256(" + found + ")…";
  try {
    const got = await sha256Hex(found);
    const ok = got.toLowerCase() === String(target).toLowerCase();
    verified = ok;
    el.innerHTML = "SHA-256(" + esc(found) + ") = <b>" + esc(got) + "</b>"
      + " &nbsp;|&nbsp; target " + esc(target)
      + " &nbsp;→&nbsp; " + (ok ? "<b style='color:var(--good)'>MATCH ✓</b>" : "<b style='color:var(--bad)'>MISMATCH ✗</b>");
  } catch (e) {
    el.textContent = "Verification unavailable in this browser: " + e;
  }
}

// ---- canvas line chart (aggregate hashrate history) ----
const history = [];          // { t, v }
const MAX_HISTORY = 300;     // 5 min at 1/s

function pushHistory(snap) {
  if (!snap) return;
  history.push({ t: snap.serverTime || Date.now(), v: snap.aggregates.hashrate });
  if (history.length > MAX_HISTORY) history.shift();
}

function drawChart() {
  const cv = $("chart");
  const dpr = window.devicePixelRatio || 1;
  const w = cv.clientWidth || 900, h = cv.clientHeight || 160;
  if (cv.width !== w * dpr) { cv.width = w * dpr; cv.height = h * dpr; }
  const ctx = cv.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);

  const grid = ctx.createLinearGradient(0, 0, 0, h);
  grid.addColorStop(0, "#1c2330"); grid.addColorStop(1, "#161b22");
  ctx.fillStyle = grid; ctx.fillRect(0, 0, w, h);

  if (history.length < 2) {
    ctx.fillStyle = "#8b949e"; ctx.font = "13px sans-serif";
    ctx.fillText("Waiting for throughput samples…", 12, h / 2);
    return;
  }
  const max = Math.max(1, ...history.map(p => p.v));
  const min = 0;
  const t0 = history[0].t, t1 = history[history.length - 1].t;
  const spanT = Math.max(1, t1 - t0);

  // grid lines
  ctx.strokeStyle = "#2d333b"; ctx.lineWidth = 1;
  for (let i = 1; i < 4; i++) {
    const y = h * i / 4;
    ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(w, y); ctx.stroke();
  }

  // area + line
  const pt = (p) => [ (p.t - t0) / spanT * w, h - (p.v - min) / (max - min) * (h - 14) - 2 ];
  const fillG = ctx.createLinearGradient(0, 0, 0, h);
  fillG.addColorStop(0, "rgba(88,166,255,0.35)");
  fillG.addColorStop(1, "rgba(88,166,255,0.02)");
  ctx.beginPath();
  ctx.moveTo(0, h);
  history.forEach(p => { const [x, y] = pt(p); ctx.lineTo(x, y); });
  ctx.lineTo(w, h); ctx.closePath();
  ctx.fillStyle = fillG; ctx.fill();

  ctx.beginPath();
  history.forEach((p, i) => { const [x, y] = pt(p); i ? ctx.lineTo(x, y) : ctx.moveTo(x, y); });
  ctx.strokeStyle = "#58a6ff"; ctx.lineWidth = 1.6; ctx.stroke();

  // axis labels
  ctx.fillStyle = "#8b949e"; ctx.font = "11px monospace";
  ctx.fillText(fmtRate(max), 4, 11);
  ctx.fillText("0", 4, h - 4);
}

// ---- mini chart: per-worker rate history ----
function drawMini(id) {
  const cv = $("mini-chart");
  if (!cv) return;
  const w = cv.clientWidth || 400, h = 70;
  const dpr = window.devicePixelRatio || 1;
  cv.width = w * dpr; cv.height = h * dpr;
  const ctx = cv.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);
  const pts = id ? (allWorkers.find(x => x.id === id) || {}).rateHistory || [] : [];
  if (pts.length < 2) {
    ctx.fillStyle = "#8b949e"; ctx.font = "12px sans-serif";
    ctx.fillText("Collecting samples…", 10, h / 2);
    return;
  }
  const max = Math.max(1, ...pts.map(p => p.v));
  ctx.beginPath();
  pts.forEach((p, i) => {
    const x = i / (pts.length - 1) * w;
    const y = h - p.v / max * (h - 8) - 2;
    i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
  });
  ctx.strokeStyle = "#3fb950"; ctx.lineWidth = 1.4; ctx.stroke();
}

/* ---------- snapshot render ---------- */
function healthClass(h) {
  if (h === "healthy") return "healthy";
  if (h === "unhealthy") return "unhealthy";
  return "stale";
}

function render(snap) {
  if (snap === undefined) snap = lastSnap; // row click re-render without new data
  if (!snap) return;
  const fresh = snap !== lastSnap;      // true for new data, false for re-render
  lastSnap = snap;
  if (fresh) { lastDataAt = Date.now(); pushHistory(snap); }
  const agg = snap.aggregates || {};

  // overview cards
  $("card-workers").textContent = (agg.workerCount !== undefined) ? agg.workerCount : 0;
  $("card-workers-sub").textContent = (agg.everConnected || 0) ? (agg.workerCount + " of " + agg.everConnected + " ever") : "none connected yet";
  $("card-cores").textContent = fmtNum(agg.totalCores);
  $("card-hashrate").textContent = fmtRate(agg.hashrate);
  const pct = snap.progress !== undefined ? snap.progress : 0;
  $("card-progress").textContent = pct.toFixed(2) + "%";
  $("card-progress-sub").textContent = fmtNum(snap.completedSpace) + " / " + fmtNum(snap.totalSpace) + " candidates";

  const st = (snap.state || "RUNNING").toUpperCase();
  const cWorkers = (agg.workerCount || 0);
  let health, cls = "", sub;
  if (st === "FINISHED_FOUND") { health = "Finished"; cls = "good"; sub = "password found!" }
  else if (st === "FINISHED_NOT_FOUND") { health = "Exhausted"; cls = "warn"; sub = "keyspace exhausted" }
  else if (cWorkers === 0) { health = "Idle"; sub = "no workers connected" }
  else {
    const bad = (agg.unhealthyCount || 0);
    if (bad > 0) { health = "Degraded"; cls = "bad"; sub = bad + " worker(s) unresponsive"; }
    else { health = "Healthy"; cls = "good"; sub = cWorkers + " worker(s) online"; }
  }
  const cv = $("card-health");
  cv.textContent = health;
  cv.className = "card-value " + cls;
  $("card-health-sub").textContent = "state: " + st;

  // progress section
  $("progress-fill").style.width = Math.min(100, pct) + "%";
  $("progress-pct").textContent = pct.toFixed(4) + "%";
  $("km-searched").textContent = fmtNum(snap.completedSpace);
  $("km-total").textContent = fmtNum(snap.totalSpace);
  const fb = $("found-banner");
  if (snap.foundCandidate) { fb.hidden = false; fb.innerHTML = "Password found: <b>" + esc(snap.foundCandidate) + "</b>"; }
  else { fb.hidden = true; fb.textContent = ""; }

  // prominent result hero (visible immediately, persists across re-renders)
  const found = snap.foundCandidate;
  const hero = $("result-hero");
  if (found) {
    hero.hidden = false;
    const pw = $("result-pass");
    if (pw.textContent !== found) {           // only re-verify when the value changes
      pw.textContent = found;
      $("result-time").textContent = new Date(snap.serverTime || Date.now()).toLocaleString();
      verified = false;
      verifyResult(found, snap.targetDigest);
    }
    const cp = $("copy-pass");
    if (!cp.clicked) {                        // bind the copy handler once
      cp.clicked = true;
      cp.addEventListener("click", async () => {
        try { await navigator.clipboard.writeText(pw.textContent); cp.textContent = "Copied!"; }
        catch (e) { cp.textContent = "Copy failed"; }
        setTimeout(() => { cp.textContent = "Copy to clipboard"; }, 1500);
      });
    }
  }

  // workers table
  allWorkers = snap.workers || [];
  const tb = $("workers-tbody");
  const rows = allWorkers.map(w => {
    const online = w.status === "online";
    return "<tr data-id='" + esc(w.id) + "' class='clickable" + (w.id === selId ? " selected" : "") + "'>"
      + "<td>" + esc(w.hostname) + " <span style='color:var(--muted)'>(" + esc(w.id) + ")</span></td>"
      + "<td class='num'>" + esc(w.ip) + "</td>"
      + "<td>" + esc(w.deviceType) + "</td>"
      + "<td class='num'>" + (w.cores || 0) + "</td>"
      + "<td class='num'>" + fmtRate(w.hashrate) + "</td>"
      + "<td>" + (online ? "<span class='badge online'>Online</span>" : "<span class='badge offline'>Offline</span>") + "</td>"
      + "<td>" + (online ? "<span class='badge " + healthClass(w.health) + "'>" + esc(w.health) + "</span>" : "<span class='badge offline'>—</span>") + "</td>"
      + "</tr>";
  }).join("");
  tb.innerHTML = rows;
  $("workers-empty").style.display = allWorkers.length ? "none" : "block";
  tb.querySelectorAll("tr").forEach(tr => tr.addEventListener("click", () => { selId = tr.getAttribute("data-id"); render(); }));

  // disconnected table
  const dt = $("dead-tbody");
  const dead = snap.disconnected || [];
  dt.innerHTML = dead.map(d => "<tr><td>" + esc(d.hostname) + "</td><td class='num'>" + esc(d.ip) + "</td>"
    + "<td class='num'>" + (d.cores || 0) + "</td><td class='num'>" + fmtRate(d.lastRate) + "</td>"
    + "<td class='num'>" + fmtAgo(d.disconnectMs) + "</td><td>" + esc(d.reason) + "</td></tr>").join("");
  $("dead-empty").style.display = dead.length ? "none" : "block";

  // details panel
  const w = allWorkers.find(x => x.id === selId);
  const dp = $("worker-details");
  if (w) {
    dp.className = "";
    dp.innerHTML =
      "<div class='detail-title'><b>" + esc(w.hostname) + "</b><span class='id'>" + esc(w.id) + "</span></div>"
      + "<dl class='detail-grid'>"
      + "<dt>IP address</dt><dd>" + esc(w.ip) + "</dd>"
      + "<dt>Device type</dt><dd>" + esc(w.deviceType) + "</dd>"
      + "<dt>Active CPU cores</dt><dd>" + (w.cores || 0) + "</dd>"
      + "<dt>Status</dt><dd>" + (w.status === "online" ? "Online" : "Offline") + "</dd>"
      + "<dt>Health</dt><dd>" + esc(w.health) + "</dd>"
      + "<dt>Current chunk</dt><dd class='num'>" + (w.currentChunkId >= 0 ? "#" + w.currentChunkId : "none") + "</dd>"
      + "<dt>Last heartbeat</dt><dd>" + fmtTime(w.lastHeartbeatMs) + " (" + fmtAgo(w.lastHeartbeatMs) + ")</dd>"
      + "<dt>Total hashes (lifetime)</dt><dd class='num'>" + fmtNum(w.hashesDoneTotal) + "</dd>"
      + "<dt>Hashrate (current)</dt><dd class='num'>" + fmtRate(w.hashrate) + "</dd>"
      + "</dl>"
      + "<div class='chart-legend'>Hashrate history (last 5 min)</div>"
      + "<canvas id='mini-chart'></canvas>";
    drawMini(w.id);
  } else {
    dp.className = "empty-row";
    dp.textContent = "Select a worker row to see details (device info, CPU, last heartbeat, hashrate history).";
  }

  // throughput chart
  $("chart-now").textContent = fmtRate(agg.hashrate) + " now";
  drawChart();
}

/* ---------- connection: WS primary, polling fallback ---------- */
const pill = $("conn-pill");
let ws = null;
let pollTimer = null;
let wsBackoff = 1000;
let wsTimer = null;

function setPill(mode, msg) {
  pill.className = "pill pill-" + mode;
  pill.textContent = msg;
}

function applyData(snap) {
  render(snap);   // render detects freshness via snap !== lastSnap, then updates lastSnap
}

function fetchInitial() {
  fetch("/api/status").then(r => r.status === 200 ? r.json() : Promise.reject())
    .then(applyData)
    .catch(() => {});
}

function startPolling() {
  if (pollTimer) return;
  pollTimer = setInterval(fetchInitial, 3000);
  fetchInitial();
}

function stopPolling() {
  if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
}

function connectWs() {
  try { ws = new WebSocket(wsUrl); } catch (e) { scheduleReconnect(); return; }
  ws.onopen = () => {
    wsBackoff = 1000;
    wsTimer = null;
    stopPolling();
    setPill("live", "Live");
    fetchInitial();
  };
  ws.onmessage = (ev) => {
    try { applyData(JSON.parse(ev.data)); } catch (e) { console.error("bad ws payload", e); }
  };
  ws.onclose = () => { scheduleReconnect(); };
  ws.onerror = () => { try { ws.close(); } catch (e) {} };
}

function scheduleReconnect() {
  if (wsTimer) return;
  setPill("reconnect", "Reconnecting… " + (wsBackoff / 1000).toFixed(0) + "s");
  startPolling();                       // keep data fresh while WS is down
  wsTimer = setTimeout(() => {
    wsTimer = null;
    connectWs();
  }, wsBackoff);
  wsBackoff = Math.min(30000, wsBackoff * 2); // exponential backoff, cap 30s
}

/* stale-data badge: data older than 5s is flagged clearly */
setInterval(() => {
  if (!lastDataAt) return;
  const age = Date.now() - lastDataAt;
  if (ws && ws.readyState === WebSocket.OPEN) {
    if (age > 5000) setPill("stale", "Stale (last update " + Math.round(age / 1000) + "s ago)");
    else setPill("live", "Live");
  } else if (age > 15000) {
    setPill("stale", "Stale (last update " + Math.round(age / 1000) + "s ago)");
  }
}, 1000);

window.addEventListener("resize", () => { if (lastSnap) { drawChart(); const w0 = allWorkers.find(x => x.id === selId); if (w0) drawMini(w0.id); } });
connectWs();
fetchInitial();
