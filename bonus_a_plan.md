# Bonus A — Real-Time Web Dashboard: Implementation Plan

## 0. Repository Findings (basis of this plan)

- **Pure JDK, no build tool, no dependencies, no tests exist yet.** Compilation is via
  `javac` (IntelliJ). `implPlan.md` explicitly mandates "JDK-only, no unnecessary
  frameworks" — so the dashboard is built on `com.sun.net.httpserver.HttpServer`
  (same choice already anticipated in `implPlan.md` §2) with a hand-rolled RFC 6455
  WebSocket endpoint. No Maven/Gradle, no JSON library, no frontend framework.
- **Coordinator** (`src/coordinator/`): entry point `CoordinatorMain`.
  - `WorkerRegistry` holds `WorkerInfo` (workerId, hostname, IP, cores,
    `lastHeartbeatMs`, `measuredRate`, `hashesDoneTotal`, live `Socket`).
    **Workers are removed from the registry on disconnect** — the dashboard needs
    a disconnect log to still show "offline/unresponsive" devices (see §5.3).
  - `ChunkManager` owns progress: `completedHashes` counter + `progress()`
    (`completedHashes / totalSpace`, 0–100). `totalSpace()` exposes the keyspace size.
  - Heartbeats arrive every ~1 s and carry `measuredRate` (worker-computed,
    hashes/s); `HeartbeatMonitor` force-closes sockets after 10 s of silence.
- **Worker** (`src/worker/`): `WorkerMain` → `NetworkClient`; heartbeat carries
  `(workerId, chunkId, hashesDone, rate)`. Sends hostname + core count in REGISTER.
  **Does not send OS/device info today** → protocol extension in §5.1.
- **Protocol**: binary, length-prefixed frames (`[len][type][fields]`) via
  `Protocol.java` / `MessageType.java` — fixed field layout per type.
- **Correctness gap for Bonus A**: `ChunkManager.addCompletedRange()` adds
  `end-start` to `completedHashes` on every accepted completion, and its own
  comment admits a range can complete twice (original + retry after expiry race).
  Bonus A requires progress "without double-counting overlapping or repeated
  work" → fix by computing progress from the **union (sweep)** of completed
  ranges, not an incremental counter (§5.2).

## 1. What the dashboard shows (official req → data source)

| Requirement | Source of truth (coordinator state, no fabrication) |
|---|---|
| IP, hostname, device type, conn status | `WorkerRegistry` (+ new `platform` field, §5.1) |
| Active cores per worker / total | `WorkerInfo.cores` (registered value = worker's `availableProcessors()`) |
| Health, last heartbeat, disconnected/unresponsive | `WorkerInfo.lastHeartbeatMs` vs `HeartbeatMonitor.HEARTBEAT_GRACE_MS`; new `ConnectionLog` |
| Per-worker + aggregate H/s | `WorkerInfo.measuredRate`; aggregate = sum over live workers |
| Keyspace % + bar | `ChunkManager.progress()` (union-based), `ChunkManager.totalSpace()`, new `completedSpace()` |
| Overall system health | state + counts of healthy/unhealthy/offline (derived) |

## 2. Architecture

```
Coordinator JVM (single process)
│
├─ core (unchanged): NetworkServer :9000 (binary TCP, workers)
│   ConnectionHandler → WorkerRegistry / ChunkManager / ResultManager
│
└─ NEW coordinator.dashboard package (read-only over core state):
    ├─ MonitorService          builds the full JSON snapshot (workers[], aggregate
    │                          hashrate, keyspace, state, health); holds a
    │                          ring buffer of aggregate-rate samples (last ~5 min)
    │                           and per-worker rate history (ring of 1/min)
    ├─ ConnectionLog           bounded FIFO of disconnect events
    │                          {id, host, ip, cores, status, lastSeen, reason, at}
    ├─ DashboardServer         com.sun.net.httpserver.HttpServer on :9090
    │   ├─ GET /                → static dashboard (embedded as a Java resource
    │   │                          string, no extra file to deploy)
    │   ├─ GET /api/status      → JSON snapshot (initial + polling fallback)
    │   └─ GET /ws              → RFC 6455 WebSocket (hand-rolled over
    │                            HttpExchange, JDK-only) pushing snapshot JSON
    │                            every 1 s to every open connection
    └─ wired in CoordinatorMain: MonitorService created before server.start();
        ConnectionHandler/Cleanup hooks: registry.register / cleanup call
        monitor.onConnected / monitor.onDisconnected; shutdownQuietly stops it
```

- **REST for initial state, WebSocket for real-time** (per spec §4). The browser
  loads `/api/status` first, then upgrades to `/ws`; on WS drop it retries with
  exponential backoff (0.5 s → 30 s cap) and, while disconnected, falls back to
  polling `/api/status` every 3 s so data stays fresh.
- **Coordinator stays the authoritative source**: the dashboard only *reads*
  `WorkerRegistry` / `ChunkManager` fields; it writes to nothing in the core path.
- **Ports**: workers stay on 9000 (default); dashboard on **9090** (configurable
  via a `DashboardPort` constant in `Configuration`, default 9090). Printed in the
  startup banner: `Dashboard: http://<this-host>:9090`.

## 3. UI (single-page, no framework)

`index` is one self-contained HTML file (inline CSS + vanilla JS, no CDN — works
offline / air-gapped LAN):

- **A. Overview cards**: Connected Workers, Active CPU Cores, Aggregate Hashrate
  (H/s), Keyspace Progress %, Overall System Health (Healthy / Degraded / Idle /
  Finished-Found / Finished-NotFound) with color coding.
- **B. Throughput**: large aggregate H/s number + Canvas line chart of aggregate
  H/s history (no libraries; 300-sample ring), formatted units (K/M H/s).
  Per-worker rates shown in the table and details view.
- **C. Workers table**: Worker | IP | Device Type | Active Cores | Hashrate |
  Status (Online/Offline) | Health (Healthy/Unhealthy/Stale) — sorted, live-updating.
  Row click → **D. Worker details panel**: hostname, IP, device type, core count,
  current chunk, last heartbeat (relative + absolute), status, hashrate mini-chart,
  total hashes reported.
- **E. Search progress**: animated progress bar, % (from real `progress()`),
  `searched / total` keyspace (counts + human-readable), found-candidate banner
  when finished.
- **Real-time behavior**: connection banner ("Live" green dot / "Reconnecting…"
  amber / "Data stale (last update Xs ago)" red — updates stop but UI keeps last
  values + stale badge); zero-worker and zero-throughput states render cleanly
  (0s, empty table with "no workers connected" row); offline/unresponsive devices
  are never shown green.

## 4. File plan

**New files** (`src/`):
| File | Purpose |
|---|---|
| `coordinator/dashboard/MonitorService.java` | JSON snapshot builder, rate-history ring buffers, aggregates, health derivation |
| `coordinator/dashboard/ConnectionLog.java` | Bounded disconnect-event log |
| `coordinator/dashboard/DashboardServer.java` | HttpServer routing (`/`, `/api/status`, `/ws`) |
| `coordinator/dashboard/Json.java` | Tiny JSON writer (strings/numbers/arrays/objects) — ~80 lines, no deps |
| `coordinator/dashboard/WsServer.java` | Minimal RFC 6455: Sec-WebSocket-Accept, text frames, ping/pong, close; per-conn sender thread |
| `coordinator/dashboard/DashboardPages.java` | The embedded HTML/CSS/JS (single large `public static final String HTML`) |
| `test/protocol/ProtocolTest.java` + `test/coordinator/*.java` | Plain-JDK test runner (see §6) |

**Modified files**:
| File | Change (all additive) |
|---|---|
| `common/MessageType.java` | (no change — we reuse existing types only) |
| `common/Message.java`, `common/Protocol.java` | **Optional worker-platform field**: extend `REGISTER` with `platform` string (OS name + arch, e.g. "Linux x86_64") for the Device Type column. Backward-compatible choice: read as optional 2nd string — **see §5.1 for the compatibility decision** |
| `coordinator/ConnectionHandler.java` | pass `platform` to `registry.register` (+2 lines); report connect/disconnect to `MonitorService` in `cleanup()` |
| `coordinator/WorkerInfo.java` | + `platform` field, + `disconnectedAtMs`/`exitReason` (set at cleanup) |
| `coordinator/ChunkManager.java` | `progress()` → exact union sweep over `completedRanges` (+ new `completedSpace()` returning union size). **Fixes the double-count the existing code comment admits.** No change to the lock or chunk lifecycle |
| `coordinator/CoordinatorMain.java` | construct `MonitorService` + `DashboardServer`, print URL banner, stop dashboard in `shutdownQuietly` |
| `common/Configuration.java` | + `dashboardPort` field (default 9090) exposed in `create()`/banner |
| `worker/WorkerMain.java` | send `platform` string in REGISTER (1 line) |
| `README.md` (new) | run instructions, dashboard URL, monitoring data definitions, architecture |

No new dependencies. No changes to hashing, cancellation, or fault-tolerance paths.

## 5. Key design decisions

### 5.1 Protocol change (device type) — minimal, backward-compatible
Add `platform` (OS name + arch) to `REGISTER` as a trailing UTF string.
`Protocol.parse(REGISTER)`: if extra bytes remain after hostname+cores, read the
optional string; otherwise default `"unknown"`. Old (unmodified) workers therefore
register as device type `unknown` — **old workers keep working unchanged**,
satisfying "do not break existing worker compatibility unless genuinely required".
The field is genuinely required for the "Device Type" column.

### 5.2 Progress without double-counting
`completedRanges` (TreeMap start→end) is the sole progress source. Progress
becomes: sweep-merge overlapping intervals, sum lengths, `/ totalSpace * 100`
(capped at 100). This is strictly more correct than the current
`completedHashes += end-start` (which double-counts a range completed twice in the
expiry race). `totalSpace` and chunk lifecycle are untouched.

### 5.3 Health model
Per worker: **Online** = in registry; **Health**:
- `Healthy` — heartbeat within `HEARTBEAT_GRACE_MS` (10 s, same constant as
  `HeartbeatMonitor`).
- `Unhealthy` — in registry but last heartbeat older than
  `2 × interval` (2 s) but under grace (transition state, amber).
- Worker removed → recorded in `ConnectionLog` with reason
  (`BYE` / `disconnected` / `missed-heartbeats`) and last known ip/host/cores/rate.
Dashboard table shows the last N (20) disconnected devices greyed with
Status=Offline — "disconnected/unresponsive workers" requirement.

### 5.4 Throughput
- Per worker: `WorkerInfo.measuredRate` (already maintained from HEARTBEAT and
  CHUNK_REQUEST — the worker-computed rate, not fabricated).
- Aggregate: Σ measuredRate of online workers; zero workers → `0 H/s`.
- History: `MonitorService` samples aggregate every 1 s into a fixed-size ring;
  per-worker history ring (1 sample/s, kept 5 min) for details mini-chart.

### 5.5 Security
- Read-only surface; binds on all interfaces (LAN demo) but exposes **no** control
  actions, no auth by design (same LAN trust as the cracker itself, documented).
- No path traversal (single fixed HTML string, no file system reads); JSON values
  escaped; WebSocket limited to text frames, 1 MiB frame cap, per-conn rate-limit
  (drop frame if client floods >10 msg/s), max 64 concurrent dashboard conns;
  server stops with the coordinator.

### 5.6 WebSocket design (JDK-only)
`HttpExchange` on `/ws`: validate `Upgrade` + compute `Sec-WebSocket-Accept`
(SHA-1(key + GUID) base64 — SHA-1 exists in the JDK solely for this use), switch
the underlying `Socket` to read frames: FIN/opcode parsing, masked client frames
(unmask), send unmasked text snapshots every 1 s, answer Ping/Pong, handle Close.
~200 lines, well-understood surface. If a connection dies, its broadcast is
dropped silently; the browser reconnects.

## 6. Tests (plain-JDK runner — no JUnit, matching "no unnecessary deps")

`src/test/` new tree with **one** `TestRunner` main that invokes static test
methods and prints PASS/FAIL + exit code; runnable via
`bash test.sh` (compiles everything with javac, runs tests, runs smoke checks).

Coverage (requirement → test):
1. **Worker registration** — `ConnectionHandler` REGISTER path puts worker in
   registry with id, IP, cores, platform.
2. **Worker disconnection** — simulated socket close → registry removal +
   `ConnectionLog` entry with reason; `handleDisconnect` reassigns chunk.
3. **Monitoring data accuracy** — `MonitorService` snapshot contains exact
   ip/hostname/cores/rate for fixture workers; aggregate = Σ; zero workers ⇒ 0.
4. **Per-worker throughput** — `measuredRate` flows into snapshot after HEARTBEAT
   dispatch; worker with rate 0 is 0 H/s.
5. **Aggregate throughput** — sum check; worker mid-disconnect excluded.
6. **Keyspace progress** — ChunkManager with N chunks completed → expected %;
   **double completion of same range (original + retry) counted once** (regression
   for §5.2); overlap of retried range; progress ∈ [0,100].
7. **WebSocket** — `WsServer` handshake correctness (accept key), frame encode/
   decode round-trip (masked client frame, ping/pong, close), broadcast reach,
   and JS-less reconnect contract (server pushes snapshot on connect first).
8. **Empty states** — snapshot with 0 workers: valid JSON, aggregates 0,
   progress 0, no exceptions.
9. **Dashboard integration** — spin real `HttpServer` on a random port; GET `/`
   returns HTML (200, contains marker); GET `/api/status` valid JSON with all
   required keys; upgrade a real client socket to WS and receive first snapshot
   within 2 s; server stop closes connections.

Also: build the **existing** project (`javac` all files) to prove no regressions.

## 7. Phasing (each phase verified before the next)

1. **Phase 1 — Core plumbing**: `Json`, `ConnectionLog`, `MonitorService`
   (snapshot from registry+chunks), progress union fix in `ChunkManager`.
   Verify: unit tests 3, 6, 8; existing code compiles & `printStatusLine` still works.
2. **Phase 2 — Server**: `DashboardServer` (HttpServer + routes + static HTML
   placeholder), `DashboardPages` full UI, wiring in `CoordinatorMain`,
   `Configuration.dashboardPort`. Verify: test 9 (REST + HTML serve), manual smoke.
3. **Phase 3 — Real-time**: `WsServer` + broadcast loop in `DashboardServer`
   (1 s), browser reconnect/stale handling. Verify: test 7, 9-WS part.
4. **Phase 4 — Protocol + worker**: `platform` in REGISTER (optional trailing
   field), `WorkerInfo`, `WorkerMain` one-liner, `ConnectionHandler` connect/
   disconnect hooks to MonitorService/ConnectionLog. Verify: tests 1, 2, 4, 5;
   old-worker-compat check (parse REGISTER without platform).
5. **Phase 5 — Polish & docs**: health states, stale UI banner, README
   (start instructions, URL, data definitions, config), `test.sh`, final
   end-to-end run (coordinator + 1–2 local workers) with screenshots-level
   verification of every table/card/chart.

## 8. Open questions for you

1. **Dashboard port 9090** (hard-coded default, printed in banner) — OK?
   Or should it be a `--port`-style CLI flag?
2. **Device Type via REGISTER extension** — the only protocol touch. Accepted?
   Alternative (zero protocol change): derive "device type" as OS-less
   `unknown` + hostname only. I recommend the extension (3 lines each side).
3. **Tests as plain-JDK `test.sh`** (no JUnit/Maven) to honor the JDK-only rule —
   OK? Or do you want JUnit 5 added despite the no-deps constraint?

— End of plan. Awaiting acceptance to start Phase 1.