# Real-Time Web Dashboard (Bonus A)

Live monitoring UI for the Distributed SHA-256 Password Cracker. Served by the
**Coordinator** on a dedicated port; the worker TCP protocol is untouched.

## Quick start

Run the coordinator as usual (from the repository root):

```
javac -d build $(find src -name '*.java')
java -cp build coordinator.CoordinatorMain
```

When it prints:

```
[dashboard] listening on http://0.0.0.0:9001/
```

open **http://<coordinator-host>:9001/** in a browser.

Run multiple workers against the same coordinator to see each device as its
own row with live hashrate.

## Ports

| Port | Purpose                          |
|------|----------------------------------|
| 9000 | Worker binary protocol (unchanged) |
| **9001** | Dashboard HTTP + WebSocket (new) |

The dashboard port is a constant: `DashboardServer.DASHBOARD_PORT`.

## What it shows

- **Overview cards** — coordinator state, worker count, total cores,
  aggregate hashrate (H/s), keyspace progress %.
- **Progress bar** — union of *completed* chunk ranges over the total keyspace
  (no double counting, even for retried chunks).
- **Aggregate hashrate chart** — 300-sample history (5 minutes at 1 s tick),
  Canvas-rendered, no JS libraries.
- **Workers table** — id, hostname, IP, device type, cores, live hashrate,
  status, health (`healthy` / `unhealthy` when the last heartbeat is > 5 s old).
- **Worker detail panel** — click a row for its mini hashrate chart and
  extra counters (current chunk, total hashes, last heartbeat).
- **Disconnected workers table** — the 20 most recently dropped workers with
  their final rate and disconnect time/reason.
- **Password Found banner** — the moment a worker's match is accepted, a
  prominent green banner appears at the top with the plaintext password, the
  time it was found, a copy-to-clipboard button, and an in-browser
  **verification** (SHA-256(found) == target digest) so the result is provable
  right on the page. Uses `crypto.subtle` when available, otherwise a pure-JS
  SHA-256 (works over plain HTTP), validated against RFC 6234 test vectors.

## Data endpoints

| Endpoint      | Description                                          |
|---------------|------------------------------------------------------|
| `GET /`        | Dashboard page (served from `web_dashboard/`)        |
| `GET /app.js`, `/style.css` | Static assets                        |
| `GET /api/status` | JSON snapshot (also used as REST polling fallback) |
| `GET /ws`      | WebSocket upgrade — pushes a snapshot every 1 s      |

The browser JS opens `/ws` first; if the connection drops it retries with
exponential backoff (1 s → 30 s) and falls back to polling `/api/status`
every 3 s, showing a "stale data" pill while in fallback mode.

### Snapshot JSON (abridged)

```json
{
  "serverTime": 1733…,
  "state": "RUNNING",
  "foundCandidate": null,        // plaintext password once found, else null
  "targetDigest": "fd5f…",      // SHA-256 target (hex) for in-browser verification
  "totalSpace": 60466176,
  "completedSpace": 12345000,
  "progress": 20.42,
  "foundCandidate": null,
  "aggregates": { "workerCount": 2, "everConnected": 2,
                  "totalCores": 16, "hashrate": 612345,
                  "unhealthyCount": 0 },
  "workers": [
    { "id": "worker-1", "hostname": "…", "ip": "…",
      "deviceType": "worker-1", "cores": 8, "hashrate": 306122,
      "status": "online", "health": "healthy",
      "lastHeartbeatMs": 0, "currentChunkId": 123,
      "hashesDoneTotal": 9876543,
      "rateHistory": [ts, hps, ts, hps, …] }
  ],
  "aggregateHistory": [ts, hps, …],
  "disconnected": [
    { "id": "worker-1", "hostname": "…", "ip": "…", "cores": 8,
      "lastRate": 300112, "disconnectMs": 0, "reason": "…" }
  ]
}
```

`rateHistory` / `aggregateHistory` are flat `[ts, value, …]` pairs at 1 s
resolution, capped at 300 samples.

## Architecture

```
Coordinator (port 9000, protocol untouched)
  ├── WorkerRegistry ─┐
  ├── ChunkManager ───┼──► dashboard.MonitorService (1 s tick)
  └── CoordinatorState┘        │ snapshot()
                                ▼
                      dashboard.DashboardServer (port 9001)
                        ├── GET routes → web_dashboard/ files + /api/status
                        └── /ws → dashboard.WsServer (RFC 6455)
                                      1 s broadcast to all clients
```

All dashboard logic lives in `src/coordinator/dashboard/`:

| File               | Role                                                        |
|--------------------|-------------------------------------------------------------|
| `MonitorService`   | 1 s tick: reads registry/chunks/state, tracks history rings, detects disconnects by diffing registry membership |
| `DashboardServer`  | Plain `ServerSocket` + minimal HTTP/1.1 (GET/upgrade), static file serving, WS client registry, 1 s broadcast |
| `WsServer`         | Hand-rolled RFC 6455: handshake (SHA-1 + Base64 accept), masked client frames, ping/pong, close, 1 MiB frame cap |
| `Json`             | Hand-rolled JSON writer (escaped strings, sub-builder splice) |

The dashboard is **read-only**: it never calls anything on the worker
protocol path and modifies no coordinator state. The only core-file change
is `CoordinatorMain`, which constructs/stops the dashboard alongside the
existing components, and — after a **FOUND** verdict — keeps the process
parked instead of exiting so the result stays visible in the browser at any
time (on **FINISHED_NOT_FOUND** the coordinator shuts down as before;
Ctrl+C ends the process in the FOUND case). No worker or protocol class was
changed.

## Limitations

- **Device Type** column shows the worker id (`worker-1`, `worker-2`, …) —
  the worker protocol does not carry OS/hardware info, and per the requirement
  no protocol changes were made.
- No authentication (intended for a trusted LAN; the coordinator itself has
  none either).
- No unit tests for the dashboard (verified by live smoke test: compile,
  HTTP endpoints, WS handshake + periodic broadcast, real worker connect and
  disconnect).

## Verification performed

- `javac` clean over the whole `src/` tree.
- `curl /api/status`, `GET /`, `/app.js`, `/style.css` → 200 with correct
  content types.
- Raw RFC 6455 client: `101 Switching Protocols` with correct
  `Sec-WebSocket-Accept`, first text frame = full snapshot, second frame
  after ~2 s = periodic broadcast.
- Live worker (8 cores, ~320k H/s): appeared online/healthy with growing
  `rateHistory` and progress; after being killed it moved to the
  disconnected table with `lastRate` and reason, and aggregates dropped to 0.
- Result banner: live `/api/status` now carries `targetDigest` +
  `foundCandidate`; the in-browser SHA-256 verifier (pure-JS fallback) was
  executed against RFC 6234 vectors — `""`, `abc`, `99999` (the default
  target), a 2-block input, and the 1M-char "…" stress all match.
