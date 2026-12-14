# Task: Build a Flutter mobile app that acts as a WORKER in a Distributed SHA-256 Password Cracker

You are building a Flutter (Dart) mobile app. Its job is to run as a **worker** in an
existing distributed brute-force system. A separate **Coordinator** server (already
built, written in Java) listens on a TCP port, splits a huge keyspace of candidate
passwords into chunks, hands chunks to workers, and collects results.

Your mobile app connects to that coordinator over the network and behaves EXACTLY like a
worker in the reference implementation described below. Do not invent your own protocol.
Use the **exact** binary protocol, message layout, and state machine specified here, word
for word. If you get the byte layout wrong, the coordinator will reject you.

Read the whole prompt before writing code. Accuracy of the binary protocol matters more
than anything else.

**Scoring model — read this first:**

- **The MINIMUM that completes the mobile bonus is the simplest possible Flutter app
  that actually works as a worker** — a Dart/Flutter clone of the Java worker (`src/worker/`).
  "Works" means: it registers with the coordinator, receives chunks, hashes them with
  the exact keyspace algorithm (§6), reports `CHUNK_DONE`, keeps heartbeating, and
  reports `FOUND` when it hits the target. That is the acceptance test in §10. A bare
  minimal UI is 100% acceptable at this level — the protocol and worker behavior are
  what get graded, not the looks.
- **The bar to go above "acceptable" / to overachieve is extra worker behavior and
  extra features** (§11, "Stretch goals"). Anything beyond the minimum that makes this
  app a *proper mobile worker*—surviving backgrounding, auto-reconnect, session
  stats, chunk history—is rewarded, not penalized. The UI itself stays **simple**: a
  clean, readable screen at the §8 level is the target; no fancy design work
  (animations, charts, theming) is required or expected.
- Never sacrifice protocol correctness to chase extra features. Minimum first, extras
  on top. If you are short on time, stop after §10 passes.

---

## 1. Big picture

- One persistent TCP connection from the phone → Coordinator.
- First the app registers, gets back its worker identity + the job parameters (target
  hash, charset, password length).
- Then it enters a loop: ask for a chunk → either hash the assigned chunk and report it,
  or get "no work" and retry, or get "finished/abort" and stop.
- While working it sends a heartbeat every ~1 second, independently of hashing.
- The UI just shows: config, connection state, live stats, and the found password if any.

---

## 2. Tech stack & constraints

- Flutter app, Dart.
- Networking: use a **raw TCP socket** (`dart:io` → `Socket`). This is a plain TCP stream
  with a custom length-prefixed binary framing. Do NOT use HTTP, JSON, or WebSocket.
- SHA-256: use `package:crypto` (`import 'package:crypto/crypto.dart';`), or Dart's
  `dart:ffi` + platform `MessageDigest`. `package:crypto` is fine and simplest.
- Target: works on Android (and ideally iOS). The phone must be able to reach the
  coordinator's IP (same Wi‑Fi / local network).

---

## 3. Binary transport protocol (CRITICAL — follow exactly)

### 3.1 Framing

Every message on the wire is a **self-delimited frame**:

```
[ 4-byte payload length (big-endian, unsigned) ][ payload bytes ]
```

- `payload length` = number of bytes that follow, written as a **4-byte big-endian**
  integer (like Java's `DataOutputStream.writeInt`).
- `payload` = `[1-byte MessageType code][ fields... ]`
- A frame is rejected if its length is negative or implausibly large (coordinator caps at
  1 MiB; you can use the same bound).
- After writing length + payload, flush (the socket stream should send it; in Dart just
  `socket.add(bytes)` and the stream handles it).

So to SEND a message you build a `ByteData`/`List<int>`:
1. Build the payload: first byte = type code, then each field serialized in the exact
   order for that type (see §4).
2. Prefix it with the payload length as a 4-byte big-endian int.
3. Write the result to the socket.

To RECEIVE a message:
1. Read 4 bytes → big-endian unsigned int = L.
2. Read exactly L bytes.
3. First of those L bytes = type code; the rest = fields for that type.

You **must** buffer incoming bytes in a growable list and only parse when a full frame
is present (you will never get a whole frame in one `onData`). Maintain a receive buffer
and a parse loop.

### 3.2 Java `DataOutputStream`/`DataInputStream` field encodings

The reference uses Java `DataOutputStream`/`DataInputStream`. Replicate these exactly:

- **`writeInt` / `readInt`** → 4 bytes, big-endian, signed 32-bit.
- **`writeLong` / `readLong`** → 8 bytes, big-endian, signed 64-bit.
- **`writeByte` / `read()`** → 1 byte. (Boolean is sent as a byte: `1` = true, `0` = false.)
- **`writeUTF(s)` / `readUTF()`** → Java modified UTF‑8 with a **2-byte big-endian length
  prefix** (length = number of encoded bytes, 0..65535).
  - In Dart/UTF‑8 this is easy: `encodeUtf8` the string (`utf8.encode(s)`), then prepend
    the 2-byte big-endian length of that byte array. Standard UTF‑8 output equals Java's
    modified UTF‑8 for all normal text (worker ids, hostnames, hex digests, candidate
    passwords) — none of the strings used here contain characters where they differ.
  - Helper you should implement:
    ```dart
    import 'dart:convert';
    import 'dart:typed_data';

    void putUtf8(List<int> out, String s) {
      final b = utf8.encode(s);
      if (b.length > 65535) throw 'utf too long';
      out..add((b.length >> 8) & 0xff)..add(b.length & 0xff);
      out.addAll(b);
    }

    // returns (string, bytesConsumed)
    (String, int) readUtf8(List<int> buf, int off) {
      final len = ((buf[off] & 0xff) << 8) | (buf[off + 1] & 0xff);
      final s = utf8.decode(buf.sublist(off + 2, off + 2 + len));
      return (s, 2 + len);
    }
    ```
- All integers are **big-endian** (network order).

### 3.3 Small byte helpers (recommended)

```dart
void putInt32BE(List<int> out, int v) {
  out..add((v >>> 24) & 0xff)..add((v >>> 16) & 0xff)
     ..add((v >>> 8) & 0xff)..add(v & 0xff);
}

void putInt64BE(List<int> out, int hi, int lo) {
  // hi/lo are the two 32-bit halves of the 64-bit value:
  //   int hi = (v >> 32) & 0xffffffff as int,  lo = v & 0xffffffff as int
  putInt32BE(out, hi);
  putInt32BE(out, lo);
}
void putLong(List<int> out, int v) {
  putInt64BE(out,
      ((v >> 32) & 0xffffffff) as int, (v & 0xffffffff) as int);
}
```
Dart ints are 64-bit on the VM; this representation is safe for values used here
(chunk ids, indices, hash counts fit comfortably).

---

## 4. Message catalogue (type code → fields, in exact order)

| #   | Name            | Code | Direction            | Fields (in this exact order)                          |
|-----|-----------------|------|----------------------|--------------------------------------------------------|
| 1   | `REGISTER`      | 1    | Worker → Coordinator | STRING hostname; INT cores                              |
| 2   | `REGISTER_ACK`  | 2    | Coordinator → Worker | STRING workerId; STRING targetHex; STRING charset; INT length |
| 3   | `CHUNK_REQUEST` | 3    | Worker → Coordinator | STRING workerId; LONG measuredRate                      |
| 4   | `CHUNK_ASSIGN`  | 4    | Coordinator → Worker | LONG chunkId; LONG start; LONG end                      |
| 5   | `NO_WORK`       | 5    | Coordinator → Worker | *(no fields)*                                           |
| 6   | `HEARTBEAT`     | 6    | Worker → Coordinator | STRING workerId; LONG chunkId; LONG hashesDone; LONG rate |
| 7   | `CHUNK_DONE`    | 7    | Worker → Coordinator | STRING workerId; LONG chunkId                           |
| 8   | `FOUND`         | 8    | Worker → Coordinator | STRING workerId; LONG chunkId; STRING candidate         |
| 9   | `ABORT`         | 9    | Coordinator → Worker | STRING candidate; STRING foundBy                        |
| 10  | `FINISHED`      | 10   | Coordinator → Worker | BOOL found (1 byte: 1=true, 0=false)                    |
| 11  | `BYE`           | 11   | Worker → Coordinator | STRING workerId                                         |

Field encodings per the table in §3.2 (STRING = `writeUTF`, INT = 4-byte BE, LONG = 8-byte
BE, BOOL = 1 byte).

Concrete serialization (payload only; remember to prefix with 4-byte length when sending):

- REGISTER:       `[1]` + utf8(hostname) + int32(cores)
- REGISTER_ACK:   `[2]` + utf8(workerId) + utf8(targetHex) + utf8(charset) + int32(length)
- CHUNK_REQUEST:  `[3]` + utf8(workerId) + int64(measuredRate)
- CHUNK_ASSIGN:   `[4]` + int64(chunkId) + int64(start) + int64(end)
- NO_WORK:        `[5]`
- HEARTBEAT:      `[6]` + utf8(workerId) + int64(chunkId) + int64(hashesDone) + int64(rate)
- CHUNK_DONE:     `[7]` + utf8(workerId) + int64(chunkId)
- FOUND:          `[8]` + utf8(workerId) + int64(chunkId) + utf8(candidate)
- ABORT:          `[9]` + utf8(candidate) + utf8(foundBy)
- FINISHED:       `[10]` + byte(found ? 1 : 0)
- BYE:            `[11]` + utf8(workerId)

Notes:
- `measuredRate` (in CHUNK_REQUEST and HEARTBEAT) is how many hashes/second this worker is
  producing. Send `0` until you have at least ~1 s of timing data (see §6).
- In HEARTBEAT, when you have no active chunk, send `chunkId = -1`.
- targetHex is the 64-char lowercase hex SHA‑256 digest. Parse it to 32 bytes for
  comparison.

---

## 5. Worker state machine (follow this order exactly)

Let `NO_WORK_RETRY_MS = 500`, `CONNECT_TIMEOUT_MS = 5000`, `ACK_TIMEOUT_MS = 10000`.

### Step 1 — Connect
Open a TCP socket to (configHost, configPort) with a 5 s connect timeout. On failure show
an error in the UI and stop (user can retry).

### Step 2 — Send REGISTER
Immediately after connecting, set up your incoming-message handler and then send:
```
REGISTER(hostname, cores)
```
- `hostname`: the device name. On a phone you can send any stable identifier, e.g. the
  device model or a random tag. Keep it short and ASCII (it goes through writeUTF).
- `cores`: number of CPU threads you will use for hashing (see §7). Report the number you
  actually use (e.g. `Isolate.available` or your worker count). This value is informational.

### Step 3 — Wait for REGISTER_ACK (bounded, 10 s)
The ack contains your job. Store:
- `workerId`  (STRING)  — use this in every message you send from now on.
- `targetHex` (STRING)  — parse to `targetBytes` (32 bytes) via hex→bytes.
- `charset`   (STRING)  — the set of allowed characters, in order (e.g. `abcdefghijklmnopqrstuvwxyz0123456789`).
- `length`    (INT)     — password length (e.g. 5).

If no ack within 10 s, treat registration as failed: close and stop (show error).

### Step 4 — Start the heartbeat timer
Every **1000 ms**, on its own scheduler (independent of hashing), send:
```
HEARTBEAT(workerId, currentChunkId, totalHashed, measuredRate)
```
- `currentChunkId`: the chunk you are currently working, or `-1` if idle.
- `totalHashed`: total hashes processed since startup (monotonically increasing).
- `measuredRate`: `totalHashed * 1000 / (nowMs - startMs)`, or `0` if < 1 s elapsed.
Keep this timer running even while CPU is fully hashing — a phone may throttle, so just
keep sending; the timer must never be blocked by hashing work.

### Step 5 — Work loop (repeat until finished/aborted/disconnected)
Loop:
1. Send `CHUNK_REQUEST(workerId, measuredRate)`.
2. Wait for the coordinator's reply (one of: CHUNK_ASSIGN / NO_WORK / FINISHED). Don't spin
   hot — wait on your received-message queue.
3. Branch:
   - **FINISHED** → stop (see Step 6). Note the `found` flag for the UI.
   - **NO_WORK** → sleep 500 ms, then go back to (1). (NOT an exit condition.)
   - **CHUNK_ASSIGN(chunkId, start, end)** → hash the global key-space range
     `[start, end)` (start inclusive, end exclusive). After the range is fully processed
     (or aborted):
       - If you **found** the matching candidate → send `FOUND(workerId, chunkId, candidate)`
         **at most once** (guard with a flag so you never send two FOUND). Then return to loop.
         (You can stop requesting work after FOUND; the coordinator will send ABORT/FINISHED.)
       - Otherwise → send `CHUNK_DONE(workerId, chunkId)` and return to loop.
     Set `currentChunkId = -1` after you finish reporting the chunk.

### Step 6 — Clean shutdown
Stop the heartbeat timer, stop hashing, then send `BYE(workerId)` and close the socket.

### Inbound messages at any time
While working, you can receive these at any point (handle in your message dispatcher):
- **REGISTER_ACK** → handled in Step 3.
- **ABORT(candidate, foundBy)** → *the password was found (by this or another worker).*
  Stop hashing **immediately** (set a cancellation flag your hash loop checks often). Show
  "Password found: {candidate}". You will then likely get FINISHED.
- **CHUNK_ASSIGN / NO_WORK** → consumed by the work loop.
- **FINISHED** → terminal; go to Step 6.
- **Unexpected/duplicated** → ignore gracefully (don't crash), just log it.
- **Disconnect from coordinator** → treat as terminal: stop hashing, stop heartbeats.

---

## 6. Key-space algorithm (CRITICAL — must match exactly)

The whole search space is the integer interval `[0, N^L)` where `N = charset.length()`
and `L = passwordLength`. A candidate is the **base-N** (mixed-radix) representation of a
global integer index, using the charset as the "digits" (charset position 0 = first
character).

- `indexToString(index, charset, length)` — index → candidate string:
  ```dart
  String indexToString(int index, String charset, int length) {
    final n = charset.length;
    final out = List.filled(length, '');
    var i = index;
    for (var p = length - 1; p >= 0; p--) {
      out[p] = charset[i % n];
      i = i ~/ n;
    }
    return String.fromCharCode(...out); // or String.fromCharCodes
  }
  ```
- `odometerIncrement(candidate, charset)` — next candidate in O(1) amortized (advance the
  last "digit" with carry), or `null` if `candidate` is the very last string (all last
  charset char). Use this to walk the range instead of re-computing each index:
  ```dart
  String? odometerIncrement(String candidate, String charset) {
    final n = charset.length;
    final chars = candidate.split('');
    for (var i = chars.length - 1; i >= 0; i--) {
      final pos = charset.indexOf(chars[i]);
      if (pos + 1 < n) { chars[i] = charset[pos + 1]; return chars.join(); }
      chars[i] = charset[0];
    }
    return null;
  }
  ```

**Hashing loop for an assigned range `[start, end)`:**
```
candidate = indexToString(start, charset, length)
for index in [start, end):
    digest = SHA256( UTF8bytes(candidate) )
    if digest == targetBytes (constant-time compare):   // candidate matches
        → this is the answer; report FOUND; stop.
    if (index - start + 1) % 5000 == 0 and (aborted or cancelled):   // checkpoint
        → record hashes, stop.
    candidate = odometerIncrement(candidate, charset)
after loop: record (end - start) hashes processed
```
Important details:
- SHA‑256 is computed over the **UTF‑8 bytes of the candidate string** (e.g. `sha256.convert(utf8.encode(candidate)).bytes`).
- Compare digests in **constant time** (or, for a mobile worker, a straight `==` on the
  32-byte arrays is acceptable; the reference uses constant-time compare).
- Checkpoint every **5000** iterations so an ABORT/cancel stops a busy loop quickly.
- Only **one** candidate per run should be reported (guard with an atomic/bool flag).

Work out a sanity example with the default charset `a...z0...9`, length 5:
- index 0 → `"aaaaa"`, the last index (N^5−1) → `"99999"`.

---

## 7. Concurrency on the phone (be pragmatic — keep it simple)

The Java reference uses a thread pool sized to the core count. On a phone, do the
**simplest** thing that works and is CPU-friendly:

- **Simplest / recommended:** run the hashing sequentially in Dart on the UI-isolate or,
  better, in a **single background `Isolate`** (so the UI stays responsive). One candidate
  at a time is fine for a demo worker. Use `dart:isolate` (`Isolate.run` / `SendPort`), or
  compute in a `compute()`-style isolate, and report back hashesDone / FOUND / DONE / cancel.
- **Optional speedup:** spawn `n` isolates (n = a small number like 2–4, or
  `Platform.numberOfProcessors`). Split `[start, end)` into `n` contiguous sub-ranges,
  one isolate each, sharing the same ABORT flag. This mirrors the reference. Use only if
  you want more throughput; a single isolate fully satisfies the requirements.
- Set your heartbeat `cores`/reported thread count to whatever you actually run.
- `measuredRate`: `totalHashed * 1000 / elapsedMs`; send `0` until ≥ 1000 ms have elapsed.

Because a phone may be throttled/backgrounded, add a **WakeLock** and **foreground
notification / ForegroundService** (Android) if the app is expected to run long in the
background. For a minimal version, a plain foreground activity is acceptable — just
note this limitation.

---

## 8. UI requirements (simple and acceptable — this is the required level)

One screen is enough. Include:

- **Config section** (shown before connecting):
  - Coordinator **host** (IP/hostname), text field. (Default placeholder: coordinator IP.)
  - Coordinator **port**, default `9000`.
  - A **Connect** button.
- **Status section** (live):
  - Connection state: `Disconnected` / `Connecting…` / `Connected` / `Registered as {workerId}` /
    `Aborted` / `Finished`.
  - Job info once registered: target hex, charset, length.
  - Live worker stats, updated ~1×/sec: current chunk id, `hashes done` (total),
    `rate` (hashes/sec).
  - A big highlight banner when the **password is found**: show the candidate and
    "found by {workerId}".
  - A **Disconnect / Stop** button.
- Use a `TextEditingController`/timer to refresh a small stats panel every second from the
  worker's counters.
- Keep it plain and functional: clear labels, readable text, an obvious connect/stop
  button, an unmistakable found-password banner. Simple and acceptable looks are the
  requirement — no fancy theming, animations, or charts are needed.

---

## 9. Robustness / edge cases

- **Receive buffering:** always keep a growing byte buffer and parse as many complete
  frames as available; never assume one frame == one `onData`.
- **Malformed frame / unknown type code:** log and (for fatal framing) mark the
  connection as closed; don't crash the app.
- **Coordinator disconnect:** stop hashing, stop heartbeat, mark state = terminal.
- **Reconnect:** optional. If you implement it, re-run the whole sequence from Step 1
  (fresh socket → REGISTER → ACK) — the coordinator expects one registration per
  connection (a duplicate REGISTER on the same connection is ignored but resets are clean).
- **Backgrounding:** keep the socket alive as long as possible (foreground service /
  wake lock on Android). If the socket dies while backgrounded, let the user resume.
- **Large chunk ranges:** `end - start` fits in an int; never let `measuredRate` or
  counters overflow 64-bit (they won't in practice).

---

## 10. Reference defaults (for testing with the coordinator)

- Coordinator default port: **9000**.
- Default charset: `abcdefghijklmnopqrstuvwxyz0123456789`
- Default password length: **5**
- Example target (the coordinator's default test target, SHA‑256 of a 5-char lowercase+digits
  password): `dd77d2afa39ca78fa21f13d09673f1621bd5940ef8cef32166025dbe8457617b`
  (The app reads the real target/charset/length from REGISTER_ACK, so you never hardcode
  these — they come over the wire. The defaults are only for a quick manual test.)

**Acceptance test:** run the Coordinator on the machine, run the mobile app on a phone on
the same network, enter the coordinator's IP and port 9000, press Connect. The phone must
register, start receiving chunks, show rising hash counters and rate, and eventually (for
the 5-char default) report the matching password via FOUND and display it.

---

## 11. Stretch goals (OPTIONAL — the difference between "acceptable" and "excellent")

Everything in §10 is the complete minimum. Do **not** start these until §10 passes.
Each item below is optional and additive; pick as many as time allows. The goal is for
the phone to behave like a *real, permanent member of the cluster* — a proper mobile
worker, not just a demo. The UI stays at the simple §8 level; none of these are
design work.

### 11.1 Behave like the real Java worker in every situation

- **Auto-reconnect:** if the socket drops or heartbeats stop arriving, back off
  (0.5 s → 1 s → 2 s → … cap ~10 s) and run the full sequence again from
  Step 1 (fresh socket → REGISTER → ACK). The coordinator treats every new socket as
  a fresh registration, so this is safe. Show "Reconnecting…" in the UI while retrying.
- **Survive backgrounding (Android):** acquire a **WakeLock** and run a
  **foreground Service / foreground notification** (e.g. `flutter_foreground_task`
  or `flutter_local_notifications` + `wakelock_plus`) so the OS does not kill the
  hashing or drop the socket when the screen locks. For iOS, note the limitation in
  the README instead.
- **Keep heartbeats honest under throttle:** if the platform throttles the app,
  prefer dropping hashes (slower rate → smaller future chunks, which the coordinator
  handles naturally) over dropping heartbeats — a dead heartbeat loses the phone's
  chunks and makes it look crashed.
- **Mid-search behavior:** re-requesting work after losing a connection must not
  corrupt progress — the coordinator reassigns anything in flight, so the phone
  should just re-register and keep going, exactly like a Java worker that crashed
  and was relaunched.
- **Graceful STOP:** the Stop button cancels hashing, sends BYE, and closes the
  socket cleanly — the coordinator should see a clean disconnect, not a reset.

### 11.2 Extra features (nice-to-have, in this order of value)

1. **Session stats:** total hashes this session, wall time, % of the chunk
   currently completed, and a simple **ETA estimate** for the remaining keyspace
   (totalSpace comes from the charset/length in REGISTER_ACK; your rate is known).
2. **Chunk history:** a scrollable list of the phone's past chunks
   (chunkId, range, hashes done, time taken) with live progress on the current one
   (a progress bar inside the chunk card).
3. **Config persistence:** remember the last host/port between launches
   (`shared_preferences`).
4. **Test-hash mode:** a "self-test" button that hashes a fixed candidate and shows
   its SHA-256, so a student can verify their crypto path against the known default
   target from §10 before connecting to a real coordinator.
5. **Worker identity display:** show the assigned `workerId`, the target hash,
   charset, and length right after registration (a "job details" card).
6. **Battery/thermal awareness:** show a warning badge if the device is
   throttling (rate dropping while the phone is hot/charging state changes);
   optionally slow down to fewer isolates.

Anything else is fair game as long as §3–§6 are untouched. The one rule holds for
all extras: **the byte layout on the wire never changes** — all extras are
local to the app.

---

## 12. Deliverables

1. A runnable Flutter project (`flutter create sha_worker`), with the worker logic
   cleanly separated from UI:
   - `lib/protocol.dart` — frame codec + all message (de)serialization (the byte layout
     above, exactly).
   - `lib/keyspace.dart` — `indexToString`, `odometerIncrement`, hex→bytes.
   - `lib/worker.dart` — connection state machine, work loop, heartbeat, hashing
     (isolate(s)), result handling.
   - `lib/main.dart` + a home screen widget (config + live status, the plain §8 design).
2. `pubspec.yaml` adding `crypto` (and, if used, `wakelock_plus` /
   `flutter_local_notifications` / `flutter_foreground_task` / `shared_preferences`
   for long background runs and the §11.2 extras).
3. A short `README.md`: how to build/install, how to connect to the coordinator,
   which stretch goals (§11) were implemented, and the
   known limitation about phone backgrounding.
4. Ensure **all integers are big-endian**, **strings use the 2-byte-length-prefixed UTF‑8
   (writeUTF) format**, and **every message you send is prefixed with the 4-byte BE length**.

Nail the protocol exactly first — one reliable worker with the simple §8 UI that
passes §10 is a complete bonus. Everything in §11 is how you go above "acceptable".
