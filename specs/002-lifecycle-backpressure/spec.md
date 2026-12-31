# Spec 002: Lifecycle Hardening, Backpressure & Admission Control (Week 2)

**English** | [简体中文](spec.zh-CN.md)

**Milestone**: Week 2  
**Goal**: Prove that FluxGate maintains bounded per-session memory and bounded admitted-stream concurrency under slow consumers, upstream stalls, client cancellations (including pre-TTFT and post-`role` waits), burst load, and repeated fault injection—returning active connections, in-flight slots, and open FDs to baseline every time.

*(Scope honesty: `max_in_flight` bounds admitted upstream-bound streams after client request validation; per-session memory is bounded by header/body/chunk/event caps plus `request_read_timeout_ms`. A separate unauthenticated pre-admission TCP accept cap is outside Week 2 scope.)*

---

## 1. Scope

### In Scope (Week 2)
Builds directly on the completed Week 1 single-threaded `boost::asio::io_context` proxy (`include/fluxgate/`, `src/`, `tools/mock_upstream/server.py`, `tests/e2e/test_streaming_proxy.py`):

1. **Hardened Request State Machine, Single Response Owner & Admin Endpoints**:
   - Extend `Session::State` with `Admitting` between `ReadingClientRequest` and `ConnectingUpstream` (matching `docs/DESIGN.md` §3.3).
   - Keep `GET /healthz` 100% unchanged (`200 OK`, exact JSON `{"status":"ok"}`, bypasses admission control).
   - Add read-only **`GET /stats`** (bypasses admission control; non-`GET` methods return `405 Method Not Allowed` with `Allow: GET`; `HEAD /stats` returns `405` with `Allow: GET` and no body) returning live connection, in-flight, admission rejection, close-reason, and process open-FD diagnostics.
   - **Single response owner**: `Session` maintains an exclusive pre-commit response claim (`response_claimed_`) and terminal close guard (`closed_`). Every pre-commit response (`200`, `400`, `404`, `405`, `408`, `413`, `417`, `429`, `431`, `502`, `504`, or upstream `relay()`) and downstream streaming commit MUST pass through one exclusive owner so a timeout handler and a resumed coroutine can NEVER both write to `downstream_` or both advance state.
   - **Safe shared ownership**: `Server` shares `AdmissionController` and `GatewayStats` with `Session` via `std::shared_ptr`. Every async timer, resolver, and disconnect-watcher callback captures `std::shared_ptr<Session>` so `Session` stays alive until all callbacks complete—even after `run()` exits or `Server::stop()` runs.

2. **Phase Timeouts, Cumulative Deadlines, DNS Independence & Stale-Callback Guards**:
   - Use a `TimerPhase` enum (`None`, `RequestRead`, `FirstResponse`, `StreamIdle`, `DownstreamWrite`) paired with a monotonic `std::uint64_t timer_generation_` on a single `boost::asio::steady_timer` per session:
     - **`--request-read-timeout-ms`** (default `10000` ms): single cumulative deadline covering `ReadingClientRequest` from connection accept through complete client request headers and body.
       - On expiry while `!closed_ && !response_claimed_`: claim `response_claimed_ = true`, check recognizable partial `HEAD ` prefix (first up to 5 buffered bytes == `"HEAD "`, or already-parsed `method == head`) to suppress body per RFC 9112 §6.3, cancel pending downstream read (`downstream_.cancel()`), and initiate `408 Request Timeout` JSON error (`type: "invalid_request_error"`, `Connection: close`) guarded by `downstream_write_timeout_ms`, closing with `CloseReason::RequestReadTimeout`. For a silent connection (0 bytes received), `head_request_` is `false` and the JSON body is sent.
     - **`--first-response-timeout-ms`** (default `30000` ms): **one absolute cumulative deadline** (`first_response_deadline_ = now + first_response_timeout_ms`) armed with `TimerPhase::FirstResponse` when entering `ConnectingUpstream` and remaining armed across `ConnectingUpstream` -> `SendingUpstreamRequest` -> `WaitingUpstreamHeaders` until final non-`1xx` upstream headers are completely received. It MUST NOT be reset or extended by interim `1xx` responses, DNS resolution, or multi-endpoint `async_connect` attempts.
       - On expiry while `!closed_ && !response_claimed_`: claim `response_claimed_ = true`, transition to `RejectingPreCommit`, logically disable the disconnect watcher (without calling socket-wide `downstream_.cancel()`), cancel `resolver_`, close `upstream_`, **release the `InFlightGuard` immediately**, and initiate `504 Gateway Timeout` JSON error (`type: "gateway_error"`, `Connection: close`) guarded by `downstream_write_timeout_ms`, closing with `CloseReason::UpstreamTimeout`.
       - **DNS cancellation independence**: Because `boost::asio::ip::tcp::resolver::async_resolve` runs blocking `getaddrinfo()` on an internal Asio thread and `resolver_.cancel()` cannot preempt an already-executing lookup, `504` initiation, `InFlightGuard` release, and `close_once()` MUST NOT wait for a stuck `async_resolve` to resume. When a late `async_resolve` completion eventually arrives, it checks `closed_ || response_claimed_`, discards the result immediately, and lets `shared_ptr<Session>` release cleanly. Document explicitly that shutdown/FD recovery guarantees apply to all sockets/admission slots immediately upon `close_once()`, while an OS-blocked `getaddrinfo()` thread finishes asynchronously (numeric loopback endpoints used in E2E tests do not block DNS; add a deterministic delayed-resolver unit test using an injectable resolver interface!).
     - **`--stream-idle-timeout-ms`** (default `15000` ms): armed as `TimerPhase::StreamIdle` around **every underlying upstream socket read (`read_more`)** during both pre-commit `relay()` body reads and post-commit `Streaming` body reads (so one `read_slice()` performing multiple `read_more()` calls renews the idle deadline on each successful socket read, including reads containing only HTTP chunk framing metadata; incomplete SSE events remain bounded by `max_sse_event_bytes`).
       - **Explicit suspension during downstream writes**: Disarm `TimerPhase::StreamIdle` (incrementing `timer_generation_` + `timer_.cancel()`) BEFORE initiating any downstream `async_write` in `Streaming`, and arm a fresh `TimerPhase::StreamIdle` deadline when the next upstream read wait begins.
       - Expiry during pre-commit `relay()`: claim `response_claimed_ = true`, disable disconnect watcher, close `upstream_`, release `InFlightGuard`, send `504 Gateway Timeout` JSON error (`type: "gateway_error"`), close with `CloseReason::UpstreamTimeout`.
       - Expiry during post-commit `Streaming`: call `close_once(CloseReason::StreamIdleTimeout)` immediately, initiating **no further** downstream terminal writes (`0\r\n\r\n` or `[DONE]`).
     - **`--downstream-write-timeout-ms`** (default `10000` ms): armed as `TimerPhase::DownstreamWrite` around **every** downstream write: `async_write_header` in `WritingDownstreamHeaders`, every SSE chunk write and the final `0\r\n\r\n` chunk write in `Streaming`, and every `send_buffered()` write (including `408`/`429`/`504`/admin responses).
       - On expiry: call `close_once(CloseReason::DownstreamWriteTimeout)` immediately (closing both sockets and initiating **no further** terminal writes; bytes already accepted by the kernel or previously forwarded `[DONE]` cannot be retracted).
   - **Queued I/O resumption & close-reason precedence invariants**:
     - Every coroutine resumption after ANY `co_await` MUST check `if (closed_ || response_claimed_) co_return;` before processing bytes, advancing state, admitting, or initiating another I/O operation (preventing a queued successful `async_read_some` from racing with an active `408`/`504` timeout writer!).
     - Every timer arm AND every timer disarm MUST increment `timer_generation_` and call `timer_.cancel()` (never deprecated `timer_.cancel(ec)`), wrapped in `try/catch` inside `noexcept` teardown.
     - Timeout handlers MUST check `if (closed_ || timer_phase_ != expected_phase || timer_generation_ != expected_gen) return;` before acting.
     - **Close-reason precedence**: If writing a `408`/`429`/`504` (or any `send_buffered()`) response hits `downstream_write_timeout_ms`, `CloseReason::DownstreamWriteTimeout` wins the terminal `close_reasons` bucket (other write socket errors record `CloseReason::DownstreamError`), while admission rejection counters (`rejected_in_flight_total` / `rejected_rpm_total`) retain their original rejection counts.
     - Update `send_json()` so both `502` and `504` emit `type: "gateway_error"` (`408` emits `type: "invalid_request_error"`, `429` emits `type: "rate_limit_error"` + `code`).

3. **Client Disconnect Detection Across Pre-TTFT & Upstream Waits**:
   - Active across all upstream-bound phases (`ConnectingUpstream`, `SendingUpstreamRequest`, `WaitingUpstreamHeaders`, `relay()` body reads, and `Streaming`—including post-`200` / post-`role`-event pauses before the first `delta.content`).
   - Mechanism & retirement rules:
     - Call `downstream_.non_blocking(true, ec)` before arming the watcher. If setting non-blocking mode fails (`ec`), treat it as a fatal socket error (`close_once(CloseReason::DownstreamError)`)—NEVER fall through to a potentially blocking `receive()`.
     - Maintain at most **one** pending `downstream_.async_wait(tcp::socket::wait_read, ...)` at a time (separate reactor read queue from serialized downstream `async_write`).
     - **Watcher retirement**: Logically disable the watcher (`disconnect_watch_active_ = false`) BEFORE starting any buffered pre-commit response (`send_buffered()`). **Never** call socket-wide `downstream_.cancel()` to stop the watcher while any write is pending.
     - Watcher callback captures `std::shared_ptr<Session>` and checks `if (closed_ || !disconnect_watch_active_ || ec == asio::error::operation_aborted) return;` first, then performs a **nonblocking 1-byte `MSG_PEEK`** (`downstream_.receive(asio::buffer(&byte, 1), tcp::socket::message_peek, ec)` — never 0-byte peek):
       - `ec == asio::error::would_block`: spurious readiness; re-arm `async_wait(wait_read)`.
       - `ec == asio::error::eof` (or `bytes == 0` with `!ec`) or any other socket error (`connection_reset`, `broken_pipe`, etc.): invoke `close_once(CloseReason::ClientDisconnected)` immediately, aborting `resolver_` and closing `upstream_` so upstream sees disconnect promptly.
       - `bytes == 1` with `!ec` (kernel-resident unexpected pipelined bytes): set `disconnect_watch_active_ = false` and **stop re-arming `async_wait(wait_read)` immediately** (preventing a CPU busy-loop on unread bytes).
   - **Explicit pipelined-byte & half-close policies (RFC 9112 §9.6)**:
     - **Half-close**: FluxGate assumes standard HTTP/1.1 streaming clients (OpenAI SDK, `httpx`, `curl`) do not half-close (`SHUT_WR`) before reading the response; peer FIN (`eof` on 1-byte `MSG_PEEK`) during upstream wait triggers `ClientDisconnected`.
     - **Path A (buffered trailing bytes)**: Extra bytes coalesced into the `ReadingClientRequest` `flat_buffer` after `parser.is_done()` are discarded (bounded by `buffer.max_size()`) because FluxGate enforces `Connection: close`; kernel disconnect monitoring remains active.
     - **Path B (kernel-resident trailing bytes arriving during upstream wait)**: Because unread bytes stay in the kernel receive buffer and `MSG_PEEK` stops re-arming to prevent spinning, FluxGate explicitly trades away subsequent mid-wait disconnect detection on that pipelining connection (relying on phase timeouts / write errors), and closing the socket with unread kernel data on Linux may emit TCP RST. Both Path A and Path B are tested separately.

4. **Admission Control (Per-API-Key RPM Token Bucket + Max In-Flight Streams)**:
   - Applies ONLY to valid `POST /v1/chat/completions` requests after `ReadingClientRequest` passes route, method, header, `Expect`, and body validation. Valid `GET /healthz`, `GET /stats`, and `400`/`404`/`405`/`413`/`417`/`431` rejections NEVER consume RPM tokens or in-flight slots.
   - **Immutable admission identity (header-phase extraction)**:
     - Extract `AdmissionKey` **immediately after `read_header()` (before body/trailer parsing)** so Boost 1.83 (which merges chunk trailers into `parser.get()`) and Boost 1.92 (which separates trailers) always agree.
     - Apply the **exact same hop-by-hop `Connection` filtering** (`connection_field(request, http::field::authorization)`) as upstream forwarding: if `Authorization` is listed in `Connection`, treat it as absent (anonymous).
     - Precedence on `POST /v1/chat/completions`: after `Host`, route, method (`405`), and `Expect` (`417`) checks (and before body reading):
       - If more than one effective (non-hop-by-hop) `Authorization` header exists -> reject with `400 Bad Request`.
       - If one effective `Authorization` header exists: trim leading/trailing OWS (`' '`/`'\t'`). Parse the scheme token before the first SP/HTAB:
         - If ASCII case-insensitive `"bearer"`: trim OWS after `"bearer"`. If the remaining credential is empty, contains internal SP/HTAB, or contains `','` (comma-separated multi-credential), reject with `400 Bad Request`. Otherwise key = `{anonymous: false, token: <credential>}` (size naturally bounded by `max_request_header_bytes`; oversized headers already fail `431` earlier).
         - If another scheme (or absent / stripped by `Connection`): key = `{anonymous: true, token: ""}`.
     - **Tagged anonymous key**: Using `{bool anonymous; std::string token;}` guarantees literal `Authorization: Bearer __anonymous__` (`{false, "__anonymous__"}`) can NEVER collide with anonymous fallback traffic (`{true, ""}`).
   - **Separated bounded structures (O(1) LRU + exact active tracking)**:
     - **`rpm_buckets_`**: O(1) LRU cache (`std::list` + `std::unordered_map`) strictly capped at `--max-tracked-api-keys` (default `4096`, used when `--rpm-limit > 0`). Evicts the least-recently-used entry in O(1) on insertion at capacity. *(Honest trade-off: `rpm_buckets_` is a bounded-memory LRU cache; under key churn exceeding `max_tracked_api_keys`, e.g., cap 1 with `A -> B -> A`, an evicted key re-entering receives a fresh bucket.)*
     - **`active_in_flight_by_key_`**: separate map storing only keys with active count `> 0` (used when `--max-in-flight-per-key > 0`), removing keys when their count returns to `0`. Its size is strictly bounded by global `--max-in-flight`, so RPM LRU eviction can NEVER lose or drift active in-flight counts.
   - **Exact checked-integer refill & `Retry-After` arithmetic (NO floating-point boundary error)**:
     - Use injectable `steady_clock` (nanosecond ticks) and checked integer scaling (`kTokenScale = 60'000'000'000ULL`, i.e., 1 token = `60e9` nano-tokens, using `unsigned __int128` for overflow-free intermediate products):
       - Capacity = `burst * kTokenScale` (where `burst = rpm_burst > 0 ? rpm_burst : rpm_limit`; new keys start full at `capacity`).
       - On each check at `now`: `dt_ns = max<int64_t>(0, (now - last_refill).count())`; added scaled units = `dt_ns * rpm_limit` (exact with zero division and zero fractional drift!); `units = min(capacity, units + added)`; update `last_refill = now` (including on rejected requests, preserving exact elapsed time).
       - If `units < kTokenScale`: `missing = kTokenScale - units`, `units_per_sec = rpm_limit * 1'000'000'000ULL`, exact ceiling seconds `retry_after = max<uint64_t>(1, (missing + units_per_sec - 1) / units_per_sec)`. (Example: RPM 10, empty bucket, 1.000s elapsed -> `missing = 50e9`, `units_per_sec = 10e9` -> `retry_after == 5` exactly!)
   - **Atomic admission order**:
     1. Check global `in_flight < max_in_flight` and (if `--max-in-flight-per-key > 0`) `key_in_flight < max_in_flight_per_key`.
        - If exceeded: do **NOT** consume an RPM token; return `429 Too Many Requests`, `Retry-After: 1`, JSON `{"error":{"message":"Too many concurrent requests","type":"rate_limit_error","code":"max_in_flight_exceeded"}}`, `CloseReason::RateLimited`, increment `rejected_in_flight_total`.
     2. If `--rpm-limit > 0`, refill and check `units >= kTokenScale`.
        - If insufficient: do **NOT** increment `in_flight`; return `429 Too Many Requests`, `Retry-After: <retry_after>`, JSON `{"error":{"message":"Rate limit exceeded","type":"rate_limit_error","code":"rpm_limit_exceeded"}}`, `CloseReason::RateLimited`, increment `rejected_rpm_total`.
     3. Only when both checks pass: deduct `kTokenScale` (if RPM enabled), acquire an RAII `InFlightGuard` (incrementing global/per-key in-flight, `admitted_total`, and updating `peak_in_flight`), and transition to `ConnectingUpstream`.
   - **Single-release invariant**: `Session::close_once()` (and pre-commit upstream timeout cleanup) releases `InFlightGuard` and records `close_reasons[reason]` **at most once**; `~Session()` also releases any still-held `InFlightGuard` as an RAII safety net.

5. **CLI Flags & Validation (Additive & Backward-Compatible with Week 1)**:
   - Retain all Week 1 flags unchanged.
   - Add a `non_negative_integer()` parser alongside `positive_integer()`, validate dependent flags AFTER parsing all arguments, and enforce safe upper bounds on millisecond durations (`<= 86'400'000` ms = 24 hours, preventing `steady_clock::time_point` overflow). Invalid flags/values exit with code `2`; all flags appear in `print_usage()`:
     - `--request-read-timeout-ms <N>` (default `10000`, `1 .. 86400000`)
     - `--first-response-timeout-ms <N>` (default `30000`, `1 .. 86400000`)
     - `--stream-idle-timeout-ms <N>` (default `15000`, `1 .. 86400000`)
     - `--downstream-write-timeout-ms <N>` (default `10000`, `1 .. 86400000`)
     - `--max-in-flight <N>` (default `64`, `>= 1`)
     - `--max-in-flight-per-key <N>` (default `0` = disabled; `>= 0`)
     - `--rpm-limit <N>` (default `0` = unlimited; `>= 0`)
     - `--rpm-burst <N>` (default `0` = equals `--rpm-limit` when `--rpm-limit > 0`; reject `--rpm-burst > 0` when `--rpm-limit == 0`)
     - `--max-tracked-api-keys <N>` (default `4096`, `>= 1`)

### Explicitly Out of Scope for Week 2
- Upstream TLS / HTTPS connections or connection pooling.
- Automatic retry of non-idempotent `POST` requests or fallback routing.
- TPM accounting, dynamic TTFT routing, Prometheus text format, MCP control plane.
- AC automaton redaction and JSON `delta.content` rewriting (**Week 3**).
- Multi-threaded `io_context` / TSan (optional Stretch only after Week 3 core is green).

---

## 2. `GET /stats` Diagnostic Contract & Admin Accounting

`GET /stats` returns `200 OK`, `Content-Type: application/json`, `Connection: close`:

```json
{
  "active_connections": 1,
  "in_flight": 0,
  "peak_in_flight": 0,
  "tracked_api_keys": 0,
  "open_fds": 7,
  "admitted_total": 0,
  "rejected_in_flight_total": 0,
  "rejected_rpm_total": 0,
  "close_reasons": {
    "normal_completion": 0,
    "request_rejected": 0,
    "rate_limited": 0,
    "request_read_timeout": 0,
    "upstream_timeout": 0,
    "stream_idle_timeout": 0,
    "downstream_write_timeout": 0,
    "client_disconnected": 0,
    "upstream_error": 0,
    "event_overflow": 0,
    "downstream_error": 0,
    "server_stopped": 0,
    "internal_error": 0
  }
}
```

- **`active_connections`**: Count of currently open (unclosed) sessions registered in `Server` (incremented on accept, decremented at `close_once()`, distinct from any late `shared_ptr<Session>` refcount held by an OS DNS callback). When completely idle and queried by one `GET /stats` request, `active_connections == 1`.
- **`open_fds`**: Numeric integer count of currently open FDs of the FluxGate process (via `/dev/fd` on macOS and `/proc/self/fd` on Linux, subtracting the directory-listing FD itself). Tests assert `isinstance(open_fds, int)` and compare warmed quiescent baseline `B` vs post-storm quiescent `open_fds == B`.
- **Admin endpoint classification**:
  - Only successful `200 OK` `GET /healthz` and `GET /stats` responses are classified as admin requests and **excluded** from `admitted_total`, `in_flight`, and `close_reasons`.
  - Wrong methods on admin routes (`POST /stats`, `HEAD /stats`, `POST /healthz`, `HEAD /healthz` -> `405` with `Allow: GET`), malformed requests (`400`/`431`), and `request_read_timeout` before route recognition (`408`) are **non-admin** rejections and record `request_rejected` / `request_read_timeout` (or `downstream_write_timeout` / `downstream_error` if writing the rejection itself fails).

---

## 3. Mock Upstream Week 2 Fault Scenarios (`tools/mock_upstream/server.py`)

Extend `MockUpstreamServer`, preserving **all existing Week 1 scenario selectors** and `/_control/*` endpoints:
- **Data-plane-only `GET /_control/stats`**: Tracks ONLY data-plane (`/v1/chat/completions`) connections—explicitly excluding `/_control/*` and `/healthz` connections so `active_connections == 0` is observable while querying `GET /_control/stats`. Returns:
  - `active_connections`, `total_connections`, `entered_streams`, `completed_streams`, `aborted_streams`, `burst_events_written`, and per-scenario counters (`scenarios: { <name>: int }`).
  - Exactly-once outcome registration per data-plane stream (`completed_streams` XOR `aborted_streams`), guaranteed `finally:` cancellation/cleanup of EOF-monitoring tasks, and defined `POST /_control/reset` behavior (resets counters and invalidates any prior scenario-entry generation cleanly).
- **New Week 2 scenarios**:
  1. **`delay_headers`**: Increments `entered_streams` once POST is parsed, then waits `delay_ms` while monitoring upstream socket for early EOF/reset (recording `aborted_streams` + monotonic abort timestamp immediately if FluxGate disconnects early), else emits normal `200 text/event-stream` + `[DONE]`.
  2. **`role_then_stall`**: Immediately writes `200 text/event-stream` + one `role`-only SSE event (`{"choices":[{"delta":{"role":"assistant"}}]}`), increments `entered_streams`, stalls `stall_ms` while monitoring for early EOF/reset, then emits content + `[DONE]`.
  3. **`slow_error_body`**: Writes HTTP `500` (or configurable status) with `Content-Length: 100`, writes 10 bytes, increments `entered_streams`, then stalls `stall_ms` while monitoring for early EOF/reset (proves upstream cancellation on pre-commit `relay()` timeout -> `504`).
  4. **`burst_stream`**: Sets explicit small transport write watermarks (`set_write_buffer_limits(high=16384, low=4096)`), streams `event_count` valid SSE events of `event_bytes` each (default large enough to exceed macOS/Linux loopback TCP buffers, e.g., `4096 * 4096` = 16 MiB), increments `burst_events_written` **only after each `await writer.drain()` completes**, and records `aborted_streams` if FluxGate closes before all events finish.
  5. **`delayed_103`** (parameter on `informational_103` or dedicated delay): sends interim `103 Early Hints` spaced across time exceeding `first_response_timeout_ms` to prove `1xx` never resets the cumulative first-response deadline.

---

## 4. Acceptance Criteria (Week 2 Exit Gate)

1. **Deterministic Unit Tests (GTest, zero-sleep)**:
   - **`AdmissionController` (`tests/admission_test.cpp`)**: Injectable clock verifying exact checked-integer refill & `Retry-After` boundary math (including **RPM 10, empty bucket, 1.000s elapsed -> `Retry-After == 5`**, repeated 1ms fractional refills with zero drift, saturation at `burst`, timestamp update on rejected requests), global and per-key `max_in_flight`, rejection order (in-flight full does NOT burn RPM token; RPM full does NOT increment in-flight), RAII `InFlightGuard` single-release/move/destructor invariants, `Authorization: Bearer` parsing (case-insensitive scheme, OWS trimming, malformed empty/whitespace/comma -> `400`, hop-by-hop `Connection: authorization` -> anonymous, tagged anonymous vs literal `Bearer __anonymous__` non-collision), and separated O(1) LRU `rpm_buckets_` vs `active_in_flight_by_key_` under saturation (`max_tracked_api_keys = 1`).
   - **Production Timer Guard & Delayed-Resolver Tests (`tests/lifecycle_test.cpp`)**:
     - Prove an expired timer's handler is **actually delivered with `!ec` (success)** AFTER generation/state change and is ignored by the production guard: (a) cross-state stale success ignored, (b) same-state (`Streaming`) stale success ignored after disarm/re-arm, (c) positive control where current-generation expiry executes.
     - Deterministic delayed-resolver test (injectable resolver): delayed lookup exceeds `first_response_timeout_ms` -> `504` delivered on time, `InFlightGuard` released immediately, and late resolver completion discarded cleanly with zero UAF under ASan.
     - Queued I/O completion vs timeout race test: queued successful `async_read_some` wakes after `408` timeout claims `response_claimed_` -> resumed coroutine exits cleanly without sending a second response or entering admission.
   - **`ConfigTest` (`tests/config_test.cpp`)**: Verifies all 9 new Week 2 flags, defaults, `0`-valued disable options via `non_negative_integer()`, duration upper-bound (`86400000` ms) rejection, post-parse cross-validation (`--rpm-burst > 0` with `--rpm-limit == 0`), and `print_usage()`.

2. **Timeout & Admin Routing E2E Tests (`tests/e2e/test_lifecycle_backpressure.py`, registered in CTest)**:
   - Admin routing & bypass: `GET /stats` returns valid JSON; `POST /stats` and `HEAD /stats` return `405` with `Allow: GET` (`HEAD` has no body); `GET /healthz` and `GET /stats` still succeed `200` while `in_flight == max_in_flight`.
   - Client request read timeout: (a) silent connection -> `408` JSON body, (b) slow request body stalling mid-transfer -> `408` JSON body, (c) partial `HEAD /stats HTTP/1.1\r\nHost:` -> `408` with **no body** (RFC 9112 §6.3); upstream never contacted.
   - First-response timeout: `delay_headers` and `delayed_103` exceeding `first_response_timeout_ms` -> client receives `504` (`type: "gateway_error"`), upstream sees abort (`aborted_streams >= 1`), `len(mock.requests) == 1` (no POST retry!).
   - Pre-commit error body timeout: `slow_error_body` exceeding `stream_idle_timeout_ms` -> `504` (`type: "gateway_error"`), upstream aborted (`aborted_streams >= 1`).
   - Stream idle timeout: `role_then_stall` exceeding `stream_idle_timeout_ms` -> client receives `200` + `role` event, then observes abrupt close with **no `0\r\n\r\n` and no `[DONE]`**, `close_reasons.stream_idle_timeout == 1`.
   - Downstream write timeout & idle-suspension separation:
     - With `stream_idle_timeout_ms < downstream_write_timeout_ms` (e.g., 300ms idle vs 1500ms write), a slow downstream write pausing 600ms completes cleanly without spuriously tripping `stream_idle_timeout_ms`.
     - Frozen slow consumer + `burst_stream` with short `downstream_write_timeout_ms` (e.g., 400ms) -> proxy aborts while Mock still has `burst_events_written < event_count`, upstream records `aborted_streams >= 1`, `close_reasons.downstream_write_timeout == 1`.

3. **Client Disconnect Cascading Cancellation & Pipelined-Byte E2E Tests**:
   - Pre-TTFT (`delay_headers` 10s): wait for Mock `entered_streams >= 1`, record `t0 = monotonic()`, close client socket -> assert Mock reaches `active_connections == 0` and `aborted_streams >= 1` within `< 1.0s` of `t0`, `close_reasons.client_disconnected == 1`.
   - Post-`role` (`role_then_stall` 10s): read `role` event + verify Mock `entered_streams >= 1`, record `t0`, close client socket -> Mock records abort within `< 1.0s` of `t0`, `close_reasons.client_disconnected == 1`.
   - Pipelined trailing bytes (tested separately for **Path A** coalesced with POST body AND **Path B** sent during `role_then_stall`): response completes cleanly AND an independent **non-spin assertion** verifies proxy CPU time delta stays bounded (e.g., `< 150ms` user+sys CPU across a `500ms` stall).

4. **Deterministic Slow-Consumer Backpressure Stall & Recovery Proof**:
   - Separate from the write-timeout test (generous `downstream_write_timeout_ms`, e.g., 10s): raw socket client sets small `SO_RCVBUF` **before `connect()`**, reads headers + 1st event from a 16 MiB `burst_stream`, then truly stops reading.
   - Verify sustained stall on Mock: `burst_events_written` stops advancing across two samples >= 300ms apart while strictly `< event_count`.
   - Resume reading and verify all `event_count` events arrive in exact sequence with 100% byte accuracy.

5. **Deterministic Admission Control E2E Tests**:
   - RPM + Burst (low rate to avoid scheduling sensitivity, e.g., `--rpm-limit 6 --rpm-burst 2`): first 2 requests succeed, immediate 3rd returns `429` with `Retry-After >= 1`, `code: "rpm_limit_exceeded"`, without contacting upstream; distinct `Authorization: Bearer key-b` still succeeds; `Connection: authorization` strips credential and hits anonymous bucket.
   - Max in-flight with RPM enabled simultaneously (`--max-in-flight 2 --rpm-limit 6 --rpm-burst 2`): hold 2 concurrent streams (using distinct `lockstep` IDs) for `key-a` + `key-b`, send a 3rd concurrent request for `key-c` -> gets `429`, `Retry-After: 1`, `code: "max_in_flight_exceeded"` without hitting upstream; release 1 stream -> `key-c` then succeeds for **2** full burst requests (proving the earlier in-flight `429` did NOT burn `key-c`'s RPM token!).

6. **Warmed Fault-Storm Resource Recovery Proof**:
   - Run 1 warmup request, wait until quiescent, and capture baseline `GET /stats`: verify `isinstance(open_fds, int)`, `active_connections == 1`, `in_flight == 0`, record `B = open_fds` and initial `close_reasons`.
   - Run a mixed storm of >= 40 abnormal requests covering **every** fault category (upstream `429`, local `429`, `408` read timeout, `504` first-response timeout, stream-idle timeout, midstream abort, frozen slow-consumer write timeout, and pre-TTFT / post-`role` client disconnects).
   - Poll `GET /stats` (bounded deadline, no blind sleep): assert `active_connections == 1`, `in_flight == 0`, `peak_in_flight <= max_in_flight`, `open_fds == B` (zero FD leak!), each injected fault category has `delta >= 1` in `close_reasons`, and total `close_reasons` delta equals total non-admin requests.

7. **Zero Regression & Clean Verification Gate**:
   - All 26 Week 1 CTest entries remain 100% green without weakening.
   - `./scripts/check.sh` passes (`clang-format`, `debug` CTest, and `asan` ASan+UBSan CTest with `--no-tests=error`) with zero warnings.
