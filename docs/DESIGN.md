# FluxGate Design Document

**English** | [简体中文](DESIGN.zh-CN.md)

**Project**: FluxGate — C++20 LLM Streaming Gateway & Cross-Event Text Redaction  
**Status**: Week 3 Capstone Complete (`001-streaming-proxy`, `002-lifecycle-backpressure`, & `003-ac-redaction-bench` verified)

---

## 1. Goals & Strict Scope Boundaries

FluxGate targets verifiable systems engineering in C++20: asynchronous network I/O, bounded per-session memory under slow consumers, race-free timeout/cancellation teardown, reproducible fault testing, and streaming cross-event Aho-Corasick redaction.

| Must Have (3-Week Core) | Stretch (Only After Core Is Green) | Explicitly Out of Scope (Non-Goals) |
|---|---|---|
| C++20 `Boost.Asio` / `Boost.Beast` async proxy (single-threaded `io_context`) | Single-request HTTPS upstream (no pool) | Upstream TLS connection pool |
| HTTP/1.1 + SSE incremental forwarding (`POST /v1/chat/completions`) | Estimated TPM reservation + final reconciliation | Exact per-chunk real-time TPM accounting |
| Hard size limits, bounded buffers, slow-consumer backpressure | Single fallback route on explicit pre-commit refusal | Dynamic TTFT-quantile routing weights |
| Timeouts, client disconnect cancellation, idempotent cleanup | Multi-threaded `io_context` + TSan verification | Generic silent retry of non-idempotent `POST` |
| Per-API-key RPM token bucket + max in-flight stream admission | Prometheus `/metrics` export | MCP hot-reload / dynamic control-plane mutation |
| Cross-event fixed-dictionary AC redaction on `delta.content` | Read-only fault-diagnosis Agent (Week 4) | LiteLLM benchmark comparisons |
| Deterministic Python Mock upstream + fault injection + 4-group benchmarks | Independent Linux benchmark host | Preset vanity targets (e.g., "5,000 concurrency") |

**Schedule Gate**: If Week 1 incremental streaming forwarding is not rock-solid by the end of Week 1, freeze all governance and redaction features until the network lifecycle and cleanup invariants are verified.

---

## 2. End-to-End Streaming Dataflow

FluxGate separates four distinct framing boundaries that must never be conflated:

1. **TCP segments** (arbitrary byte fragmentation / coalescing)
2. **HTTP/1.1 transfer framing** (headers + chunked transfer encoding, `Content-Length`, or close-delimited body; RFC 9112 §8)
3. **SSE events** (WHATWG SSE: `\r\n`, `\n`, or immediate `\r` line endings; blank-line event boundary; multi-line `data:` concatenation; `:comment` lines; `data: [DONE]`)
4. **Model text deltas** (JSON-unescaped UTF-8 strings from `choices[0].delta.content`)

```mermaid
flowchart LR
    C["Downstream Client\n(OpenAI SDK / Test Harness)"]
    S["HTTP/1.1 Server\n(Boost.Beast)"]
    A["Admission Control (W2)\nRPM + Max In-Flight"]
    U["Per-Request Upstream\nHTTP/1.1 Client"]
    F["Bounded Reader &\nSSE Event Framer (W1)"]
    R["JSON Unescape -> AC Redactor\n& Holdback -> Re-encode (W3)"]
    W["Serialized Chunked\nDownstream Writer"]

    C --> S --> A --> U --> F --> R --> W --> C
```

**Why redaction happens after JSON unescaping (not on raw HTTP/SSE bytes)**:  
An upstream may split `"password"` across events and JSON escapes, e.g., event 1 `"pass"` and event 2 `"\u0077ord"`. Scanning raw HTTP bytes or raw SSE JSON text misses escaped characters. Therefore Week 3 operates strictly on `HTTP body decode -> SSE event assembly -> JSON parse & unescape -> choices[0].delta.content -> AC cross-event scan & holdback -> safe JSON re-encode -> SSE emit`.

---

## 3. Request Lifecycle State Machine & Protocol Semantics

### 3.1 Critical Lifecycle Timepoints

Proxying non-idempotent `POST /v1/chat/completions` requires separating four distinct moments (RFC 9110 §9.2.2):

1. **Upstream Request Sent (`T_upstream_sent`)**: Upstream may already be running inference and incurring cost. **Default policy: never auto-retry `POST` after this point.**
2. **Downstream Commitment Initiated (`T_headers_commit_started`)**: Set *immediately before* starting `async_write_header` for the downstream `200 text/event-stream` response (enforced by one-shot `ResponseClaim`). Before this point, FluxGate may still return a pre-commit JSON HTTP error (`400`/`404`/`405`/`408`/`413`/`415`/`417`/`429`/`431`/`502`/`504`/`505`). Once set, any failure (including a partial header write error) MUST transition straight to `Closing` and close the connection—never emit a second HTTP response or violate the single-writer invariant.
3. **Downstream Headers Written (`T_headers_written`)**: Lifecycle milestone when the downstream header write completes cleanly (benchmarked externally by test harnesses in Week 3).
4. **First Non-Empty Text Delivered (`T_first_content`)**: Lifecycle milestone when the first event carrying non-empty `delta.content` is flushed downstream (the first SSE frame may only contain `role: "assistant"`). Benchmark TTFT measures `T_first_content`.

### 3.2 HTTP Completion vs Premature EOF Semantics

FluxGate explicitly separates four stream termination outcomes (RFC 9112 §8):

1. **Normal HTTP Completion (`parser.is_done()`)**: Upstream sent the terminating HTTP chunk (`0\r\n\r\n`) or exact `Content-Length` bytes without parser or framer errors.
2. **Close-Delimited HTTP/1.1 EOF**: Upstream response has neither `Transfer-Encoding: chunked` nor `Content-Length`; clean TCP EOF marks HTTP message completion.
3. **Application `[DONE]` Marker**: Upstream sent `data: [DONE]` as an SSE event; this is forwarded downstream verbatim as application payload and does not substitute for HTTP framing validity.
4. **Abnormal Abort**: Upstream TCP EOF before `parser.is_done()` (`beast::http::error::partial_message`), malformed HTTP framing, `max_sse_event_bytes` overflow, I/O error, timeout, or client cancellation.

**Downstream Termination Rule**: Emit the downstream terminating HTTP chunk (`0\r\n\r\n`) **only** on normal HTTP completion (outcomes 1 or 2 with no framer error). On any abnormal abort (outcome 4), close the downstream TCP socket **without** initiating a terminating `0\r\n\r\n` chunk and **without** synthesizing `data: [DONE]` (bytes already accepted by the kernel or an application `[DONE]` already forwarded prior to the abort cannot be retracted), so the client observes transport/HTTP truncation.

### 3.3 Request State Machine

```mermaid
stateDiagram-v2
    [*] --> Accepted
    Accepted --> ReadingClientRequest
    ReadingClientRequest --> RejectingPreCommit: 200 admin (/healthz, /stats) or 400/404/405/408/413/415/417/431/505
    ReadingClientRequest --> Admitting: valid POST /v1/chat/completions
    Admitting --> RejectingPreCommit: RPM or max in-flight exceeded (429)
    Admitting --> ConnectingUpstream: admitted (InFlightGuard acquired)
    ConnectingUpstream --> RejectingPreCommit: connect error / timeout (502/504)
    ConnectingUpstream --> Closing: client disconnect detected
    ConnectingUpstream --> SendingUpstreamRequest: connected
    SendingUpstreamRequest --> RejectingPreCommit: write error / timeout (502/504)
    SendingUpstreamRequest --> Closing: client disconnect detected
    SendingUpstreamRequest --> WaitingUpstreamHeaders: request sent (non-idempotent)
    WaitingUpstreamHeaders --> RejectingPreCommit: upstream error / bad encoding / first-response timeout (502/504)
    WaitingUpstreamHeaders --> Closing: client disconnect detected
    WaitingUpstreamHeaders --> Relaying: non-200 or non-SSE upstream response
    Relaying --> RejectingPreCommit: bounded error body complete / overflow (502) / idle timeout (504)
    Relaying --> Closing: client disconnect detected
    WaitingUpstreamHeaders --> WritingDownstreamHeaders: HTTP 200 text/event-stream (ResponseClaim)
    WritingDownstreamHeaders --> Closing: header write error / timeout / client disconnect
    WritingDownstreamHeaders --> Streaming: headers written (T_headers_written)
    Streaming --> Closing: HTTP complete / idle or write timeout / client disconnect / partial_message / oversized event
    RejectingPreCommit --> Closing: buffered response sent, timed out, or write failed
    Closing --> Closed: close_once() tears down sockets, cancels timers, frees pending body, releases InFlightGuard once
    Closed --> [*]
```

---

## 4. Object Ownership, Concurrency & Single-Cleanup Invariants

All Week 1–3 core sessions run on a **single-threaded `asio::io_context`**. This eliminates shared-state data races while exercising real asynchronous concurrency across many simultaneous connections.

### 4.1 Ownership, Beast Parser & Cancellation Rules

1. **Session Lifetime**: Each accepted connection creates a `std::shared_ptr<Session>`. Active coroutines / async handlers hold a `shared_ptr<Session>` so the session outlives every in-flight operation.
2. **Beast Stream & Serializer Lifetime**:
   - At most **one** `async_write` may be active on a socket at any time (serialized read-process-write loop).
   - Every `boost::beast::http::response_serializer` and outbound buffer stays alive inside `Session` (or the suspended coroutine frame owning `shared_ptr<Session>`) until its completion handler finishes.
3. **Beast Streaming Parser Contract (`response_parser<buffer_body>`)**:
   - Set an explicit body limit before reading headers: `parser.body_limit(boost::none)` for streaming SSE responses (because Beast's default cumulative body limit is 8 MiB, while FluxGate bounds per-session memory via `max_read_chunk_bytes` + `max_sse_event_bytes`), and `parser.body_limit(max_error_body_bytes)` when reading non-SSE/error responses.
   - Retain the same bounded `flat_buffer` across `async_read_header` and subsequent `async_read_some` calls so pre-read body bytes are preserved.
   - Compute decoded body bytes from `chunk_buf.size() - parser.get().body().size` (not the wire bytes consumed return value, which can be >0 while consuming chunk headers with 0 decoded body bytes).
   - Treat `beast::http::error::need_buffer` as a normal refill signal: process any decoded bytes placed in the chunk buffer, reset `body().data` / `body().size`, and continue until `parser.is_done()`.
   - Enforce an **independent cumulative raw header-byte cap** (including start line, headers, and terminating `\r\n\r\n`) rather than relying solely on Beast's `header_limit()`, whose accounting differs across Boost 1.83 and Boost 1.92.
4. **Cancellation, Stale Timers & Single Cleanup**:
   - `asio::cancellation_signal` holds only a **single slot**; FluxGate **never** binds multiple concurrent operations to one `cancellation_signal`.
   - **Stale timer protection**: Cancelling an `asio::steady_timer` cannot retract a completion handler already queued with success on `io_context`. Every timer arm increments a monotonic `timer_generation_` (paired with the expected `State`); timeout handlers verify both `state_ == expected_state` and `gen == timer_generation_` before acting.
   - **Boost compatibility (`BOOST_ASIO_NO_DEPRECATED`)**: Call `timer.cancel()` (not deprecated `timer.cancel(ec)`) and wrap teardown inside exception-safe `close_once(CloseReason)`.
   - `Session::close_once(CloseReason)` runs on the single-threaded `io_context`, guarded by `if (closed_) return; closed_ = true;`, disarms `PhaseTimer`, cancels `EndpointResolver`, closes both sockets, frees any unstarted outbound request body immediately (`pending_outbound_.reset()`), and releases the RAII `InFlightGuard` **at most once**.

### 4.2 Client Disconnect Detection Across Pre-TTFT & Upstream Waits (Week 2)

A typical upstream may return HTTP `200` headers and a `role`-only SSE event immediately, then stall for several seconds before emitting the first `delta.content` (or pause between tokens). Monitoring only `WaitingUpstreamHeaders` misses cancellation during that interval.

In Week 2, `Session` monitors the client socket for disconnect whenever waiting on upstream (both `WaitingUpstreamHeaders` and upstream-read waits during `Streaming`):
- Use `downstream_stream_.socket().async_wait(wait_read, ...)` followed by a **nonblocking 1-byte `MSG_PEEK`** (`recv` / `socket::receive` with `message_peek`, NOT a 0-byte peek, which cannot distinguish queued data from EOF).
- **Half-close policy (RFC 9112 §9.6)**: FluxGate assumes standard HTTP/1.1 streaming clients (OpenAI SDK, `httpx`, `curl`) keep the TCP write side open until the response ends rather than half-closing (`SHUT_WR`) mid-stream. Therefore a 1-byte peek returning `0` (EOF) or a socket error (`ECONNRESET`, etc.) triggers `close_once(ClientDisconnected)`.
- **Unexpected pipelined data**: Because FluxGate enforces `Connection: close` (no HTTP pipelining), if the 1-byte peek observes `1` queued unread byte, immediately **stop re-arming** `async_wait(wait_read)` (preventing a busy-loop on unread bytes) and handle per Week 2 policy.

### 4.3 Backpressure & Hard Memory Bounds

Because the streaming loop runs sequentially per session (`read bounded chunk -> frame/redact -> write downstream -> read next`), a slow consumer stalls the downstream `async_write`, which naturally pauses `async_read` from upstream and propagates TCP backpressure without unbounded in-memory queues.

All per-session bounds are CLI-configurable (see `specs/001-streaming-proxy/spec.md`) and test-verified:

| Parameter | Default | Accounting & Enforcement |
|---|---|---|
| `max_request_header_bytes` | 16 KiB | Raw serialized client request header bytes (start line + headers + `\r\n\r\n`); reject pre-commit (`431` / `400`) |
| `max_request_body_bytes` | 1 MiB | Client request body bytes; reject pre-commit (`413 Payload Too Large`) |
| `max_upstream_header_bytes` | 16 KiB | Raw serialized upstream response header bytes (independent of Boost version); abort & return `502 Bad Gateway` |
| `max_error_body_bytes` | 64 KiB | Non-200 or non-SSE upstream response body bytes; overflow aborts & returns `502 Bad Gateway` |
| `max_read_chunk_bytes` | 8 KiB | Bounded `buffer_body` read slice per `async_read_some` |
| `max_sse_event_bytes` | 64 KiB | Raw wire bytes accumulated for one in-progress SSE event (before line-ending normalization); overflow aborts stream cleanly |

---

## 5. Cross-Event Streaming AC Redaction Design (Week 3)

- **Scope & Honesty**: Single `choices[0]`, plain-text `delta.content`, finite fixed keyword dictionary, exact UTF-8 sequence matching. Explicitly **not** general DLP, tool-call filtering, multimodal inspection, Unicode normalization defense, or arbitrary regex secret detection.
- **Deterministic Semantics**:
  - Multi-byte UTF-8 characters split across chunks are buffered at the code-point boundary before downstream JSON re-emission so emitted SSE frames always contain valid UTF-8.
  - Overlapping patterns use deterministic precedence (specified in Week 3 `spec.md` and mirrored 1:1 in the independent Python full-text reference oracle).
  - **Normal flush ordering**: Remaining safe holdback text MUST be flushed **before** emitting any terminal `finish_reason` event, trailing usage-only event, or `data: [DONE]` (whichever arrives first), so the client never observes completion before the final safe text.
  - **Malformed JSON / Abnormal mid-stream abort**: Terminate the stream immediately without emitting unredacted held bytes, without emitting `[DONE]`, and without writing the downstream terminating HTTP chunk.
- **Holdback Comparison Experiment**:
  - Strategy A: Fixed holdback of `max_pattern_len - 1` bytes.
  - Strategy B: AC state-aware minimal holdback (retain only the length of the current active prefix match in the automaton).
  - Measure both correctness (100% agreement with Python full-text oracle under random chunk splits, including `finish_reason`, usage-only events, and malformed JSON cases) and incremental latency overhead.

---

## 6. Verification & Benchmark Plan

### 6.1 Testing Layers

1. **C++ Unit Tests (GTest)**: SSE framer edge cases (including immediate `\r` / `data: x\r\r` pause and 1-byte fragmentation), independent raw header-byte bounds (`N-1`, `N`, `N+1`), token bucket / admission invariants, AC automaton + holdback invariants.
2. **Python Mock Upstream & E2E Tests (Registered in CTest)**: Deterministic `asyncio` raw TCP server supporting lockstep per-event delivery proof, random TCP fragmentation, >8 MiB valid-event streaming, multi-line `data:`, oversized events, HTTP-layer truncation (`partial_message`), non-200 error header forwarding, slow-consumer verification, and OpenAI Python SDK smoke tests.
3. **Differential Tests (Week 3)**: Compare C++ streaming redaction under randomized TCP/SSE splits against a simple full-text Python reference implementation.
4. **Sanitizers & CI**: GitHub Actions runs Ubuntu 24.04 (`debug`, `asan`, `release`, `format`) and macOS 15 (`debug`) with `-Werror` and `--no-tests=error`.

### 6.2 Self-Controlled Benchmark Matrix (Week 3)

Fixed token sequence, concurrency, send cadence, and host environment across 4 controlled groups:

1. Client -> Mock direct (baseline latency & throughput ceiling)
2. Client -> FluxGate pass-through -> Mock (proxy overhead)
3. Client -> FluxGate + AC redaction (fixed vs state-aware holdback) -> Mock (redaction & holdback cost)
4. Slow consumers & active client cancellations (RSS ceiling, FD return-to-baseline, teardown latency)

Reported metrics: first non-empty text latency (P50 / P95 / P99), completion rate, failure rate, RSS, open FDs, buffer ceiling, cancellation teardown time, hardware/OS/sample count.
