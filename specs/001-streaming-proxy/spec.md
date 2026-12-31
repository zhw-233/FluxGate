# Spec 001: Incremental HTTP/1.1 + SSE Streaming Proxy (Week 1)

**English** | [简体中文](spec.zh-CN.md)

**Milestone**: Week 1  
**Goal**: Forward `POST /v1/chat/completions` streaming SSE responses end-to-end with bounded memory, verified per-event incremental delivery, honest HTTP/SSE truncation semantics, and OpenAI Python SDK compatibility.

---

## 1. Scope

### In Scope (Week 1)
- Single-threaded `boost::asio::io_context` HTTP/1.1 proxy server (`Connection: close` per request).
- `GET /healthz`: returns `200 OK` with `{"status":"ok"}` (`Content-Type: application/json`) for deterministic readiness checks.
- `POST /v1/chat/completions`:
  - **Pre-body header checks**:
    - Enforce an independent cumulative raw client header budget (`max_request_header_bytes`, including request line, headers, and terminating `\r\n\r\n`) rather than relying solely on Beast's `header_limit()` (whose accounting differs between Boost 1.83 and 1.92). Bound the HTTP dynamic buffer separately. Reject overflow pre-commit with `431 Request Header Fields Too Large` (or `400` if malformed).
    - If the client sends an `Expect` header (e.g., `Expect: 100-continue`), reject pre-commit with `417 Expectation Failed` before waiting for the request body (RFC 9110 §10.1.1).
    - Enforce `max_request_body_bytes` (default 1 MiB); reject overflow pre-commit with `413 Payload Too Large`.
  - **Upstream request**:
    - Open a fresh per-request TCP connection to the configured upstream (`host:port`, plain HTTP/1.1).
    - Forward request body and relevant headers (`Content-Type`, `Authorization`, `Accept`), setting `Host`, `Content-Length`, `Accept-Encoding: identity`, and `Connection: close` toward upstream.
  - **Upstream response headers & content negotiation**:
    - Read upstream headers using `http::response_parser<http::buffer_body>` with an independent raw header-byte budget (`max_upstream_header_bytes`) and bounded `flat_buffer` retained across header and body reads.
    - Handle upstream informational `1xx` responses (e.g., `100`, `103`) cleanly: ignore up to a small cap (4 interim responses) and continue reading final headers; exceeding the cap aborts with `502 Bad Gateway`.
    - Parse `Content-Type` strictly: extract the media type before optional `;` parameters, trim optional whitespace, and compare ASCII case-insensitively for exact equality with `text/event-stream` (must reject e.g. `text/event-stream-invalid`).
    - Check `Content-Encoding`: if present and not `identity` (ASCII case-insensitive), reject pre-commit with `502 Bad Gateway` (FluxGate does not decompress encoded streams).
  - **Streaming SSE path (`200 OK` + exact `text/event-stream`)**:
    - Set `parser.body_limit(boost::none)` before body reads (overriding Beast's 8 MiB default cumulative limit; per-session memory remains bounded by `max_read_chunk_bytes` + `max_sse_event_bytes`).
    - Mark downstream commitment (`T_headers_commit_started`) and enter `WritingDownstreamHeaders` *before* initiating `async_write_header` (`200 OK`, `Content-Type: text/event-stream; charset=utf-8`, `Cache-Control: no-cache`, `Connection: close`, `Transfer-Encoding: chunked`). Once initiated, any failure transitions directly to `Closing` without attempting a JSON error response.
    - Loop until `parser.is_done()` or stream end/error:
      - Read bounded decoded body bytes (`max_read_chunk_bytes`), computing decoded byte count from `chunk_buf.size() - parser.get().body().size` (never assuming wire bytes consumed == decoded bytes).
      - Treat `beast::http::error::need_buffer` as a normal refill signal after feeding any newly decoded bytes to `SseFramer`.
      - Write each complete SSE event immediately downstream as an HTTP chunk before initiating the next upstream read once the current decoded slice is drained.
    - **HTTP completion vs abnormal abort (RFC 9112 §8)**:
      - Normal completion (`parser.is_done()`, or clean TCP EOF on a close-delimited response with neither `Transfer-Encoding: chunked` nor `Content-Length`, with no framer error): emit the downstream terminating HTTP chunk (`0\r\n\r\n`) and close cleanly.
      - Abnormal abort (upstream TCP EOF before `parser.is_done()` / `http::error::partial_message`, malformed HTTP framing, `max_sse_event_bytes` overflow, or I/O error): close the downstream TCP socket **immediately without emitting the terminating `0\r\n\r\n` chunk** and **without synthesizing `data: [DONE]`**.
  - **Non-200 or non-SSE upstream response path (pre-commit)**:
    - Enforce `parser.body_limit(max_error_body_bytes)` (default `64 KiB`). If the upstream body exceeds `max_error_body_bytes` or is truncated (`partial_message`), abort upstream and return `502 Bad Gateway` JSON error.
    - Otherwise relay the upstream status code, exact `Content-Length`, bounded body, `Connection: close`, and safe status-relevant headers when present (`Content-Type`, `Retry-After`, `WWW-Authenticate`).
  - **Upstream connect/protocol failure (pre-commit)**:
    - Return `502 Bad Gateway` JSON error (`{"error":{"message":"...","type":"gateway_error"}}`).
- Unsupported paths return `404 Not Found`; unsupported methods on `/v1/chat/completions` return `405 Method Not Allowed` (JSON body).
- CLI flags (reconciled 1:1 with `docs/DESIGN.md` Section 4.3; unknown flags return exit code `2`):
  - `--listen <host:port>` (default `127.0.0.1:8080`)
  - `--upstream <host:port>` (default `127.0.0.1:9000`)
  - `--max-request-header-bytes <N>` (default `16384`)
  - `--max-request-bytes <N>` (default `1048576`)
  - `--max-upstream-header-bytes <N>` (default `16384`)
  - `--max-error-body-bytes <N>` (default `65536`)
  - `--max-read-chunk-bytes <N>` (default `8192`)
  - `--max-sse-event-bytes <N>` (default `65536`)
  - `--version`, `--help`

### Explicitly Out of Scope for Week 1
- Upstream TLS / HTTPS connections (optional stretch later).
- Timeouts (first-response, stream-idle, write timeout) and client disconnect probe -> **Week 2**.
- RPM token bucket and max in-flight admission control -> **Week 2**.
- AC automaton redaction and JSON `delta.content` rewriting -> **Week 3**.
- Connection pooling, keep-alive reuse across requests, retries, or fallback routing.

---

## 2. SSE Framing Requirements (WHATWG SSE Subset)

`SseFramer` parses an arbitrary decoded body byte stream into complete SSE events:
- **Immediate CR / mixed line-ending handling (WHATWG SSE)**:
  - Accept `\r\n`, `\n`, and standalone `\r` (including mixed endings and `\r` / `\n` split across consecutive chunks).
  - Process `\r` **immediately** as a line terminator and set `skip_next_lf_ = true` so a following `\n` is consumed as part of that `\r\n` pair rather than waiting for an extra byte before deciding whether `\r` ended the line. Thus `data: x\r\r` followed by an indefinite pause dispatches the event immediately whenever `raw_event_bytes < max_sse_event_bytes`. In the singular exact-cap boundary case where a blank-line terminating `\r` lands at byte `max_sse_event_bytes`, the framer holds 1 byte of lookahead (or resolves at clean HTTP EOF) so an immediately following `\n` (which makes the raw wire event `max_sse_event_bytes + 1` bytes) triggers overflow *before* emitting an over-budget event.
- **Event delimiter**: A blank line terminates an event.
- **Raw wire byte cap**: `max_sse_event_bytes` counts **raw wire bytes** accumulated for the current in-progress event *before* line-ending normalization. Exceeding it transitions the framer into an overflow error state immediately.
- **Preservation in Week 1 pass-through**: Preserve comment lines (`:...`), `event:`, `id:`, and multi-line `data:` fields verbatim (normalized to `\n` line endings and terminated by `\n\n`) so downstream SSE parsers and the OpenAI Python SDK parse every event identically to direct upstream access.
- **EOF semantics**: At HTTP message completion, if an unterminated trailing event has buffered non-empty bytes (missing final blank line), do **not** emit it as a complete valid event (prevent partial/truncated JSON emission).

---

## 3. Mock Upstream Specification (`tools/mock_upstream/server.py`)

Zero-dependency Python 3 `asyncio` raw TCP server speaking HTTP/1.1, so tests can control exact HTTP framing and write synchronization:
- Responds to `GET /healthz` with `200 OK`.
- Responds to `POST /v1/chat/completions` according to scenario headers (or JSON `model` field):
  - `lockstep`: sends event `k` and blocks on an explicit test-harness gate until the downstream client acknowledges receiving event `k` before sending event `k+1` (proving true per-event incremental delivery with zero batching).
  - `fragmented`: splits HTTP headers, chunked transfer framing, UTF-8 multi-byte characters, `\r\n\r\n` / `\r\r` delimiters, and JSON payloads into deterministic pseudo-random 1..7 byte writes (`TCP_NODELAY`) with small delays.
  - `large_stream`: streams > 8 MiB cumulative body composed of small valid SSE events (verifies Beast's default 8 MiB body limit is properly overridden while memory remains bounded).
  - `multiline_data`: sends SSE events with comments, mixed `\r\n`/`\n`/`\r` line endings, and multiple `data:` lines.
  - `oversized_event`: sends a single SSE event exceeding `max_sse_event_bytes` with no blank line.
  - `oversized_header`: sends upstream response headers sized `N-1`, `N`, and `N+1` bytes around `max_upstream_header_bytes` under fragmented writes.
  - `upstream_error`: returns configurable HTTP error status (e.g., `401` with `WWW-Authenticate`, `429` with `Retry-After`, `500`, or oversized error body > `max_error_body_bytes`).
  - `informational_103`: sends a `103 Early Hints` interim response before final `200 text/event-stream`.
  - `bad_encoding` / `bad_content_type`: returns `Content-Encoding: gzip` or `Content-Type: text/event-stream-invalid` to verify pre-commit `502` / non-SSE handling.
  - `midstream_abort`: sends 2 valid SSE events inside chunked transfer encoding, then closes TCP abruptly **without** sending the terminating `0\r\n\r\n` HTTP chunk or `data: [DONE]`.

---

## 4. Acceptance Criteria (Week 1 Exit Gate)

1. **Unit Tests (`SseFramer` & Header Budget)**: Pass for `\n\n`, `\r\n\r\n`, `\r\r`, mixed line endings, `data: x\r\r` followed by pause (immediate dispatch without waiting for another byte), 1-byte and random-byte chunk splits, multi-line `data:`, comments, UTF-8 characters split across chunks, trailing incomplete event at EOF, raw wire byte overflow at `max_sse_event_bytes` (`N-1`, `N`, `N+1`), and raw header byte budget at `N-1`, `N`, `N+1`.
2. **Airtight Per-Event Incremental Delivery Proof (`lockstep`)**: In the `lockstep` scenario (5 events), Mock withholds event `k+1` until the downstream client has already received and parsed event `k` (2s per-step timeout). Any proxy that buffers even a single event until the next event or EOF deterministically fails.
3. **Fragmentation & >8 MiB Stream Proof**: Both `fragmented` and `large_stream` (>8 MiB of small valid events) reassemble 100% identically to ground truth.
4. **HTTP-Framing & Application Truncation Honesty (`midstream_abort`)**: Under `midstream_abort`, the raw downstream HTTP client receives the first 2 events, observes **incomplete chunked HTTP framing** (no terminating `0\r\n\r\n` chunk written by FluxGate), and receives **no** fabricated `data: [DONE]`.
5. **Hard Limits & Protocol Negotiation**:
   - Request header `N-1` / `N` accepted, `N+1` rejected (`431`/`400`); request body > `max_request_body_bytes` returns `413`; `Expect: 100-continue` returns `417`.
   - Upstream header `N-1` / `N` accepted, `N+1` returns `502`; `oversized_event` aborts cleanly without emitting `0\r\n\r\n` or `[DONE]`.
   - `401` preserves `WWW-Authenticate`, `429` preserves `Retry-After`, oversized error body returns `502`, `103` interim header is handled cleanly, `Content-Encoding: gzip` returns `502`, `text/event-stream-invalid` is not treated as SSE.
6. **OpenAI Python SDK Compatibility**: Real `openai.OpenAI(base_url=..., api_key="test")` client completes a streaming `chat.completions.create(..., stream=True)` call through FluxGate (automated test skipped gracefully only if `openai` package is absent, and verified locally).
7. **CTest & Clean Checks**: Python E2E suite is registered with CTest, and `./scripts/check.sh` passes (`clang-format`, `debug` CTest, and `asan` ASan+UBSan CTest with `--no-tests=error`) with zero compiler warnings.
