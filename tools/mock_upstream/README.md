# Mock SSE Upstream (`tools/mock_upstream/`)

Zero-dependency Python 3 `asyncio` raw-TCP HTTP/1.1 + SSE mock upstream server for deterministic testing of FluxGate (`specs/001-streaming-proxy/spec.md`, `specs/002-lifecycle-backpressure/spec.md`, `specs/003-ac-redaction-bench/spec.md`).

> **Test-only notice**: Diagnostic endpoints (`/_control/requests`, `/_control/stats`) expose recorded synthetic headers and bodies for automated verification. Never use real production credentials against this server, and call `POST /_control/reset` between benchmark samples so completed lockstep gate metadata and queued overrides do not accumulate across runs.

## Usage

Run standalone:

```bash
python3 -B tools/mock_upstream/server.py --host 127.0.0.1 --port 9000
```

Use `--port 0` for an ephemeral port (prints `LISTENING 127.0.0.1:<port>` to stdout and optionally writes the port to `--port-file <path>`).

Run the built-in wire-level self-tests:

```bash
python3 -B -m unittest discover -v -s tools/mock_upstream -p "test_*.py"
```

## Endpoints & Scenario Parameter Passing

- `GET /healthz`: returns `200 OK` with `{"status":"ok"}`.
- `POST /v1/chat/completions`: selects a scenario and parameters using the following priority (highest to lowest):
  1. `X-Mock-*` request headers (direct mock calls).
  2. JSON request body `"mock": { ... }` object (preserved end-to-end through FluxGate, which does not forward custom `X-Mock-*` headers).
  3. One-shot queued override via `POST /_control/next_scenario` (for unmodified OpenAI SDK clients).
  4. JSON `model` field aliases (`mock-lockstep`, `mock-fragmented`, `mock-error-401`, etc.) or `basic` default.
- Control endpoints (for test harnesses):
  - `POST /_control/lockstep/ack`: acknowledge an already-sent event `seq` on an active lockstep gate `id` matching its monotonic `generation` (JSON `{"id":"...","generation":1,"seq":0}` or query `?id=...&generation=1&seq=0`; `generation` is embedded in each lockstep SSE event's `"id": "chatcmpl-lockstep-g<generation>-<seq>"` and exposed by `/_control/lockstep/status`). Returns `400` if malformed/missing fields and `409 Conflict` for inactive gates, stale generations, or unsent sequences.
  - `GET /_control/lockstep/status?id=...`: inspect `generation`, `sent`, `acked`, `active`, `abandoned`, `timed_out`, and `completed` state.
  - `POST /_control/lockstep/reset`: abort/retire active owner(s) and clear one or all lockstep gates (monotonic generations never repeat).
  - `POST /_control/custom/ack`, `GET /_control/custom/status?id=...`, `POST /_control/custom/reset`: generation-tracked per-frame barrier controls for `custom_sse` (independent of downstream content receipt).
  - `GET /_control/aborts[?stream_id=...]`: inspect per-`stream_id` monotonic abort timestamps (also surfaced in `/_control/stats` under `abort_timestamps`).
  - `POST /_control/next_scenario`: enqueue a non-empty JSON parameter/scenario override object for the next `/v1/chat/completions` request.
  - `GET /_control/requests`: inspect recently received `/v1/chat/completions` requests (method, headers, body).
  - `GET /_control/stats`: inspect data-plane-only (`/v1/chat/completions`) live diagnostics (`generation`, `active_connections`, `total_connections`, `entered_streams`, `completed_streams`, `aborted_streams`, `burst_events_written`, `custom_events_written`, `bench_events_written`, `interim_responses_sent`, `last_abort_monotonic`, `abort_timestamps`, and `scenarios`). Excludes `/_control/*` and `/healthz` connections.
  - `POST /_control/reset`: reset stats counters (incrementing `generation`), clear recorded requests and queued overrides, and abort/retire all active lockstep gates and data-plane streams.

## Supported Scenarios

| Scenario | Description & Key Parameters (Header / `body.mock` key) |
|---|---|
| `basic` (default) | Standard OpenAI-compatible SSE stream (`role`, content deltas, `finish_reason: "stop"`, `data: [DONE]`, clean `0\r\n\r\n`; optional `content_type` override). |
| `lockstep` | Exclusive-ownership gate per `X-Mock-Lockstep-Id` / `lockstep_id` (concurrent duplicate returns `409 Conflict`). Flushes event `k` (`TCP_NODELAY`) and blocks until `seq=k` is acked (`events`, `step_timeout_ms`) or peer disconnects. Aborts without `0\r\n\r\n` or `[DONE]` on timeout/disconnect. |
| `fragmented` | Deterministically forces splits across HTTP headers, chunk size lines, 2/3/4-byte UTF-8, and `\r\n\r\n` / `\n\n` / `\r\r` delimiters in both HTTP chunking and `1..7` byte wire writes (`seed`, `min_chunk`, `max_chunk`, `delay_ms`). |
| `large_stream` | Streams valid small SSE events exceeding `total_bytes` (default `9 MiB` > Beast's 8 MiB default limit; `event_payload_bytes`). |
| `multiline_data` | Emits comments, mixed `\r\n` / `\n` / standalone `\r` line endings, `event:` / `id:` fields, multiple `data:` lines, and `\r\r`-terminated events. |
| `oversized_event` | Sends a single SSE event of `event_bytes` (default `70000`) with no blank line by default (`prefix_events`), or exact terminated size (`terminate: true`) for `N-1` / `N` / `N+1` boundary tests. Completes HTTP chunked framing (`0\r\n\r\n`) cleanly by default so SSE overflow is independent of HTTP truncation (`abort_http: true` optionally omits `0\r\n\r\n`). |
| `oversized_header` | Emits an HTTP/1.1 `200` header block of exact raw length `header_bytes` (including status line and `\r\n\r\n`, default `16385`) under fragmented writes (`fragmented`, `seed`, `delay_ms`). |
| `upstream_error` | Returns configurable status (`status` or `mock-error-401` / `429` / `500` / `mock-error-oversized`), `WWW-Authenticate`, `Retry-After`, exact body size (`error_body_bytes`), optional chunking (`chunked`), or mid-body truncation (`truncate_body`). |
| `informational_103` | Sends `interim_count` (default `1`) `1xx` interim responses (`interim_status`, default `103`, optional `interim_delay_ms`, default `0`) before final `200 text/event-stream`. |
| `delayed_103` | Sends spaced `103 Early Hints` interim responses (`interim_count`, default `3`; `interim_delay_ms`, default `250`) before final `200 text/event-stream`, aborting early if peer disconnects. |
| `bad_encoding` | Returns `200 text/event-stream` with `Content-Encoding: gzip` (configurable via `content_encoding`). |
| `bad_content_type` | Returns `200` with `Content-Type: text/event-stream-invalid` (`content_type`) and bounded JSON body. |
| `midstream_abort` | Emits `events` (default `2`) valid chunked SSE events then closes TCP abruptly without `0\r\n\r\n` or `data: [DONE]`. |
| `close_delimited` | Streams `200 text/event-stream` with neither `Transfer-Encoding` nor `Content-Length`, closing cleanly at EOF. |
| `trailing_incomplete` | Sends 1 complete SSE event followed by an unterminated `data:` fragment before clean `0\r\n\r\n`. |
| `delay_headers` | Increments `entered_streams` once POST is parsed, waits `delay_ms` (default `1000`) while monitoring for early EOF/reset, then sends `200 text/event-stream` + `[DONE]`. |
| `role_then_stall` | Immediately writes `200 text/event-stream` + one `role`-only SSE event, increments `entered_streams`, stalls `stall_ms` (default `1000`) while monitoring for early EOF/reset, then emits content (`content`) + `[DONE]`. |
| `slow_error_body` | Writes HTTP `status` (default `500`) with `Content-Length: total_bytes` (default `100`) and `initial_bytes` (default `10`), increments `entered_streams`, stalls `stall_ms` while monitoring for early EOF/reset, then writes remaining bytes. |
| `burst_stream` | Sets explicit small write watermarks (`write_high_water` default `16384`, `write_low_water` default `4096`), streams `event_count` (default `4096`) SSE events of `event_bytes` (default `4096`), incrementing `burst_events_written` only after each `drain()` completes, and aborts promptly on peer disconnect. |
| `custom_sse` | Emits caller-defined SSE `frames` (plain string or `{"text"\|"hex"\|"base64", "delay_ms", "barrier"}`), optional `prefix_text`/`prefix_hex`/`prefix_base64` (e.g. UTF-8 BOM), generation-tracked per-frame barriers (`gate_id`, `barrier`, `/_control/custom/*`), deterministic wire fragmentation (`fragment`, `seed`, `min_chunk`, `max_chunk`), optional `close_delimited`, and abrupt aborts (`finish_http: false`, `abort_after_frames`, `abort_mid_chunk`, `abort_raw_hex`). |
| `bench_stream` | Fixed-seed, fixed-length deterministic SSE workload (`mode`: `clean` \| `pattern_rich`, `seed`, `event_count`, `chunk_chars`, `pattern_every`, `patterns`, `interval_ms`, `initial_delay_ms`, `stall_after_events`, `stall_ms`, `stream_id`) with pre-encoded chunk caching and immediate disconnect abort tracking. |
