# Mock SSE Upstream (`tools/mock_upstream/`)

Zero-dependency Python 3 `asyncio` raw-TCP HTTP/1.1 + SSE mock upstream server for deterministic testing of FluxGate (`specs/001-streaming-proxy/spec.md`).

## Usage

Run standalone:

```bash
python3 tools/mock_upstream/server.py --host 127.0.0.1 --port 9000
```

Use `--port 0` for an ephemeral port (prints `LISTENING 127.0.0.1:<port>` to stdout and optionally writes the port to `--port-file <path>`).

Run the built-in wire-level self-tests:

```bash
python3 -B -m unittest discover -v -s tools/mock_upstream -p "test_*.py"
```

## Endpoints

- `GET /healthz`: returns `200 OK` with `{"status":"ok"}`.
- `POST /v1/chat/completions`: selects a scenario via `X-Mock-Scenario` header (takes precedence) or JSON `model` field (e.g. `mock-lockstep`, `mock-fragmented`, `mock-error-401`, or any standard model name for OpenAI-compatible `basic` SSE streaming).
- Control endpoints (for test harnesses):
  - `POST /_control/lockstep/ack`: acknowledge event `seq` for gate `id` (JSON `{"id":"...","seq":0}` or query `?id=...&seq=0`).
  - `GET /_control/lockstep/status?id=...`: inspect `sent`, `acked`, `timed_out`, and `completed` state.
  - `POST /_control/lockstep/reset`: reset one or all lockstep gates.
  - `GET /_control/requests`: inspect recently received `/v1/chat/completions` requests (method, headers, body).
  - `POST /_control/reset`: clear recorded requests and lockstep gates.

## Supported Scenarios

| Scenario | Description & Key Headers |
|---|---|
| `basic` (default) | Standard OpenAI-compatible SSE stream (`role`, content deltas, `finish_reason: "stop"`, `data: [DONE]`, clean `0\r\n\r\n`). |
| `lockstep` | Flushes event `k` (`TCP_NODELAY`) and blocks on gate `(X-Mock-Lockstep-Id, k)` until acked (`X-Mock-Events`, `X-Mock-Step-Timeout-Ms`). Aborts without `0\r\n\r\n` or `[DONE]` on timeout. |
| `fragmented` | Splits headers, HTTP chunk framing, 2/3/4-byte UTF-8, and `\r\n\r\n` / `\n\n` / `\r\r` delimiters into deterministic `1..7` byte writes (`X-Mock-Seed`, `X-Mock-Min-Chunk`, `X-Mock-Max-Chunk`, `X-Mock-Delay-Ms`). |
| `large_stream` | Streams valid small SSE events exceeding `X-Mock-Total-Bytes` (default `9 MiB` > Beast's 8 MiB default limit; `X-Mock-Event-Payload-Bytes`). |
| `multiline_data` | Emits comments, mixed `\r\n` / `\n` / standalone `\r` line endings, `event:` / `id:` fields, multiple `data:` lines, and `\r\r`-terminated events. |
| `oversized_event` | Sends a single SSE event of `X-Mock-Event-Bytes` (default `70000`) with no blank line by default (`X-Mock-Prefix-Events`), or exact terminated size (`X-Mock-Terminate: true`) for `N-1` / `N` / `N+1` boundary tests. |
| `oversized_header` | Emits an HTTP/1.1 `200` header block of exact raw length `X-Mock-Header-Bytes` (including status line and `\r\n\r\n`, default `16385`) under fragmented writes (`X-Mock-Fragmented`, `X-Mock-Seed`, `X-Mock-Delay-Ms`). |
| `upstream_error` | Returns configurable status (`X-Mock-Status` or `mock-error-401` / `429` / `500` / `mock-error-oversized`), `WWW-Authenticate`, `Retry-After`, exact body size (`X-Mock-Error-Body-Bytes`), optional chunking (`X-Mock-Chunked`), or mid-body truncation (`X-Mock-Truncate-Body`). |
| `informational_103` | Sends `X-Mock-Interim-Count` (default `1`) `1xx` interim responses (`X-Mock-Interim-Status`, default `103`) before final `200 text/event-stream`. |
| `bad_encoding` | Returns `200 text/event-stream` with `Content-Encoding: gzip` (configurable via `X-Mock-Content-Encoding`). |
| `bad_content_type` | Returns `200` with `Content-Type: text/event-stream-invalid` (`X-Mock-Content-Type`) and bounded JSON body. |
| `midstream_abort` | Emits `X-Mock-Events` (default `2`) valid chunked SSE events then closes TCP abruptly without `0\r\n\r\n` or `data: [DONE]`. |
| `close_delimited` | Streams `200 text/event-stream` with neither `Transfer-Encoding` nor `Content-Length`, closing cleanly at EOF. |
| `trailing_incomplete` | Sends 1 complete SSE event followed by an unterminated `data:` fragment before clean `0\r\n\r\n`. |
