# FluxGate Benchmarks (Week 3 Self-Controlled Evaluation)

**English** | [简体中文](BENCHMARKS.zh-CN.md)

This report documents reproducible, self-controlled 4-group benchmarks for FluxGate (`003-ac-redaction-bench`), measuring proxy overhead, fixed (`L - 1`) vs. Aho-Corasick state-aware (`hold_depth[u]`) streaming redaction holdback cost, slow-consumer memory/FD boundedness, and active client cancellation teardown latency.

---

## 1. Environment & Reproduction Command

All measurements below were captured on a clean Release (`-O3`) build with a **fresh FluxGate process per group** and `POST /_control/reset` between groups.

| Field | Value |
|---|---|
| **Timestamp (UTC)** | `2027-01-02T09:54:28Z` (paced) / `2027-01-02T09:54:40Z` (unthrottled) |
| **Git Commit** | `c898acc32d67c07330409e2d167bcd0454893970` (`git_dirty: false`) |
| **Build Preset & Flags** | `Release` (`-O3 -DNDEBUG`, single-threaded `asio::io_context`) |
| **Compiler** | `Apple clang version 21.0.0 (clang-2100.1.1.101)` |
| **Host OS / Arch** | `macOS-27.2.1-arm64-arm-64bit-Mach-O` (`arm64`) |
| **CPU** | `Apple M5` (10 logical CPUs) |
| **Python Harness** | `Python 3.15.3` (stdlib only, zero third-party deps) |

### Exact Reproduction Commands

```bash
# 1. Build Release (-O3) binary
cmake --preset release && cmake --build --preset release

# 2. Primary 4-group paced benchmark (2.0 ms/token cadence in Groups 1–3; Group 4 backpressure + cancellation)
python3 -B tools/bench/run_bench.py \
  --fluxgate-bin build/release/fluxgate \
  --output-json build/release/bench_paced.json

# 3. Companion unthrottled loopback throughput benchmark (0.0 ms interval in Groups 1–3)
python3 -B tools/bench/run_bench.py \
  --fluxgate-bin build/release/fluxgate \
  --interval-ms 0 --requests 200 --concurrency 16 --warmup 20 --event-count 64 \
  --output-json build/release/bench_unthrottled.json
```

### Fixed Controlled Parameters

- **Deterministic stream generator**: `MockUpstreamServer` `bench_stream`, `seed = 20270301`, `event_count = 64` content SSE events per stream (`+1` leading `role: "assistant"` empty-content frame, `+1` `finish_reason: "stop"` frame, `+1` `data: [DONE]` frame), `chunk_chars = 8` bytes per content event.
- **Dictionary**: 64 fixed literal patterns (`2,747` total bytes, max pattern length `L = 64` bytes -> fixed holdback `L - 1 = 63` bytes), replacement `"[REDACTED]"`.
- **Groups 1–3 controls**:
  - Paced run: `interval_ms = 2.0`, `concurrency = 16`, `warmup = 16` (excluded from metrics), `measured = 120` per workload.
  - Unthrottled companion run: `interval_ms = 0.0`, `concurrency = 16`, `warmup = 20` (excluded), `measured = 200` per workload.
  - `clean` workload: deterministic lowercase text with **0** dictionary matches (isolates holdback latency on normal traffic under a 64-byte dictionary).
  - `pattern_rich` workload: identical event count and per-event byte length with cross-event dictionary pattern insertions attempted every `8` events (`pattern_every_attempted = 8`); for `seed = 20270301`, **6** non-overlapping cross-event matches are spliced (at boundaries 8, 24, 32, 40, 48, and 56; boundary 16 is skipped by the non-overlap guard after the 64-byte pattern at boundary 8).
- **Group 4 controls** (fresh `--redact-mode state-aware` process, `warmup = 0` so idle baseline `open_fds` and `baseline_rss_kib` are captured prior to traffic, `interval_ms = 0.0`):
  - Phase 4A (slow consumers): `16` concurrent blocking sockets (`SO_RCVBUF = 4096`) in a dedicated 16-worker `ThreadPoolExecutor` (`slow_concurrency = 16`), each pausing `150 ms` after chunk 1 and `5 ms` every 4 chunks while draining the same `64 x 8 B` `pattern_rich` benchmark workload (`peak_in_flight = 16` concurrent sessions for live RSS & FD verification; note that because the `64 x 8 B` payload fits within kernel socket buffers during the 150 ms pause, sustained multi-MiB upstream TCP backpressure plateau + resume is independently proven by `e2e_redaction_diff::test_redaction_backpressure_stall_and_resume_with_oracle` over `4,096 x 1 KiB` with bounded `SO_SNDBUF = 16,384`).
  - Phase 4B (active cancellations): `48` requests (`cancel_concurrency = 8`), each with unique `stream_id` (`bench_stream` `clean`, `stall_after_events = 2`, `stall_ms = 10000`), closed immediately after receiving the first non-empty content event.
  - Isolated RSS sampling thread: dedicated OS thread polling live RSS independently of both the asyncio event loop and slow-consumer threads (`requested_interval = 25.0 ms`), recording actual sample timestamps.
- **Verification scope per group**:
  - **Groups 1–3**: Group 1 warmup establishes the deterministic unredacted reference text (`clean` = 0 matches, `pattern_rich` = 6 matches); every measured request in Groups 1 & 2 verifies HTTP `200` chunked `0\r\n\r\n` completion, `finish_reason`, `[DONE]`, and exact unredacted equality; every measured request in Groups 3A & 3B verifies HTTP `200` chunked `0\r\n\r\n` completion, `finish_reason`, `[DONE]`, and **100% byte-for-byte equality** against an independent full-text Python leftmost-longest reference oracle.
  - **Group 4A (slow consumers)**: Every slow consumer verifies HTTP `200` canonical `0\r\n\r\n` + EOF, `finish_reason`, `[DONE]`, and 100% oracle text equality.
  - **Group 4B (active cancellations)**: Clients intentionally close right after first non-empty content; verification asserts `abort_ts >= t_close`, `48/48` recorded Mock aborts, `GET /stats` `close_reasons.client_disconnected == 48` (0 error close reasons), `in_flight == 0`, and exact `open_fds` return to idle baseline.
- **TTFT & percentile definitions**: TTFT measures elapsed wall time from client request write start to receipt of the **first SSE event carrying non-empty decoded `choices[0].delta.content`** (ignoring leading `role`-only frames). Percentiles use exact **nearest-rank** (`ceil(p/100 * N)`).

---

## 2. Primary 4-Group Paced Streaming Results (`interval_ms = 2.0`, Concurrency = 16)

### Groups 1–3: TTFT & End-to-End Latency Comparison

| Group | Workload | Completed | Failure Rate | TTFT P50 (ms) | TTFT P95 (ms) | TTFT P99 (ms) | E2E P50 (ms) | E2E P95 (ms) | E2E P99 (ms) | Throughput (req/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Group 1** — Direct Client -> Mock | `clean` | 120/120 | 0.00% | 1.397 | 2.067 | 2.187 | 144.040 | 159.199 | 159.560 | 100.3 |
| **Group 2** — FluxGate (`--redact-mode off`) | `clean` | 120/120 | 0.00% | 1.765 | 3.116 | 3.219 | 144.496 | 156.370 | 156.708 | 101.1 |
| **Group 3A** — FluxGate (`--redact-mode fixed`, `L-1=63B`) | `clean` | 120/120 | 0.00% | **16.566** | 18.893 | 18.902 | 144.435 | 157.124 | 157.613 | 100.3 |
| **Group 3B** — FluxGate (`--redact-mode state-aware`) | `clean` | 120/120 | 0.00% | **2.034** | 4.550 | 4.719 | 147.555 | 157.308 | 157.357 | 99.7 |
| **Group 1** — Direct Client -> Mock | `pattern_rich` | 120/120 | 0.00% | 0.912 | 2.039 | 2.079 | 142.785 | 154.051 | 154.938 | 102.9 |
| **Group 2** — FluxGate (`--redact-mode off`) | `pattern_rich` | 120/120 | 0.00% | 2.251 | 2.914 | 3.491 | 143.711 | 154.932 | 155.371 | 101.5 |
| **Group 3A** — FluxGate (`--redact-mode fixed`, `L-1=63B`) | `pattern_rich` | 120/120 | 0.00% | **16.693** | 19.262 | 19.287 | 148.016 | 155.352 | 156.731 | 99.2 |
| **Group 3B** — FluxGate (`--redact-mode state-aware`) | `pattern_rich` | 120/120 | 0.00% | **1.885** | 3.023 | 3.392 | 146.953 | 158.487 | 158.644 | 98.8 |

**Key Takeaways (Groups 1–3)**:
- **Proxy pass-through overhead (Group 2 vs. Group 1)**: `+0.368 ms` (`clean`) / `+1.339 ms` (`pattern_rich`) at TTFT P50, with `0.00%` failures across all 240 measured streams (`normal_completion = 272` including 32 warmups).
- **Fixed vs. State-Aware holdback contrast (Group 3A vs. Group 3B)**:
  - Under `fixed` (`L - 1 = 63 B`) with 8-byte tokens at `2.0 ms/event`, FluxGate must hold the first 7 tokens (`56 B < 63 B`) until event #8 arrives (`64 B`), adding **`+14.801 ms`** (`clean`) / **`+14.442 ms`** (`pattern_rich`) to TTFT P50 over pass-through.
  - Under `state-aware` (`hold_depth[u]`), clean leading tokens have `hold_depth == 0` and release immediately on event #1: on `clean`, TTFT P50 adds only **`+0.269 ms`** over pass-through — removing **98.18%** of the **additional TTFT over pass-through** (reducing **total TTFT** by **87.72%**); on `pattern_rich`, TTFT P50 is `1.885 ms` (`-0.366 ms` vs. pass-through, within sub-millisecond loopback scheduling variance — eliminating the `+14.442 ms` fixed-holdback penalty and reducing **total TTFT** by **88.71%**), while producing byte-for-byte identical redacted output.

### Group 4: Slow Consumers & Active Client Cancellations (Under Active `state-aware` Redaction)

| Metric | Observed Value |
|---|---|
| **Slow consumers completed** | `16 / 16` (`0.00%` failure rate; `close_reasons.normal_completion = 16`, full terminal + oracle verified) |
| **Active cancellations recorded** | `48 / 48` (`0.00%` failure rate; `close_reasons.client_disconnected = 48`, 0 error close reasons) |
| **Cancellation teardown latency (client close -> Mock abort)** | P50 = `0.941 ms`, P95 = `1.251 ms`, P99 = `1.290 ms`, max = `1.290 ms` (min `0.308 ms`, mean `0.910 ms`) |
| **Live FluxGate RSS** (`ps -o rss=` on macOS, isolated thread, requested `25.0 ms`, measured mean `25.528 ms` [min `19.779`, max `35.059`], `13` samples) | baseline = `2,752 KiB` (~2.69 MiB), peak sampled = `3,936 KiB` (~3.84 MiB), final = `3,936 KiB`, `VmHWM` = N/A (macOS; reported on Linux via `/proc/<pid>/status`) |
| **Open file descriptors (`GET /stats`)** | idle baseline = `10`, post-run = `10` (exact return to baseline: `true`) |
| **Concurrency / in-flight recovery** | `peak_in_flight = 16` (all 16 slow consumers concurrently active), post-run `in_flight = 0`, `active_connections = 1` (the `/stats` query itself) |
| **Configured per-session buffer ceilings** | `max_request_header_bytes = 16,384`, `max_request_body_bytes = 1,048,576`, `max_upstream_header_bytes = 16,384`, `max_error_body_bytes = 65,536`, `max_read_chunk_bytes = 8,192`, `max_sse_event_bytes = 65,536`, `max_in_flight = 64` |

---

## 3. Companion Unthrottled Loopback Throughput Run (`interval_ms = 0.0`, Concurrency = 16)

20 excluded warmup requests followed by **200 measured requests** per group/workload with zero inter-event delay (upstream workload: `64` content events + `role` + `finish_reason` + `[DONE]` = `67` upstream SSE frames/stream; downstream frame counts vary under redaction holdback/suppression).

| Group | Workload | Completed | Failure Rate | TTFT P50 (ms) | E2E P50 (ms) | E2E P99 (ms) | Throughput (req/s) |
|---|---|---:|---:|---:|---:|---:|---:|
| **Group 1** — Direct Client -> Mock | `clean` | 200/200 | 0.00% | 3.936 | 5.833 | 7.168 | 2,070.7 |
| **Group 2** — FluxGate (`off`) | `clean` | 200/200 | 0.00% | 4.727 | 5.479 | 7.152 | 2,124.6 |
| **Group 3A** — FluxGate (`fixed`) | `clean` | 200/200 | 0.00% | 2.262 | 6.354 | 10.359 | 1,920.8 |
| **Group 3B** — FluxGate (`state-aware`) | `clean` | 200/200 | 0.00% | 2.191 | 6.498 | 9.771 | 1,875.7 |
| **Group 1** — Direct Client -> Mock | `pattern_rich` | 200/200 | 0.00% | 3.769 | 5.544 | 7.281 | 2,076.8 |
| **Group 2** — FluxGate (`off`) | `pattern_rich` | 200/200 | 0.00% | 4.974 | 5.535 | 6.890 | 2,133.0 |
| **Group 3A** — FluxGate (`fixed`) | `pattern_rich` | 200/200 | 0.00% | 2.546 | 5.075 | 8.293 | 2,173.3 |
| **Group 3B** — FluxGate (`state-aware`) | `pattern_rich` | 200/200 | 0.00% | 2.442 | 5.342 | 8.725 | 2,111.8 |

Group 4 in the companion run recorded `16/16` slow consumers completed, `48/48` cancellations aborted (`client_disconnected = 48`, P50 = `0.831 ms`, P95 = `1.495 ms`, P99 = `3.827 ms`), live RSS `2,816 KiB -> 3,936 KiB` (measured mean sampling interval `25.004 ms`, 14 samples), `peak_in_flight = 16`, and exact FD return (`10 -> 10`).

---

## 4. Scope Boundaries & Methodology Honesty

1. **Co-located loopback harness**: Both the Python `asyncio` benchmark client and `MockUpstreamServer` run in the same Python process on `127.0.0.1` alongside the single-threaded C++20 FluxGate binary. In the unthrottled (`0 ms`) run, Python event-loop scheduling is a major contributor to both baseline throughput (`~2.1k req/s`) and why Group 3 TTFT appears slightly lower than Group 1 (FluxGate decouples upstream socket draining from client reading inside the shared Python loop). Consequently, unthrottled numbers measure co-located loopback headroom rather than an isolated network-saturated C++ load generator.
2. **RSS sampling cadence**: On macOS, `ps -o rss=` samples live resident memory via an isolated OS thread (`~25.0 ms` measured mean interval) and does not expose a kernel high-water mark like Linux `VmHWM`, so transient sub-25 ms allocation spikes could fall between samples. Memory boundedness is therefore evidenced **jointly** by sampled live RSS (`~3.8 MiB` peak at 16 concurrent slow streams) and the hard per-session buffer ceilings plus the compact `< 16 MiB` startup-only `AcAutomaton` (`~6.0 MiB` at max 256 KiB dictionary).
3. **Plaintext HTTP/1.1 & fixed-dictionary scope**: Benchmarks cover plaintext HTTP/1.1 SSE streaming on a single-threaded `asio::io_context` with exact UTF-8 fixed-dictionary redaction on single-choice `choices[0].delta.content`. They do **not** measure upstream TLS handshake cost, multi-threaded scaling, general DLP/regex scanning, or external third-party gateway comparisons.
