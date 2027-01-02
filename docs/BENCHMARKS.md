# FluxGate Benchmarks (Week 3 Self-Controlled Evaluation)

**English** | [简体中文](BENCHMARKS.zh-CN.md)

This report documents reproducible, self-controlled 4-group benchmarks for FluxGate (`003-ac-redaction-bench`), measuring proxy overhead, fixed (`L - 1`) vs. Aho-Corasick state-aware (`hold_depth[u]`) streaming redaction holdback cost, slow-consumer memory/FD boundedness, and active client cancellation teardown latency.

---

## 1. Environment & Reproduction Command

All measurements below were captured on a clean Release (`-O3`) build with a **fresh FluxGate process per group** and `POST /_control/reset` between groups.

| Field | Value |
|---|---|
| **Timestamp (UTC)** | `2027-01-02T08:05:38Z` (paced) / `2027-01-02T08:05:49Z` (unthrottled) |
| **Git Commit** | `06286c8d03819240a4f7869dee1fdabffa285390` (`git_dirty: false`) |
| **Build Preset & Flags** | `Release` (`-O3 -DNDEBUG`, single-threaded `asio::io_context`) |
| **Compiler** | `Apple clang version 21.0.0 (clang-2100.1.1.101)` |
| **Host OS / Arch** | `macOS-27.2.1-arm64-arm-64bit-Mach-O` (`arm64`) |
| **CPU** | `Apple M5` (10 logical CPUs) |
| **Python Harness** | `Python 3.15.3` (stdlib only, zero third-party deps) |

### Exact Reproduction Commands

```bash
# 1. Build Release (-O3) binary
cmake --preset release && cmake --build --preset release

# 2. Primary 4-group paced benchmark (2.0 ms/token cadence, 120 measured + 16 warmup requests/workload)
python3 -B tools/bench/run_bench.py \
  --fluxgate-bin build/release/fluxgate \
  --output-json build/release/bench_paced.json

# 3. Companion unthrottled loopback throughput benchmark (0.0 ms interval, 200 measured + 20 warmup)
python3 -B tools/bench/run_bench.py \
  --fluxgate-bin build/release/fluxgate \
  --interval-ms 0 --requests 200 --concurrency 16 --warmup 20 --event-count 64 \
  --output-json build/release/bench_unthrottled.json
```

### Fixed Controlled Parameters

- **Deterministic stream generator**: `MockUpstreamServer` `bench_stream`, `seed = 20270301`, `event_count = 64` content SSE events per stream (`+1` leading `role: "assistant"` empty-content frame, `+1` `finish_reason: "stop"` frame, `+1` `data: [DONE]` frame), `chunk_chars = 8` bytes per content event.
- **Dictionary**: 64 fixed literal patterns (`2,747` total bytes, max pattern length `L = 64` bytes -> fixed holdback `L - 1 = 63` bytes), replacement `"[REDACTED]"`.
- **Workloads**:
  - `clean`: deterministic lowercase text with **0** dictionary matches (isolates holdback latency on normal traffic under a 64-byte dictionary).
  - `pattern_rich`: identical event count and per-event byte length with cross-event dictionary matches spliced every `8` events (`pattern_every = 8`).
- **Correctness oracle**: Every single measured request across all 4 groups is checked for HTTP `200` chunked completion (`0\r\n\r\n`), terminal framing, and **100% byte-for-byte equality** against an independent full-text Python leftmost-longest reference oracle.
- **TTFT definition**: Elapsed wall time from client request write start to receipt of the **first SSE event carrying non-empty decoded `choices[0].delta.content`** (ignoring leading `role`-only frames). Percentiles use exact **nearest-rank** (`ceil(p/100 * N)`).

---

## 2. Primary 4-Group Paced Streaming Results (`interval_ms = 2.0`, Concurrency = 16)

16 excluded warmup requests followed by **120 measured requests** per group/workload (`64` content events x `8` bytes at `2.0 ms/event` cadence).

### Groups 1–3: TTFT & End-to-End Latency Comparison

| Group | Workload | Completed | Failure Rate | TTFT P50 (ms) | TTFT P95 (ms) | TTFT P99 (ms) | E2E P50 (ms) | E2E P95 (ms) | E2E P99 (ms) | Throughput (req/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Group 1** — Direct Client -> Mock | `clean` | 120/120 | 0.00% | 1.560 | 2.016 | 2.071 | 144.003 | 156.368 | 156.643 | 100.6 |
| **Group 2** — FluxGate (`--redact-mode off`) | `clean` | 120/120 | 0.00% | 2.041 | 2.999 | 3.464 | 143.331 | 152.388 | 153.408 | 102.1 |
| **Group 3A** — FluxGate (`--redact-mode fixed`, `L-1=63B`) | `clean` | 120/120 | 0.00% | **17.473** | 18.810 | 19.180 | 145.799 | 156.176 | 157.044 | 99.7 |
| **Group 3B** — FluxGate (`--redact-mode state-aware`) | `clean` | 120/120 | 0.00% | **2.237** | 4.596 | 4.761 | 144.164 | 154.971 | 155.640 | 100.9 |
| **Group 1** — Direct Client -> Mock | `pattern_rich` | 120/120 | 0.00% | 1.417 | 2.051 | 2.096 | 141.783 | 157.430 | 158.209 | 102.4 |
| **Group 2** — FluxGate (`--redact-mode off`) | `pattern_rich` | 120/120 | 0.00% | 1.934 | 2.833 | 3.075 | 143.227 | 154.604 | 154.844 | 101.2 |
| **Group 3A** — FluxGate (`--redact-mode fixed`, `L-1=63B`) | `pattern_rich` | 120/120 | 0.00% | **16.347** | 18.018 | 18.041 | 147.817 | 154.355 | 155.303 | 99.6 |
| **Group 3B** — FluxGate (`--redact-mode state-aware`) | `pattern_rich` | 120/120 | 0.00% | **2.095** | 2.947 | 3.605 | 147.800 | 154.003 | 156.153 | 99.1 |

**Key Takeaways (Groups 1–3)**:
- **Proxy pass-through overhead (Group 2 vs. Group 1)**: `+0.481 ms` (`clean`) / `+0.517 ms` (`pattern_rich`) at TTFT P50, with `0.00%` failures across all 240 measured streams (`normal_completion = 272` including 32 warmups).
- **Fixed vs. State-Aware holdback contrast (Group 3A vs. Group 3B)**:
  - Under `fixed` (`L - 1 = 63 B`) with 8-byte tokens at `2.0 ms/event`, FluxGate must hold the first 7 tokens (`56 B < 63 B`) until event #8 arrives (`64 B`), adding **`+15.432 ms`** (`clean`) / **`+14.413 ms`** (`pattern_rich`) to TTFT P50 over pass-through.
  - Under `state-aware` (`hold_depth[u]`), clean leading tokens have `hold_depth == 0` and release immediately on event #1, adding only **`+0.196 ms`** (`clean`) / **`+0.161 ms`** (`pattern_rich`) to TTFT P50 over pass-through — eliminating **~98.7%** of fixed-holdback TTFT latency while producing byte-for-byte identical redacted output.

### Group 4: Slow Consumers & Active Client Cancellations (Under Active `state-aware` Redaction)

Fresh FluxGate process (`--redact-mode state-aware`, `--max-in-flight 64`), exercising 16 concurrent slow consumers (`SO_RCVBUF = 4096`, `150 ms` initial stall + periodic drain pauses) followed by 48 active concurrent client cancellations (`concurrency = 8`, unique per-stream `stream_id` abort timestamps).

| Metric | Observed Value |
|---|---|
| **Slow consumers completed** | `16 / 16` (`0.00%` failure rate, 100% oracle-verified) |
| **Active cancellations recorded** | `48 / 48` (`0.00%` failure rate; `close_reasons.client_disconnected = 48`) |
| **Cancellation teardown latency (client close -> Mock abort)** | P50 = `0.907 ms`, P95 = `1.069 ms`, P99 = `1.105 ms`, max = `1.105 ms` (min `0.386 ms`, mean `0.868 ms`) |
| **Live FluxGate RSS** (`ps -o rss=` on macOS, sampled every `25.0 ms`, `11` samples) | baseline = `2,752 KiB` (~2.69 MiB), peak sampled = `3,792 KiB` (~3.70 MiB), final = `3,792 KiB`, `VmHWM` = N/A (macOS; reported on Linux via `/proc/<pid>/status`) |
| **Open file descriptors (`GET /stats`)** | idle baseline = `10`, post-run = `10` (exact return to baseline: `true`) |
| **Concurrency / in-flight recovery** | `peak_in_flight = 14`, post-run `in_flight = 0`, `active_connections = 1` (the `/stats` query itself) |
| **Configured per-session buffer ceilings** | `max_request_header_bytes = 16,384`, `max_request_body_bytes = 1,048,576`, `max_upstream_header_bytes = 16,384`, `max_error_body_bytes = 65,536`, `max_read_chunk_bytes = 8,192`, `max_sse_event_bytes = 65,536`, `max_in_flight = 64` |

---

## 3. Companion Unthrottled Loopback Throughput Run (`interval_ms = 0.0`, Concurrency = 16)

20 excluded warmup requests followed by **200 measured requests** per group/workload with zero inter-event delay (`64` content events + `role` + `finish_reason` + `[DONE]` = `67` SSE frames/stream).

| Group | Workload | Completed | Failure Rate | TTFT P50 (ms) | E2E P50 (ms) | E2E P99 (ms) | Throughput (req/s) |
|---|---|---:|---:|---:|---:|---:|---:|
| **Group 1** — Direct Client -> Mock | `clean` | 200/200 | 0.00% | 3.795 | 3.951 | 5.501 | 2,165.6 |
| **Group 2** — FluxGate (`off`) | `clean` | 200/200 | 0.00% | 4.995 | 5.302 | 7.295 | 2,089.6 |
| **Group 3A** — FluxGate (`fixed`) | `clean` | 200/200 | 0.00% | 2.437 | 6.596 | 9.248 | 1,946.2 |
| **Group 3B** — FluxGate (`state-aware`) | `clean` | 200/200 | 0.00% | 2.390 | 6.634 | 9.947 | 1,854.9 |
| **Group 1** — Direct Client -> Mock | `pattern_rich` | 200/200 | 0.00% | 3.751 | 3.913 | 5.216 | 2,164.0 |
| **Group 2** — FluxGate (`off`) | `pattern_rich` | 200/200 | 0.00% | 4.898 | 5.133 | 7.153 | 2,065.8 |
| **Group 3A** — FluxGate (`fixed`) | `pattern_rich` | 200/200 | 0.00% | 2.633 | 5.183 | 7.761 | 2,175.2 |
| **Group 3B** — FluxGate (`state-aware`) | `pattern_rich` | 200/200 | 0.00% | 2.782 | 5.415 | 8.108 | 2,054.9 |

Group 4 in the companion run recorded `16/16` slow consumers completed, `48/48` cancellations aborted (`P50 = 0.894 ms`, `P95 = 1.236 ms`, `P99 = 1.245 ms`), live RSS `2,784 KiB -> 3,792 KiB`, and exact FD return (`10 -> 10`).

---

## 4. Scope Boundaries & Methodology Honesty

1. **Co-located loopback harness**: Both the Python `asyncio` benchmark client and `MockUpstreamServer` run in the same Python process on `127.0.0.1` alongside the single-threaded C++20 FluxGate binary. In the unthrottled (`0 ms`) run, Python event-loop scheduling is a significant contributor to both baseline throughput (`~2.16k req/s`) and why Group 3 TTFT appears slightly lower than Group 1 (FluxGate decouples upstream socket draining from client reading inside the shared Python loop). Consequently, unthrottled numbers measure co-located loopback headroom rather than an isolated network-saturated C++ load generator.
2. **RSS sampling cadence**: On macOS, `ps -o rss=` samples live resident memory every `25 ms` (it does not expose a kernel high-water mark like Linux `VmHWM`), so transient sub-25 ms allocation spikes could fall between samples. Memory boundedness is therefore evidenced **jointly** by sampled live RSS (`~3.7 MiB` peak) and the hard per-session buffer ceilings plus the compact `< 16 MiB` startup-only `AcAutomaton` (`~6.0 MiB` at max 256 KiB dictionary).
3. **Plaintext HTTP/1.1 & fixed-dictionary scope**: Benchmarks cover plaintext HTTP/1.1 SSE streaming on a single-threaded `asio::io_context` with exact UTF-8 fixed-dictionary redaction on single-choice `choices[0].delta.content`. They do **not** measure upstream TLS handshake cost, multi-threaded scaling, general DLP/regex scanning, or external third-party gateway comparisons.
