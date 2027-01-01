# FluxGate

**English** | [简体中文](README.zh-CN.md)

**C++20 LLM Streaming Gateway & Cross-Event Text Redaction**

> **Project Status — Week 2 Complete (`002-lifecycle-backpressure`)**: Hardened single-threaded C++20 `Boost.Asio`/`Boost.Beast` HTTP/1.1 + SSE streaming proxy (`POST /v1/chat/completions`, `GET /healthz`, `GET /stats`) with exclusive `ResponseClaim` ownership, generation-guarded `RequestRead` / cumulative `FirstResponse` / `StreamIdle` / `DownstreamWrite` timeouts, nonblocking 1-byte `MSG_PEEK` client disconnect cancellation, per-API-key checked-integer RPM token bucket (O(1) bounded LRU) + global/per-key max in-flight admission control, idempotent `close_once()` teardown, deterministic fault-injection Mock upstream, and full Debug + ASan/UBSan + OpenAI SDK verification. Cross-event AC redaction and 4-group benchmarks are scheduled for Week 3 below.
>
> *Operational bounds*: `rpm_limit` and effective `rpm_burst` are validated against exact `60e9`-scaled `uint64_t` token capacity (`rpm_limit <= UINT64_MAX / 1e9`, `effective_burst <= UINT64_MAX / 60e9`); on `FirstResponse` timeout or shutdown, sockets, `active_connections`, `in_flight` slots, and unstarted request bodies are released immediately upon `close_once()`, while any OS-blocked `getaddrinfo()` DNS resolution thread finishes asynchronously (discarding its late result cleanly, though clean process exit waits for active resolver threads to finish).

## Planned Core Capabilities

FluxGate is designed around four verifiable systems engineering goals in modern C++20 (`Boost.Asio`, `Boost.Beast`, `nlohmann::json`):

1. **Incremental HTTP/1.1 + SSE Streaming (Week 1)**: Bounded reads, WHATWG-compliant SSE framing, explicit HTTP completion vs truncation semantics, and serialized downstream chunked flushing under arbitrary TCP fragmentation.
2. **Bounded Backpressure & Lifecycle Safety (Week 2)**: Explicit request state machine, bounded per-session memory, client disconnect detection across pre-TTFT and upstream waits, generation-guarded timeouts, and idempotent resource cleanup.
3. **Admission Control & Fault Resilience (Week 2)**: Per-API-key RPM token bucket and max in-flight active stream limits, verified against a deterministic Python fault-injecting Mock upstream.
4. **Cross-Event Streaming Redaction (Week 3)**: Aho-Corasick fixed-dictionary keyword redaction operating on JSON-unescaped `choices[0].delta.content` across SSE event boundaries, comparing fixed holdback (`L - 1`) against AC state-aware minimal holdback.

## Project Documentation

- Architecture, state machine, invariants, and scope boundaries: [docs/DESIGN.md](docs/DESIGN.md)
- AI & contributor engineering guardrails: [AGENTS.md](AGENTS.md)
- Active milestone (Week 3): [specs/003-ac-redaction-bench/spec.md](specs/003-ac-redaction-bench/spec.md) & [tasks.md](specs/003-ac-redaction-bench/tasks.md) (Week 1 archived under [specs/001-streaming-proxy/](specs/001-streaming-proxy/spec.md), Week 2 archived under [specs/002-lifecycle-backpressure/](specs/002-lifecycle-backpressure/spec.md))

## Prerequisites

### macOS (Homebrew)

```bash
brew install cmake ninja boost nlohmann-json googletest clang-format
```

### Ubuntu Linux (24.04+)

```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build libboost-dev nlohmann-json3-dev libgtest-dev clang-format python3
```

## Build & Verify

Run the full verification gate (formatting check + `debug` build/tests + `asan` ASan/UBSan build/tests):

```bash
./scripts/check.sh
```

Or run individual CMake presets:

```bash
cmake --preset debug
cmake --build --preset debug
ctest --preset debug

cmake --preset asan
cmake --build --preset asan
ctest --preset asan

cmake --preset release
cmake --build --preset release
ctest --preset release
```

## Roadmap

- **Day 0 (Done)**: Repository skeleton, `DESIGN.md`, Week 1 spec, Homebrew/Ubuntu CMake presets, ASan/UBSan CI, toolchain smoke tests.
- **Week 1 (`001-streaming-proxy`, Done)**: Single-threaded `io_context` HTTP/1.1 SSE streaming proxy, hard size limits, Python Mock upstream with lockstep delivery & random TCP fragmentation tests, OpenAI Python SDK verification.
- **Week 2 (`002-lifecycle-backpressure`, Done)**: Hardened request state machine, `GET /stats` diagnostics, generation-guarded request-read / cumulative first-response / stream-idle / downstream-write timeouts, nonblocking 1-byte `MSG_PEEK` client disconnect detection, idempotent cleanup, checked-integer RPM + global/per-key max in-flight admission control, and automated fault-injection + FD recovery suite.
- **Week 3 (`003-ac-redaction-bench`)**: Cross-event AC redaction on JSON-unescaped `delta.content`, fixed vs state-aware holdback experiment, Python full-text differential testing, 4-group self-controlled benchmark report, Linux ASan/UBSan CI.
