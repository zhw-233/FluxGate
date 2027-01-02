# FluxGate

**English** | [简体中文](README.zh-CN.md)

**C++20 LLM Streaming Gateway & Cross-Event Text Redaction**

> **Project Status — Week 3 Capstone Complete (`003-ac-redaction-bench`)**: All three core milestones (`001-streaming-proxy`, `002-lifecycle-backpressure`, `003-ac-redaction-bench`) are implemented and verified under Debug, Release (`-O3`), ASan/UBSan, and official OpenAI Python SDK tests. FluxGate provides a single-threaded C++20 `Boost.Asio`/`Boost.Beast` HTTP/1.1 + SSE streaming gateway (`POST /v1/chat/completions`, `GET /healthz`, `GET /stats`) with exclusive `ResponseClaim` ownership, generation-guarded four-phase timeouts, nonblocking 1-byte `MSG_PEEK` client disconnect cancellation, per-API-key checked-integer RPM token bucket + global/per-key max in-flight admission control, compact startup-compiled cross-event Aho-Corasick text redaction (`fixed` vs `state-aware` `hold_depth[u]` on JSON-unescaped `choices[0].delta.content` with fail-closed envelope & UTF-8/size bounds), independent Python full-text differential testing (120 seeded fuzz cases), and a reproducible 4-group self-controlled benchmark suite ([docs/BENCHMARKS.md](docs/BENCHMARKS.md)).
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
- Reproducible 4-group Release (`-O3`) benchmark report: [docs/BENCHMARKS.md](docs/BENCHMARKS.md)
- AI & contributor engineering guardrails: [AGENTS.md](AGENTS.md)
- Milestone specifications: [specs/001-streaming-proxy/](specs/001-streaming-proxy/spec.md), [specs/002-lifecycle-backpressure/](specs/002-lifecycle-backpressure/spec.md), and [specs/003-ac-redaction-bench/](specs/003-ac-redaction-bench/spec.md) ([tasks.md](specs/003-ac-redaction-bench/tasks.md))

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
- **Week 3 (`003-ac-redaction-bench`, Done)**: Compact startup-compiled Aho-Corasick cross-event redaction on JSON-unescaped `choices[0].delta.content` (`fixed` vs `state-aware` `hold_depth[u]`), fail-closed WHATWG SSE/JSON state machine with strict outbound size bounds, `CloseReason::RedactionError`, independent Python full-text differential fuzz suite (120 seeded cases + barrier holdback contrast + adversarial fail-closed tests), and reproducible 4-group Release (`-O3`) benchmark report ([docs/BENCHMARKS.md](docs/BENCHMARKS.md)).
