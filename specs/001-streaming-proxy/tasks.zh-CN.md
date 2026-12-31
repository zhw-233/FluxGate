# 第 1 周任务清单（`001-streaming-proxy`）

[English](tasks.md) | **简体中文**

遵循铁律 2：在编写 C++ 代理实现**之前**，先构建独立的 Python Mock 上游与 E2E 验收套件。

- [x] **T1.1 — Mock SSE 上游与故障/分片服务器**：实现零依赖 Python 3 `asyncio` 原始 TCP 服务 `tools/mock_upstream/server.py`，支持 `lockstep`、`fragmented`、`large_stream`（>8 MiB）、`multiline_data`、`oversized_event`、`oversized_header`（`N-1`/`N`/`N+1`）、`upstream_error`（`401`/`429`/`500`/超限）、`informational_103`、`bad_encoding`、`bad_content_type` 与 `midstream_abort`（HTTP chunked 帧截断）。
- [x] **T1.2 — 独立 E2E 验收套件（接入 CTest）**：实现 `tests/e2e/test_streaming_proxy.py` 并在 `CMakeLists.txt` 中通过 `find_package(Python3 ...)` + `add_test` 注册。覆盖 `lockstep` 逐事件送达、碎包、>8 MiB 流、HTTP 帧层截断诚实性（无 `0\r\n\r\n` 终结块且无伪造 `[DONE]`）、头/体/事件大小边界（`N-1`/`N`/`N+1`）、`Expect: 100-continue`（`417`）、内容协商（`Content-Type`、`Content-Encoding`、`103`、`401`/`429` 头透传）及可选的 OpenAI Python SDK 流式兼容测试。
- [x] **T1.3 — `SseFramer` 与原始头字节预算单元测试**：实现有界 WHATWG SSE 帧组装器（`include/fluxgate/sse_framer.hpp`、`src/sse_framer.cpp`），支持立即 `\r` + `skip_next_lf_` 与原始线缆字节统计，并补齐 1 字节/随机字节切分 GTest 单测（`tests/sse_framer_test.cpp`）。
- [ ] **T1.4 — 单线程异步代理核心**：实现 `Config`（6 项可配上限）、`Session`（显式状态机含 `WritingDownstreamHeaders`、`buffer_body` 流式契约含 SSE `body_limit(boost::none)`、独立原始头字节上限、`close_once`、串行读写循环）、`Server` 与 CLI 入口（`src/main.cpp`），提供 `/healthz` 与 `POST /v1/chat/completions`。
- [ ] **T1.5 — 全量验证与跨提供商独立审查**：运行 `./scripts/check.sh`（格式 + Debug + ASan/UBSan + CTest E2E），使用真实 OpenAI Python SDK 实测，并在里程碑封版前发起跨提供商 GPT 独立审查。
