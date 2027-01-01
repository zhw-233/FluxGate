# FluxGate

[English](README.md) | **简体中文**

**C++20 大模型流式接入网关与跨事件文本脱敏**

> **当前项目状态 — 第 2 周已完成（`002-lifecycle-backpressure`）**：已完成加固版单线程 C++20 `Boost.Asio`/`Boost.Beast` HTTP/1.1 + SSE 流式网关（`POST /v1/chat/completions`、`GET /healthz`、`GET /stats`），具备排他性 `ResponseClaim` 单一响应所有权、带代际校验的四阶段超时（`RequestRead` / 累计 `FirstResponse` / `StreamIdle` / `DownstreamWrite`）、非阻塞 1 字节 `MSG_PEEK` 客户端断连级联取消、基于防溢出整数缩放的每 API Key RPM 令牌桶（O(1) 有界 LRU）+ 全局/单 Key 最大在途流准入控制、幂等 `close_once()` 资源回收、确定性故障注入 Mock 上游，以及全量 Debug + ASan/UBSan + OpenAI SDK 自动化验证。跨事件 AC 文本脱敏与 4 组自对照基准测试按第 3 周路线推进。
>
> *运行边界说明*：`rpm_limit` 与有效 `rpm_burst` 在启动时按精确 `60e9` 整数缩放容量校验上限（`rpm_limit <= UINT64_MAX / 1e9`、`effective_burst <= UINT64_MAX / 60e9`）；当触发 `FirstResponse` 超时或关机时，两端套接字、`active_connections`、`in_flight` 槽位及未发出的请求体均在 `close_once()` 中立即释放，而阻塞在操作系统 `getaddrinfo()` 中的 DNS 解析线程会异步结束并安全丢弃迟到结果（优雅停服时进程退出会等待活跃解析线程结束）。

## 规划核心能力

FluxGate 基于现代 C++20（`Boost.Asio`、`Boost.Beast`、`nlohmann::json`）构建，聚焦四个可验证的系统工程目标：

1. **HTTP/1.1 + SSE 增量流式转发（第 1 周）**：有界分块读取、WHATWG 规范 SSE 帧组装、清晰的 HTTP 正常完成 vs 异常截断语义，以及任意 TCP 拆包下的串行 chunked 实时写出。
2. **有界背压与生命周期安全（第 2 周）**：显式请求状态机、有界每会话内存、覆盖首字前与上游等待期的客户端断连探测、带代际校验的超时定时器与幂等单次清理。
3. **准入控制与故障韧性（第 2 周）**：每 API Key 的 RPM 令牌桶与最大在途活跃流限制，由确定性 Python 故障注入 Mock 上游进行自动化验证。
4. **跨事件流式文本脱敏（第 3 周）**：在 JSON 反转义后的 `choices[0].delta.content` 层运行固定词典 Aho-Corasick 自动机，跨 SSE 事件边界实时脱敏，并对比固定滞留（`L - 1`）与 AC 状态感知最小滞留的延迟代价。

## 项目文档

- 架构总设、状态机、不变量与范围红线：[docs/DESIGN.zh-CN.md](docs/DESIGN.zh-CN.md)（[英文原版](docs/DESIGN.md)）
- AI 与开发者工程护栏：[AGENTS.md](AGENTS.md)
- 当前里程碑（第 3 周）：[specs/003-ac-redaction-bench/spec.zh-CN.md](specs/003-ac-redaction-bench/spec.zh-CN.md) 与 [tasks.zh-CN.md](specs/003-ac-redaction-bench/tasks.zh-CN.md)（第 1 周已归档于 [specs/001-streaming-proxy/](specs/001-streaming-proxy/spec.zh-CN.md)，第 2 周已归档于 [specs/002-lifecycle-backpressure/](specs/002-lifecycle-backpressure/spec.zh-CN.md)）

## 环境依赖

### macOS（Homebrew）

```bash
brew install cmake ninja boost nlohmann-json googletest clang-format
```

### Ubuntu Linux（24.04+）

```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build libboost-dev nlohmann-json3-dev libgtest-dev clang-format python3
```

## 构建与一键验证

运行完整验证门禁（`clang-format` 格式检查 + `debug` 构建与单测 + `asan` ASan/UBSan 构建与单测）：

```bash
./scripts/check.sh
```

也可以按需运行单个 CMake 预设：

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

## 三周路线图

- **Day 0（已完成）**：仓库初始化、`DESIGN.md`、第 1 周规格、Homebrew/Ubuntu CMake 预设、ASan/UBSan CI、工具链冒烟测试。
- **第 1 周（`001-streaming-proxy`，已完成）**：单线程 `io_context` HTTP/1.1 SSE 流式代理、6 项硬大小限制、Python Mock 上游（步进握手流式证明与随机拆包）、OpenAI Python SDK 兼容验证。
- **第 2 周（`002-lifecycle-backpressure`，已完成）**：加固请求状态机、`GET /stats` 诊断端点、带代际校验的请求读/累计首响应/流空闲/下游写超时、非阻塞 1 字节 `MSG_PEEK` 客户端断连探测、幂等资源回收、精确整数 RPM + 全局/单 Key 最大在途流准入控制，以及自动化故障注入与 FD 基线恢复验证套件。
- **第 3 周（`003-ac-redaction-bench`）**：JSON 反转义后跨事件 AC 脱敏、固定 vs 状态感知滞留对比实验、Python 全量参考模型随机切分差分测试、4 组自对照压测报告、Linux ASan/UBSan CI。
