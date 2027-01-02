# FluxGate 设计文档

[English](DESIGN.md) | **简体中文**

**项目**：FluxGate —— C++20 大模型流式接入网关与跨事件文本脱敏  
**状态**：第 3 周收官完成（`001-streaming-proxy`、`002-lifecycle-backpressure` 与 `003-ac-redaction-bench` 已验收）

---

## 1. 目标与严格的范围红线

FluxGate 聚焦于可验证的 C++20 系统工程能力：异步网络 I/O、慢消费者场景下的有界每会话内存、无竞态的超时/取消资源回收、可复现的故障注入测试，以及跨 SSE 事件的流式 Aho-Corasick 脱敏。

| 必须保留（3 周核心） | 有余力再做（核心绿灯后再考虑） | 明确砍掉（本期非目标） |
|---|---|---|
| C++20 `Boost.Asio` / `Boost.Beast` 异步代理（单线程 `io_context`） | 单次请求的 HTTPS 上游连接（无连接池） | 上游 TLS 连接池 |
| HTTP/1.1 + SSE 增量转发（`POST /v1/chat/completions`） | 估算式 TPM 预留 + 最终对账 | 逐块精确实时 TPM 计费 |
| 硬大小限制、有界缓冲、慢消费者背压 | 明确预提交拒绝时的单条备用路由 | 动态 TTFT 分位数路由权重 |
| 超时、客户端断连取消、幂等单次清理 | 多线程 `io_context` + TSan 验证 | 非幂等 `POST` 的通用静默重试 |
| 每 API Key 的 RPM 令牌桶 + 最大在途流准入 | Prometheus `/metrics` 导出 | MCP 热更新 / 动态控制面变更 |
| 基于 `delta.content` 的跨事件固定词典 AC 脱敏 | 只读故障诊断 Agent（第 4 周） | LiteLLM 跑分对比竞赛 |
| 确定性 Python Mock 上游 + 故障注入 + 4 组自对照压测 | 独立 Linux 压测宿主机 | 预设虚荣指标（如“5000 并发”） |

**进度闸门**：如果第 1 周末增量流式转发仍不稳定，立即冻结所有流量治理和脱敏特性，优先确保网络生命周期与清理不变量完全过关。

---

## 2. 端到端流式数据流

FluxGate 严格分离四层绝不可混为一谈的帧边界：

1. **TCP 分段**：任意字节拆包 / 粘包。
2. **HTTP/1.1 传输帧**：HTTP 头部 + Chunked 分块传输编码、`Content-Length` 或连接关闭定界体（RFC 9112 §8）。
3. **SSE 事件**：WHATWG SSE 规范（`\r\n`、`\n` 或立即处理的 `\r` 行尾；空行分隔事件；多行 `data:` 拼接；`:注释` 行；`data: [DONE]`）。
4. **模型文本增量**：JSON 反转义后的 `choices[0].delta.content` UTF-8 字符串。

```mermaid
flowchart LR
    C["下游客户端\n(OpenAI SDK / 测试套件)"]
    S["HTTP/1.1 服务端\n(Boost.Beast)"]
    A["准入控制 (W2)\nRPM + 最大在途流"]
    U["每请求独立上游\nHTTP/1.1 客户端"]
    F["有界读取 &\nSSE 帧组装器 (W1)"]
    R["JSON 反转义 -> AC 脱敏\n与滞留缓冲 -> 安全重编码 (W3)"]
    W["串行 Chunked\n下游写出器"]

    C --> S --> A --> U --> F --> R --> W --> C
```

**为何必须在 JSON 反转义之后脱敏（而非直接扫描原始 HTTP/SSE 字节）**：  
上游可能把 `"password"` 跨事件并结合 JSON 转义拆开发送，例如事件 1 为 `"pass"`、事件 2 为 `"\u0077ord"`。直接扫描原始 HTTP 字节或未解析的 SSE JSON 文本都会漏检。因此第 3 周严格遵循：`HTTP 正文解码 -> SSE 事件组装 -> JSON 解析与反转义 -> 提取 choices[0].delta.content -> 跨事件 AC 扫描与滞留 -> 安全 JSON 重编码 -> 输出 SSE`。

---

## 3. 请求生命周期状态机与协议语义

### 3.1 四个不可互换的关键时间点

代理非幂等请求 `POST /v1/chat/completions` 必须区分以下四个时刻（RFC 9110 §9.2.2）：

1. **上游请求已发出（`T_upstream_sent`）**：上游可能已开始推理并产生费用。**默认策略：此后绝不自动重试 `POST`。**
2. **下游承诺已启动（`T_headers_commit_started`）**：在发起下游 `200 text/event-stream` 响应头 `async_write_header` **之前**立即置位（由一次性 `ResponseClaim` 保证）。此前仍可返回预提交 JSON HTTP 错误（`400`/`404`/`405`/`408`/`413`/`415`/`417`/`429`/`431`/`502`/`504`/`505`）；一旦置位，任何失败（包括响应头只写了一半出错）必须直接转入 `Closing` 关闭连接，绝不写出第二个 HTTP 响应或破坏单写者不变量。
3. **下游响应头写完（`T_headers_written`）**：响应头完整写出的生命周期节点（第 3 周压测在测试端外部采样）。
4. **首条非空文本送达（`T_first_content`）**：第一条携带非空 `delta.content` 的事件刷给下游的生命周期节点（首条 SSE 事件可能仅含 `role: "assistant"`）。压测 TTFT 统计的是 `T_first_content`。

### 3.2 HTTP 正常完成 vs 异常提前 EOF 的四种终止语义

FluxGate 严格区分四种流结束结果（RFC 9112 §8）：

1. **HTTP 正常完成（`parser.is_done()`）**：上游完整发送了 HTTP 终结块 `0\r\n\r\n` 或精确达到声明的 `Content-Length`，且解析器与组装器无错误。
2. **连接关闭定界（Close-Delimited）EOF**：上游响应既无 `Transfer-Encoding: chunked` 也无 `Content-Length`，此时干净的 TCP EOF 代表 HTTP 报文正常结束。
3. **应用层 `[DONE]` 标记**：上游发送的 `data: [DONE]` 属于应用载荷，原样转发，不能替代 HTTP 传输帧完整性。
4. **异常中止**：在 `parser.is_done()` 前出现 TCP EOF（`beast::http::error::partial_message`）、畸形 HTTP 帧、`max_sse_event_bytes` 溢出、I/O 错误、超时或客户端取消。

**下游收尾铁律**：**仅在**正常 HTTP 完成（情况 1 或 2 且无组装器错误）时向下游写出 HTTP 终结块 `0\r\n\r\n`。任何异常中止（情况 4）都必须直接关闭下游 TCP 连接，**不再发起 `0\r\n\r\n` 写出、不伪造 `data: [DONE]`**（异常前已交付内核的字节或已转发的应用 `[DONE]` 无法撤回），确保客户端在传输层准确感知流截断。

### 3.3 请求状态机

```mermaid
stateDiagram-v2
    [*] --> Accepted
    Accepted --> ReadingClientRequest
    ReadingClientRequest --> RejectingPreCommit: 200 管理端点 (/healthz, /stats) 或 400/404/405/408/413/415/417/431/505
    ReadingClientRequest --> Admitting: 合法 POST /v1/chat/completions
    Admitting --> RejectingPreCommit: 超 RPM 或超最大在途数 (429)
    Admitting --> ConnectingUpstream: 准入通过 (获取 InFlightGuard)
    ConnectingUpstream --> RejectingPreCommit: 建连失败 / 超时 (502/504)
    ConnectingUpstream --> Closing: 探测到客户端断连
    ConnectingUpstream --> SendingUpstreamRequest: 已连接
    SendingUpstreamRequest --> RejectingPreCommit: 写失败 / 超时 (502/504)
    SendingUpstreamRequest --> Closing: 探测到客户端断连
    SendingUpstreamRequest --> WaitingUpstreamHeaders: 请求已发 (进入非幂等区)
    WaitingUpstreamHeaders --> RejectingPreCommit: 上游报错 / 非法编码 / 首响应超时 (502/504)
    WaitingUpstreamHeaders --> Closing: 探测到客户端断连
    WaitingUpstreamHeaders --> Relaying: 非 200 或非 SSE 上游响应
    Relaying --> RejectingPreCommit: 有界错误体读完 / 超限 (502) / 空闲超时 (504)
    Relaying --> Closing: 探测到客户端断连
    WaitingUpstreamHeaders --> WritingDownstreamHeaders: 200 text/event-stream (ResponseClaim)
    WritingDownstreamHeaders --> Closing: 写头失败 / 超时 / 客户端断连
    WritingDownstreamHeaders --> Streaming: 响应头写完 (T_headers_written)
    Streaming --> Closing: HTTP 完成 / 空闲或写超时 / 断连 / partial_message / 事件超限
    RejectingPreCommit --> Closing: 缓冲响应写完、写超时或写失败
    Closing --> Closed: close_once() 关双端 socket、消定时器、释放待发请求体、单次释放 InFlightGuard
    Closed --> [*]
```

---

## 4. 对象所有权、并发约束与单次清理不变量

第 1~3 周核心会话全部运行在**单线程 `asio::io_context`** 上，在彻底消除共享状态数据竞争的同时，并发调度大量异步连接。

### 4.1 所有权、Beast 解析器与取消规则

1. **Session 生命周期**：每条接入连接创建 `std::shared_ptr<Session>`，活跃协程与异步回调均持有该指针，确保会话生命周期覆盖所有在途操作。
2. **Beast 流与序列化器存活**：
   - 同一条 socket 上**同时最多只能有一个 `async_write`**（严格串行“读-处理-写”循环）。
   - `boost::beast::http::response_serializer` 与输出缓冲区必须留在 `Session`（或持有 `shared_ptr<Session>` 的协程帧）中直到写完成回调执行结束。
3. **Beast 流式解析器契约（`response_parser<buffer_body>`）**：
   - 读头前显式设置 body 限制：流式 SSE 必须调用 `parser.body_limit(boost::none)`（覆盖 Beast 默认的 8 MiB 累计正文限制，每会话内存由 `max_read_chunk_bytes` + `max_sse_event_bytes` 约束）；非 SSE / 错误响应则设置 `parser.body_limit(max_error_body_bytes)`。
   - 跨 `async_read_header` 与后续 `async_read_some` **复用同一个有界 `flat_buffer`**，保留读头阶段已预读的正文字节。
   - 解码得到的正文字节数按 `chunk_buf.size() - parser.get().body().size` 计算（不得直接以线缆消费字节数当作解码正文字节数，因为解析 chunk 头可能消耗 >0 字节却产出 0 字节正文）。
   - 将 `beast::http::error::need_buffer` 视为正常的缓冲区填充信号：先消费已解码字节，再重置 `body().data`/`size` 继续读取直至 `parser.is_done()`。
   - **独立累计原始头部字节上限**（含起始行、所有头字段和末尾 `\r\n\r\n`），避免因 Boost 1.83 与 1.92 的 `header_limit()` 口径差异导致 CI 行为不一致。
4. **取消、陈旧定时器防护与单次清理**：
   - `asio::cancellation_signal` 仅有单个槽位，**绝不**将多个并发操作绑定至同一信号。
   - **陈旧超时回调防护**：取消 `asio::steady_timer` 无法撤回已触发并排队在 `io_context` 中的成功回调。每次设定时器递增单调 `timer_generation_` 并绑定预期状态；回调执行前必须核验 `state_ == expected_state && gen == timer_generation_`。
   - **兼容 `BOOST_ASIO_NO_DEPRECATED`**：调用 `timer.cancel()`（而非已弃用的 `timer.cancel(ec)`），并在异常安全的 `close_once(CloseReason)` 中统一清理。
   - `Session::close_once(CloseReason)` 在单线程 `io_context` 上以 `if (closed_) return; closed_ = true;` 保证幂等，解除 `PhaseTimer`、取消 `EndpointResolver`、关闭双端 socket、立即释放未发出的请求体（`pending_outbound_.reset()`），并通过 RAII `InFlightGuard` 确保在途槽位最多释放一次。

### 4.2 覆盖首字前与上游等待期的客户端断连探测（第 2 周）

上游常先返回 HTTP `200` 响应头与一条仅含 `role` 的 SSE 事件，再停顿数秒才生成首字。因此不能只在 `WaitingUpstreamHeaders` 监听断连。

第 2 周中，凡是等待上游响应期间（包含 `WaitingUpstreamHeaders` 与 `Streaming` 中等待上游读取的阶段），`Session` 均持续监控客户端连接：
- 采用 `downstream_stream_.socket().async_wait(wait_read, ...)` 配合**非阻塞 1 字节 `MSG_PEEK`**（禁用 0 字节 peek，因其无法区分有排队数据与 EOF）。
- **半关闭策略（RFC 9112 §9.6）**：假设标准 HTTP/1.1 流式客户端（OpenAI SDK、`httpx`、`curl`）在收完响应前不会主动对请求执行 `SHUT_WR` 半关闭；故 1 字节 peek 返回 `0`（EOF）或 socket 错误（如 `ECONNRESET`）时，立刻执行 `close_once(ClientDisconnected)` 中止上游。
- **意外管线化字节**：因网关强制 `Connection: close`（不支持 HTTP pipelining），若 1 字节 peek 发现有 1 字节未读数据，立刻**停止重新挂载 `async_wait(wait_read)`**（避免在未读数据上忙等死循环），并按第 2 周策略处理。

### 4.3 背压与硬内存边界

由于每条会话串行执行「读有界分片 → 组帧/脱敏 → 写下游 → 读下一片」，慢消费者会自然阻塞下游 `async_write`，进而暂停从上游 `async_read`，通过 TCP 窗口反压上游，不在应用层积累无界队列。

以下 6 项每会话上限全部支持 CLI 参数配置（见 [spec.zh-CN.md](../specs/001-streaming-proxy/spec.zh-CN.md)）并经测试验证：

| 参数 | 默认值 | 统计口径与执行动作 |
|---|---|---|
| `max_request_header_bytes` | 16 KiB | 客户端原始序列化请求头字节（含请求行+头+`\r\n\r\n`）；超限预提交拒回 `431` / `400` |
| `max_request_body_bytes` | 1 MiB | 客户端请求体字节；超限预提交拒回 `413 Payload Too Large` |
| `max_upstream_header_bytes` | 16 KiB | 上游原始序列化响应头字节（独立于 Boost 版本）；超限中止并回 `502 Bad Gateway` |
| `max_error_body_bytes` | 64 KiB | 非 200 或非 SSE 上游响应体字节；超限中止并回 `502 Bad Gateway` |
| `max_read_chunk_bytes` | 8 KiB | 单次 `async_read_some` 的有界 `buffer_body` 读取分片大小 |
| `max_sse_event_bytes` | 64 KiB | 单条未完成 SSE 事件累计的**原始线缆字节**（换行归一化前）；超限直接中止流 |

---

## 5. 跨事件流式 AC 脱敏设计（第 3 周）

- **范围与诚实声明**：仅支持单 `choices[0]`、纯文本 `delta.content`、有限固定词典、精确 UTF-8 序列匹配。明确**不是**通用 DLP、不支持工具调用/多模态检测、不防 Unicode 归一化绕过，也不做任意正则密钥识别。
- **确定性语义**：
  - 跨分片被切开的多字节 UTF-8 字符先缓存在码点边界处，保证重新编码发给下游的 JSON 恒为合法 UTF-8。
  - 重叠敏感词采用确定性优先级（在第 3 周 `spec.md` 中锁死，与 Python 全量参考模型 1:1 对齐）。
  - **正常刷出顺序**：滞留缓冲中剩余的安全文本必须在发出 `finish_reason` 事件、尾部 `usage` 事件或 `data: [DONE]` **之前**刷出，避免客户端先看到完成标志后收到末尾文本。
  - **畸形 JSON / 异常断流**：立即中止流，不刷出未经验证的滞留字节，不发 `[DONE]`，不写下游终结 HTTP chunk。
- **滞留策略对照实验**：
  - 策略 A：固定滞留 `max_pattern_len - 1` 字节。
  - 策略 B：AC 状态感知最小滞留（仅滞留当前自动机状态对应的活跃前缀匹配长度）。
  - 在随机分片下（含 `finish_reason`、usage-only 与畸形 JSON 用例）与 Python 全量参考实现比对 100% 一致性，并量化延迟代价。

---

## 6. 测试与压测计划

### 6.1 测试分层

1. **C++ 单元测试（GTest）**：SSE 帧组装器边界（含立即 `\r` / `data: x\r\r` 暂停与 1 字节切分）、独立原始头字节上限（`N-1`、`N`、`N+1`）、令牌桶与准入不变量、AC 自动机与滞留不变量。
2. **Python Mock 上游与 E2E 测试（注册至 CTest）**：确定性 `asyncio` 原始 TCP 服务，覆盖步进握手逐事件送达证明、随机 TCP 分片、>8 MiB 合法事件流、多行 `data:`、超大事件、HTTP 帧层截断（`partial_message`）、非 200 错误头透传、慢消费者背压与 OpenAI Python SDK 冒烟测试。
3. **差分测试（第 3 周）**：在随机 TCP/SSE 分片下，将 C++ 流式脱敏输出与极简 Python 全量文本参考实现逐字核对。
4. **Sanitizer 与 CI**：GitHub Actions 在 Ubuntu 24.04（`debug`、`asan`、`release`、`format`）与 macOS 15（`debug`）上运行 `-Werror` 与 `--no-tests=error`。

### 6.2 自对照压测矩阵（第 3 周）

在固定的 token 序列、并发数、发送节奏与宿主机环境下运行 4 组对照实验：

1. 客户端直连 Mock（基准延迟与吞吐上限）
2. 客户端 → FluxGate 纯转发 → Mock（纯代理附加开销）
3. 客户端 → FluxGate 开启 AC 脱敏（固定 vs 状态感知滞留）→ Mock（脱敏与滞留代价）
4. 慢消费者与客户端主动断连（RSS 上限、FD 回归基线、取消回收耗时）

统一报告：首非空文本延迟（P50 / P95 / P99）、完成率、失败率、RSS、打开 FD 数、缓冲上限、取消清理耗时、硬件/OS 配置与样本数。
