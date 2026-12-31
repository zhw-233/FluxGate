# 规格 001：HTTP/1.1 + SSE 增量流式代理（第 1 周）

[English](spec.md) | **简体中文**

**里程碑**：第 1 周  
**目标**：端到端转发 `POST /v1/chat/completions` 流式 SSE 响应，保证有界内存、可证明的逐事件实时送达、诚实的 HTTP/SSE 截断语义，并兼容官方 OpenAI Python SDK。

---

## 1. 范围

### 本周实现范围（第 1 周）
- 单线程 `boost::asio::io_context` HTTP/1.1 代理服务器（每请求 `Connection: close`）。
- `GET /healthz`：返回 `200 OK` 与 `{"status":"ok"}`（`Content-Type: application/json`），供测试脚本确定性探测就绪状态。
- `POST /v1/chat/completions`：
  - **读请求体前的头部校验**：
    - 执行独立的客户端原始请求头累计字节预算（`max_request_header_bytes`，计入请求行、全部头字段与末尾 `\r\n\r\n`），不单纯依赖 Boost 1.83 与 1.92 口径不同的 Beast `header_limit()`；单独约束动态缓冲区容量。超限预提交返回 `431 Request Header Fields Too Large`（畸形请求返回 `400`）。
    - 若客户端携带 `Expect` 头（如 `Expect: 100-continue`），在等待请求体前直接预提交拒回 `417 Expectation Failed`（RFC 9110 §10.1.1）。
    - 执行 `max_request_body_bytes` 上限（默认 1 MiB）；超限预提交返回 `413 Payload Too Large`。
  - **转发上游请求**：
    - 为每次请求新建独立的纯 HTTP/1.1 TCP 上游连接（`host:port`）。
    - 转发请求体与关键请求头（`Content-Type`、`Authorization`、`Accept`），向上游设置 `Host`、`Content-Length`、`Accept-Encoding: identity` 和 `Connection: close`。
  - **上游响应头与内容协商**：
    - 使用 `http::response_parser<http::buffer_body>` 读取上游响应头，执行独立的原始头部字节预算（`max_upstream_header_bytes`），并跨读头与读体复用同一有界 `flat_buffer`。
    - 正确处理上游 `1xx` 临时响应（如 `100`、`103`）：最多跳过 4 次并继续读取最终响应头，超限返回 `502 Bad Gateway`。
    - 严格解析 `Content-Type`：切取可选 `;` 参数之前的媒体类型、去除首尾空白，做 ASCII 大小写不敏感的**精确相等**比较 `text/event-stream`（必须拒绝如 `text/event-stream-invalid`）。
    - 检查 `Content-Encoding`：若存在且不为 `identity`（ASCII 大小写不敏感），预提交返回 `502 Bad Gateway`（FluxGate 不解压压缩流）。
  - **流式 SSE 转发路径（`200 OK` 且精确匹配 `text/event-stream`）**：
    - 读正文前设置 `parser.body_limit(boost::none)`（覆盖 Beast 默认 8 MiB 累计正文限制；每会话内存仍由 `max_read_chunk_bytes` + `max_sse_event_bytes` 严格约束）。
    - 在发起 `async_write_header` **之前**标记下游承诺（`T_headers_commit_started`）并进入 `WritingDownstreamHeaders`，写出 `200 OK`、`Content-Type: text/event-stream; charset=utf-8`、`Cache-Control: no-cache`、`Connection: close`、`Transfer-Encoding: chunked`。一旦发起，任何错误直接进入 `Closing`，绝不再写 JSON 错误响应。
    - 循环读取直至 `parser.is_done()` 或流结束/出错：
      - 按 `max_read_chunk_bytes` 有界读取解码正文，通过 `chunk_buf.size() - parser.get().body().size` 计算实际解码字节数（不得假设线缆消费字节数等于解码正文字节数）。
      - 将 `beast::http::error::need_buffer` 视为正常的缓冲区填充信号：先将已解码字节喂给 `SseFramer`，再重置缓冲区继续读。
      - 每拼出一条完整 SSE 事件，立即作为一个 HTTP chunk 写出给下游，排空当前解码分片后再读下一片上游数据。
    - **HTTP 完成 vs 异常中止（RFC 9112 §8）**：
      - 正常完成（`parser.is_done()`，或既无 `Transfer-Encoding: chunked` 也无 `Content-Length` 的 close-delimited 响应遇干净 TCP EOF，且组装器无错误）：向下游写出 HTTP 终结块 `0\r\n\r\n` 并正常关闭。
      - 异常中止（`parser.is_done()` 前遇上游 EOF / `http::error::partial_message`、畸形 HTTP 帧、`max_sse_event_bytes` 溢出或 I/O 错误）：**立刻关闭下游 TCP 连接，不写 `0\r\n\r\n` 终结块，也不伪造 `data: [DONE]`**。
  - **非 200 或非 SSE 上游响应路径（预提交）**：
    - 设置 `parser.body_limit(max_error_body_bytes)`（默认 `64 KiB`）；若正文超限或被截断（`partial_message`），中止上游并返回 `502 Bad Gateway` JSON 错误。
    - 否则透传上游状态码、精确 `Content-Length`、有界正文、`Connection: close`，以及存在时的安全状态相关头（`Content-Type`、`Retry-After`、`WWW-Authenticate`）。
  - **上游建连或协议错误（预提交）**：
    - 返回 `502 Bad Gateway` JSON 错误（`{"error":{"message":"...","type":"gateway_error"}}`）。
- 不支持的路径返回 `404 Not Found`；`/v1/chat/completions` 上不支持的方法返回 `405 Method Not Allowed`（JSON 正文）。
- CLI 参数（与 `docs/DESIGN.md` 第 4.3 节 1:1 对齐；未知参数返回退出码 `2`）：
  - `--listen <host:port>`（默认 `127.0.0.1:8080`）
  - `--upstream <host:port>`（默认 `127.0.0.1:9000`）
  - `--max-request-header-bytes <N>`（默认 `16384`）
  - `--max-request-bytes <N>`（默认 `1048576`）
  - `--max-upstream-header-bytes <N>`（默认 `16384`）
  - `--max-error-body-bytes <N>`（默认 `65536`）
  - `--max-read-chunk-bytes <N>`（默认 `8192`）
  - `--max-sse-event-bytes <N>`（默认 `65536`）
  - `--version`、`--help`

### 第 1 周明确不做
- 上游 TLS / HTTPS 连接（后续可选增强）。
- 首响应 / 流空闲 / 写超时与客户端断连探测 → **第 2 周**。
- RPM 令牌桶与最大在途流准入控制 → **第 2 周**。
- AC 自动机脱敏与 JSON `delta.content` 重写 → **第 3 周**。
- 连接池、跨请求 keep-alive 复用、重试或备用路由。

---

## 2. SSE 帧组装要求（WHATWG SSE 子集）

`SseFramer` 将任意解码正文字节流组装为完整 SSE 事件：
- **立即处理 `\r` 与混合换行（WHATWG SSE）**：
  - 支持 `\r\n`、`\n` 与单独 `\r`（含混合换行及跨分片拆开的 `\r` / `\n`）。
  - 遇到 `\r` **立即**作为行尾处理并置位 `skip_next_lf_ = true` 以吞掉紧随其后的单个 `\n`，绝不等待下一字节再判断 `\r` 是否构成 `\r\n`。因此只要 `raw_event_bytes < max_sse_event_bytes`，`data: x\r\r` 后紧跟无限期停顿时也能立即派发事件；仅在结束空行的 `\r` **恰好**落在第 `max_sse_event_bytes` 字节的单一边界情况下，帧组装器保留 1 字节前瞻（或在正常 HTTP EOF 时结算），以便在紧随 `\n`（导致原始事件达到 `max_sse_event_bytes + 1` 字节）时于派发**之前**触发溢出错误，不泄漏超限事件。
- **事件分隔符**：空行表示一条事件结束。
- **原始线缆字节上限**：`max_sse_event_bytes` 统计当前未完成事件在**行尾归一化之前**累计的原始字节数；超限立即进入溢出错误状态。
- **第 1 周透传保真**：原样保留注释行（`:...`）、`event:`、`id:` 与多行 `data:` 字段（换行归一化为 `\n` 并以 `\n\n` 结尾），确保下游 SSE 解析器与 OpenAI Python SDK 行为与直连上游一致。
- **EOF 语义**：到达 HTTP 报文结束时，若缓冲中残留未以空行结束的非空事件字节，**不将其**作为合法完整事件输出（防止截断 JSON 下发）。

---

## 3. Python Mock 上游规格（`tools/mock_upstream/server.py`）

零第三方依赖的 Python 3 `asyncio` 原始 TCP HTTP/1.1 服务，便于精确控制 HTTP 帧与写入同步点：
- `GET /healthz` 返回 `200 OK`。
- `POST /v1/chat/completions` 按请求头（或 JSON `model` 字段）切换场景：
  - `lockstep`：发出事件 `k` 后阻塞在测试框架同步门闩上，直到下游客户端确认已收到并解析事件 `k` 才发送事件 `k+1`（证明严格逐事件无攒批转发）。
  - `fragmented`：使用确定性伪随机 1~7 字节写出（`TCP_NODELAY`）并附带小幅延迟，切分 HTTP 头、chunked 帧、UTF-8 多字节字符、`\r\n\r\n` / `\r\r` 分隔符与 JSON 载荷。
  - `large_stream`：流式发送累计 > 8 MiB 的合法小 SSE 事件（验证正确解除 Beast 默认 8 MiB 上限且内存有界）。
  - `multiline_data`：包含注释、混合 `\r\n`/`\n`/`\r` 换行和多行 `data:` 的 SSE 事件。
  - `oversized_event`：发送超过 `max_sse_event_bytes` 且无空行结束的单条事件。
  - `oversized_header`：在分片写入下构造精确为 `max_upstream_header_bytes` 的 `N-1`、`N`、`N+1` 字节上游响应头。
  - `upstream_error`：返回可配 HTTP 错误状态（如带 `WWW-Authenticate` 的 `401`、带 `Retry-After` 的 `429`、`500` 或超过 `max_error_body_bytes` 的错误体）。
  - `informational_103`：在最终 `200 text/event-stream` 前先发 `103 Early Hints` 临时响应。
  - `bad_encoding` / `bad_content_type`：返回 `Content-Encoding: gzip` 或 `Content-Type: text/event-stream-invalid`。
  - `midstream_abort`：在 chunked 传输中发出 2 条有效 SSE 事件后直接关闭 TCP，**不发**终结块 `0\r\n\r\n` 也**不发** `data: [DONE]`。

---

## 4. 验收标准（第 1 周退出闸门）

1. **单元测试（`SseFramer` 与原始头字节预算）**：通过 `\n\n`、`\r\n\r\n`、`\r\r`、混合换行、`data: x\r\r` 后暂停立即派发、1 字节与随机分片、多行 `data:`、注释、跨片 UTF-8、EOF 残余未终结事件、`max_sse_event_bytes` 原始字节边界（`N-1`/`N`/`N+1`）及原始头部字节预算边界（`N-1`/`N`/`N+1`）。
2. **严密的逐事件增量送达证明（`lockstep`）**：5 条事件逐条握手（单步超时 2 秒），Mock 在下游收到事件 `k` 前绝不发 `k+1`；任何缓存单条事件的代理都会确定性超时失败。
3. **碎包与 >8 MiB 大流验证**：`fragmented` 与 `large_stream`（>8 MiB 小事件流）还原文本 100% 一致。
4. **HTTP 帧层与载荷层截断诚实性（`midstream_abort`）**：下游原始 HTTP 客户端收到前 2 条事件，同时观测到**未收到 HTTP 终结块 `0\r\n\r\n`** 且**未收到伪造 `data: [DONE]`**。
5. **硬限制与协议协商**：
   - 请求头 `N-1`/`N` 放行、`N+1` 拒回（`431`/`400`）；请求体超限返回 `413`；`Expect: 100-continue` 返回 `417`。
   - 上游头 `N-1`/`N` 放行、`N+1` 返回 `502`；`oversized_event` 干净中止且不发 `0\r\n\r\n` 与 `[DONE]`。
   - `401` 保留 `WWW-Authenticate`，`429` 保留 `Retry-After`，超限错误体返回 `502`，`103` 临时头正确跳过，`Content-Encoding: gzip` 返回 `502`，`text/event-stream-invalid` 不按 SSE 处理。
6. **OpenAI Python SDK 兼容性**：真实 `openai.OpenAI(base_url=..., api_key="test")` 通过 FluxGate 完成 `chat.completions.create(..., stream=True)`（未装 `openai` 包时自动化用例优雅跳过，本地实测通过）。
7. **CTest 集成与零警告门禁**：Python E2E 套件注册进 CTest，`./scripts/check.sh`（`clang-format` + `debug` + `asan` ASan/UBSan + `--no-tests=error`）零警告全绿。
