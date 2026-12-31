# 规格 002：请求生命周期加固、背压控制与准入限流（第 2 周）

[English](spec.md) | **简体中文**

**里程碑**：第 2 周  
**目标**：证明 FluxGate 在慢消费者、上游卡死、客户端提前取消（含首字前与 `role` 事件后的等待期）、突发并发与高频异常风暴下始终保持**单会话内存有界**与**已准入流并发有界**，无竞态且零泄漏——每次异常后活跃连接数、在途计数与进程打开 FD 数全部严格回归基线。

*（范围诚实声明：`max_in_flight` 约束通过客户端请求校验后进入上游阶段的活跃流并发数；单会话内存由头/体/分片/事件上限及 `request_read_timeout_ms` 约束。未校验前的全局 TCP 接入连接数上限不在第 2 周范围内。）*

---

## 1. 范围

### 本周实现范围（第 2 周）
直接建立在第 1 周已完成的单线程 `boost::asio::io_context` 代理之上（`include/fluxgate/`、`src/`、`tools/mock_upstream/server.py`、`tests/e2e/test_streaming_proxy.py`）：

1. **加固请求状态机、单一响应写者与管理诊断端点**：
   - 在 `Session::State` 的 `ReadingClientRequest` 与 `ConnectingUpstream` 之间加入 `Admitting`（与 [DESIGN.zh-CN.md](../../docs/DESIGN.zh-CN.md) 第 3.3 节对齐）。
   - 保持 `GET /healthz` 100% 不变（`200 OK`，精确返回 `{"status":"ok"}`，绕过准入控制）。
   - 新增只读诊断端点 **`GET /stats`**（绕过准入控制；非 `GET` 方法返回 `405 Method Not Allowed` + `Allow: GET`；`HEAD /stats` 返回 `405` + `Allow: GET` 且无响应体），输出实时活跃连接数、在途数、准入拒绝计数、关闭原因统计与进程打开 FD 数。
   - **单一响应所有权**：`Session` 维护排他性的预提交响应所有权标志（`response_claimed_`）与终态关闭卫兵（`closed_`）。所有预提交响应（`200/400/404/405/408/413/417/429/431/502/504` 或上游 `relay()`）及下游流式提交都必须经过唯一写者，杜绝超时回调与已恢复协程同时写 `downstream_` 或推进状态。
   - **安全共享所有权**：`Server` 通过 `std::shared_ptr` 向 `Session` 共享 `AdmissionController` 与 `GatewayStats`。每个定时器、解析器及断连监听器回调都持有 `std::shared_ptr<Session>`，保证即便在 `run()` 退出或 `Server::stop()` 之后对象也活过所有待完成回调。

2. **阶段超时、累计截止时间、DNS 取消解耦与陈旧回调防护**：
   - 在每会话单个 `boost::asio::steady_timer` 上使用 `TimerPhase` 枚举（`None`、`RequestRead`、`FirstResponse`、`StreamIdle`、`DownstreamWrite`）配合单调递增 `std::uint64_t timer_generation_`：
     - **`--request-read-timeout-ms`**（默认 `10000` ms）：覆盖 `ReadingClientRequest` 的单次累计截止时间（从接收连接至完整读完请求头与请求体）。
       - 在 `!closed_ && !response_claimed_` 时到期：先抢占 `response_claimed_ = true`，检查可识别的部分 `HEAD ` 前缀（前至多 5 字节缓冲 == `"HEAD "` 或已解析出 `method == head`）以按 RFC 9112 §6.3 抑制响应体，取消下游挂起读操作（`downstream_.cancel()`），发起受 `downstream_write_timeout_ms` 保护的 `408 Request Timeout` JSON 错误（`type: "invalid_request_error"`、`Connection: close`），以 `CloseReason::RequestReadTimeout` 关闭。对完全静默连接（0 字节到达），`head_request_` 为 `false` 并正常发送 JSON 正文。
     - **`--first-response-timeout-ms`**（默认 `30000` ms）：进入 `ConnectingUpstream` 时一次性设定**绝对累计截止时间**（`first_response_deadline_ = now + first_response_timeout_ms`），以 `TimerPhase::FirstResponse` 持续覆盖 `ConnectingUpstream` → `SendingUpstreamRequest` → `WaitingUpstreamHeaders` 直至收完最终非 `1xx` 上游响应头，**绝不**因临时 `1xx` 响应、DNS 解析或多次端点 `async_connect` 重置或延长。
       - 在 `!closed_ && !response_claimed_` 时到期：抢占 `response_claimed_ = true`，转入 `RejectingPreCommit`，逻辑禁用断连监听器（不调用影响整条 socket 的 `downstream_.cancel()`），取消 `resolver_`、关闭 `upstream_`、**立即释放 `InFlightGuard`**，并发起受 `downstream_write_timeout_ms` 保护的 `504 Gateway Timeout` JSON 错误（`type: "gateway_error"`、`Connection: close`），以 `CloseReason::UpstreamTimeout` 关闭。
       - **DNS 取消解耦**：由于 `boost::asio::ip::tcp::resolver::async_resolve` 在 Asio 内部线程执行阻塞式 `getaddrinfo()`，`resolver_.cancel()` 无法打断已在执行中的查询，因此发起 `504`、释放 `InFlightGuard` 与执行 `close_once()` **绝不能等待**卡住的 `async_resolve` 返回。迟到的解析完成回调醒来后检测 `closed_ || response_claimed_`，立即丢弃结果并正常释放 `shared_ptr<Session>`。明确文档化：停服/FD 回收保证在 `close_once()` 时立即覆盖所有 socket 与准入名额，阻塞在 OS `getaddrinfo()` 里的线程异步收尾（E2E 使用本地数字回环地址不阻塞 DNS；另通过可注入解析器接口增加确定性延迟解析单元测试）。
     - **`--stream-idle-timeout-ms`**（默认 `15000` ms）：以 `TimerPhase::StreamIdle` 保护预提交 `relay()` 读体与提交后 `Streaming` 读 SSE 正文的**每一次底层上游 socket 读取（`read_more`）**（因此单次 `read_slice()` 内发生多次 `read_more()` 时，每次成功读到线缆字节——包括仅含 HTTP chunk 帧头——均续期；未完结 SSE 事件仍受 `max_sse_event_bytes` 约束）。
       - **下游写期间显式暂停空闲计时**：在 `Streaming` 中发起任何下游 `async_write` 之前，必须先解除 `TimerPhase::StreamIdle`（递增 `timer_generation_` + `timer_.cancel()`），待下一次上游读取等待开始时再重新设定新的空闲截止时间。
       - 预提交 `relay()` 期间到期：抢占 `response_claimed_ = true`，禁用断连监听器、关闭 `upstream_`、释放 `InFlightGuard`，发送 `504 Gateway Timeout` JSON 错误（`type: "gateway_error"`），以 `CloseReason::UpstreamTimeout` 关闭。
       - 提交后 `Streaming` 期间到期：立即执行 `close_once(CloseReason::StreamIdleTimeout)`，**不再发起任何**下游终结写出（不写 `0\r\n\r\n` 也不写 `[DONE]`）。
     - **`--downstream-write-timeout-ms`**（默认 `10000` ms）：以 `TimerPhase::DownstreamWrite` 保护**每一次**下游写操作：包括 `WritingDownstreamHeaders` 的 `async_write_header`、`Streaming` 的每条 SSE chunk 与末尾 `0\r\n\r\n` 终结 chunk，以及所有 `send_buffered()` 写出（含 `408`/`429`/`504`/管理响应）。
       - 到期立刻调用 `close_once(CloseReason::DownstreamWriteTimeout)`（关闭双端且**不再发起任何**终结写出；已交付内核的字节或此前已转发的 `[DONE]` 无法撤回）。
   - **恢复协程竞态防护与关闭原因优先级不变量**：
     - 协程在**每一次 `co_await` 恢复后的第一行**都必须检查 `if (closed_ || response_claimed_) co_return;`，然后才能处理字节、推进状态、执行准入或发起下一次 I/O（杜绝已排队的成功 `async_read_some` 与正在写 `408`/`504` 的超时路径并发竞争）。
     - 每次设定时器**及每次解除定时器**都必须递增 `timer_generation_` 并调用 `timer_.cancel()`（禁用已弃用的 `timer_.cancel(ec)`），在 `noexcept` 清理中用 `try/catch` 兜底。
     - 超时回调必须首先校验 `if (closed_ || timer_phase_ != expected_phase || timer_generation_ != expected_gen) return;`。
     - **关闭原因优先级**：若写出 `408`/`429`/`504`（或任意 `send_buffered()`）响应本身触发 `downstream_write_timeout_ms`，则终态 `close_reasons` 记为 `DownstreamWriteTimeout`（若遇其他写 socket 错误记为 `DownstreamError`），同时准入拒绝计数器（`rejected_in_flight_total` / `rejected_rpm_total`）保留原拒绝统计。
     - 更新 `send_json()`，确保 `502` 与 `504` 均输出 `type: "gateway_error"`（`408` 输出 `type: "invalid_request_error"`，`429` 输出 `type: "rate_limit_error"` + `code`）。

3. **覆盖首字前与上游等待期的客户端断连探测**：
   - 在全部上游等待阶段持续生效（`ConnectingUpstream`、`SendingUpstreamRequest`、`WaitingUpstreamHeaders`、`relay()` 读体与 `Streaming`——含 `200` 及 `role` 事件之后等待首个 `delta.content` 的停顿期）。
   - 机制与退场规则：
     - 挂载监听器前调用 `downstream_.non_blocking(true, ec)`；若失败（非零 `ec`），视为致命 socket 错误直接 `close_once(CloseReason::DownstreamError)`，**绝不**退回可能阻塞的 `receive()`。
     - 同一时间最多挂起 **1 个** `downstream_.async_wait(tcp::socket::wait_read, ...)`（与串行下游 `async_write` 分处不同 reactor 队列）。
     - **监听器退场**：进入任何预提交缓冲响应（`send_buffered()`）之前必须先逻辑置位 `disconnect_watch_active_ = false`，**严禁**在存在在途写操作时调用整条 socket 级别的 `downstream_.cancel()`。
     - 回调捕获 `std::shared_ptr<Session>` 并先检查 `if (closed_ || !disconnect_watch_active_ || ec == asio::error::operation_aborted) return;`，再执行**非阻塞 1 字节 `MSG_PEEK`**（`downstream_.receive(asio::buffer(&byte, 1), tcp::socket::message_peek, ec)`——禁用 0 字节 peek）：
       - `ec == asio::error::would_block`：虚假唤醒，重新挂载 `async_wait(wait_read)`。
       - `ec == asio::error::eof`（或 `!ec` 且 `bytes == 0`）或任意其他 socket 错误（`connection_reset`、`broken_pipe` 等）：立即调用 `close_once(CloseReason::ClientDisconnected)`，中止 `resolver_` 并关闭 `upstream_`。
       - `!ec` 且 `bytes == 1`（内核接收缓冲中出现意外管线化字节）：立即置 `disconnect_watch_active_ = false` 并**停止重新挂载 `async_wait(wait_read)`**（防止在未读字节上空转打满 CPU）。
   - **半关闭与管线化多余字节策略（RFC 9112 §9.6）**：
     - **半关闭**：假设标准 HTTP/1.1 流式客户端（OpenAI SDK、`httpx`、`curl`）在收完响应前不会主动 `SHUT_WR` 半关闭；故上游等待期 1 字节 `MSG_PEEK` 遇对端 FIN（`eof`）视为客户端取消（`ClientDisconnected`）。
     - **路径 A（已读入缓冲的多余尾字节）**：与 `POST` 正文粘包同批读入 `ReadingClientRequest` `flat_buffer` 的多余字节在 `parser.is_done()` 后被有界丢弃（因网关强制 `Connection: close`），内核态断连监控仍保持生效。
     - **路径 B（上游等待期新到达内核的多余字节）**：为防空转，监听器停挂后该条异常管线化连接将显式放弃后续中途断连感知（改由阶段超时与写错误兜底），且在 Linux 上带未读接收数据关闭 socket 时可能产生 TCP RST。路径 A 与路径 B 均独立测试。

4. **准入控制（每 API Key RPM 令牌桶 + 最大在途活跃流）**：
   - 仅作用于通过 `ReadingClientRequest` 路由、方法、头、`Expect` 与体校验的合法 `POST /v1/chat/completions` 请求。合法 `GET /healthz`、`GET /stats` 以及 `400`/`404`/`405`/`413`/`417`/`431` 拒绝绝不消耗 RPM 令牌或占用在途名额。
   - **不可变准入身份（读头阶段提取）**：
     - 在 `read_header()` 刚结束、**读体与 chunk trailer 之前**提取 `AdmissionKey`，彻底消除 Boost 1.83（将 trailer 合并进 `parser.get()`）与 Boost 1.92（分离 trailer）的跨平台差异。
     - 采用与上游转发**完全一致的逐跳 `Connection` 过滤**（`connection_field(request, http::field::authorization)`）：若 `Authorization` 被列在 `Connection` 中，视为缺失（匿名）。
     - `POST /v1/chat/completions` 校验顺序：在 `Host`、路由、方法（`405`）与 `Expect`（`417`）校验之后、读体之前：
       - 若存在多个有效（非逐跳剥离）`Authorization` 头 → 返回 `400 Bad Request`。
       - 若存在单个有效 `Authorization` 头：去首尾 OWS（`' '`/`'\t'`），提取首个空格/制表符前的认证方案：
         - 若 ASCII 大小写不敏感等于 `"bearer"`：去方案后 OWS；若剩余凭证为空、含内部空白（`' '`/`'\t'`）或含逗号 `','`（多凭证拼接），返回 `400 Bad Request`。否则键为 `{anonymous: false, token: <credential>}`（凭证长度天然受 `max_request_header_bytes` 上限约束；超限请求头已在先前触发 `431`）。
         - 其他方案或缺失/被 `Connection` 剥离：键为 `{anonymous: true, token: ""}`。
     - **带标签匿名键**：通过 `{bool anonymous; std::string token;}` 区分，确保字面量 `Authorization: Bearer __anonymous__`（`{false, "__anonymous__"}`）绝不会与真正匿名流量（`{true, ""}`）冲突。
   - **分离式有界数据结构（O(1) LRU + 精确在途计数）**：
     - **`rpm_buckets_`**：O(1) LRU 缓存（`std::list` + `std::unordered_map`），严格上限 `--max-tracked-api-keys`（默认 `4096`，开启 `--rpm-limit > 0` 时使用），满容插入新 Key 时 O(1) 淘汰最久未用项。*（诚实边界说明：`rpm_buckets_` 是有界内存 LRU 缓存，当活跃 Key 轮转超过上限如容量 1 下的 `A -> B -> A` 时，被淘汰 Key 再次进入会获得满桶，以此换取严格 O(1) 有界内存。）*
     - **`active_in_flight_by_key_`**：独立哈希表，仅存放当前在途数 `> 0` 的 Key（开启 `--max-in-flight-per-key > 0` 时使用），归零即删。其大小严格受全局 `--max-in-flight` 上限约束，RPM 表的 LRU 淘汰绝不会导致在途计数丢失或漂移。
   - **精确整数缩放补给与 `Retry-After` 计算（杜绝浮点边界误差）**：
     - 使用可注入 `steady_clock`（纳秒刻度）与防溢出整数缩放（`kTokenScale = 60'000'000'000ULL`，即 1 个令牌 = `60e9` 纳令牌，中间乘法使用 `unsigned __int128`）：
       - 桶容量 = `burst * kTokenScale`（`burst = rpm_burst > 0 ? rpm_burst : rpm_limit`；新 Key 满桶起步）。
       - 每次在 `now` 检查时：`dt_ns = max<int64_t>(0, (now - last_refill).count())`，新增缩放单位 = `dt_ns * rpm_limit`（零除法、零小数漂移！）；`units = min(capacity, units + added)`，并刷新 `last_refill = now`（被拒请求同样刷新，保持精确经过时间）。
       - 若 `units < kTokenScale`：`missing = kTokenScale - units`，`units_per_sec = rpm_limit * 1'000'000'000ULL`，精确向上取整秒数 `retry_after = max<uint64_t>(1, (missing + units_per_sec - 1) / units_per_sec)`。（例如 RPM 10、空桶经过整 1.000 秒 → `missing = 50e9`，`units_per_sec = 10e9` → 精确得出 `retry_after == 5`！）
   - **原子准入顺序**：
     1. 先检查全局 `in_flight < max_in_flight` 及（若 `--max-in-flight-per-key > 0`）`key_in_flight < max_in_flight_per_key`。
        - 超限时**不消耗 RPM 令牌**；返回 `429 Too Many Requests`、`Retry-After: 1`、JSON `{"error":{"message":"Too many concurrent requests","type":"rate_limit_error","code":"max_in_flight_exceeded"}}`，记 `CloseReason::RateLimited` 并递增 `rejected_in_flight_total`。
     2. 若 `--rpm-limit > 0`，补给并检查 `units >= kTokenScale`。
        - 不足时**不递增 `in_flight`**；返回 `429 Too Many Requests`、`Retry-After: <retry_after>`、JSON `{"error":{"message":"Rate limit exceeded","type":"rate_limit_error","code":"rpm_limit_exceeded"}}`，记 `CloseReason::RateLimited` 并递增 `rejected_rpm_total`。
     3. 仅两项全过时：扣减 `kTokenScale`（若开启 RPM），获取 RAII `InFlightGuard`（递增全局/单 Key 在途数、`admitted_total` 并更新 `peak_in_flight`），进入 `ConnectingUpstream`。
   - **单次释放不变量**：`Session::close_once()`（及预提交上游超时清理）最多释放一次 `InFlightGuard` 并记一次 `close_reasons[reason]`；`~Session()` 同时作为 RAII 兜底。

5. **CLI 参数与校验（增量扩展、与第 1 周完全向后兼容）**：
   - 保留第 1 周全部既有参数。
   - 在 `positive_integer()` 外新增 `non_negative_integer()` 解析函数；所有参数解析完成后统一校验跨参数依赖；毫秒级超时设明确上限（`<= 86'400'000` ms = 24 小时，防止 `steady_clock::time_point` 溢出）。非法参数退出码 `2`，全部参数列于 `print_usage()`：
     - `--request-read-timeout-ms <N>`（默认 `10000`，`1 .. 86400000`）
     - `--first-response-timeout-ms <N>`（默认 `30000`，`1 .. 86400000`）
     - `--stream-idle-timeout-ms <N>`（默认 `15000`，`1 .. 86400000`）
     - `--downstream-write-timeout-ms <N>`（默认 `10000`，`1 .. 86400000`）
     - `--max-in-flight <N>`（默认 `64`，须 `>= 1`）
     - `--max-in-flight-per-key <N>`（默认 `0` 表示关闭；须 `>= 0`）
     - `--rpm-limit <N>`（默认 `0` 表示不限；须 `>= 0`）
     - `--rpm-burst <N>`（默认 `0` 表示等于 `--rpm-limit`；若 `--rpm-limit == 0` 且 `--rpm-burst > 0` 则报错）
     - `--max-tracked-api-keys <N>`（默认 `4096`，须 `>= 1`）

### 第 2 周明确不做
- 上游 TLS / HTTPS 连接或连接池。
- 非幂等 `POST` 自动重试或备用路由。
- TPM 计费、动态 TTFT 路由、Prometheus 文本导出、MCP 控制面。
- AC 自动机脱敏与 JSON `delta.content` 重写（**第 3 周**）。
- 多线程 `io_context` / TSan（仅在第 3 周核心绿灯后作为可选增强）。

---

## 2. `GET /stats` 诊断契约与管理端点归类

`GET /stats` 返回 `200 OK`、`Content-Type: application/json`、`Connection: close`：

```json
{
  "active_connections": 1,
  "in_flight": 0,
  "peak_in_flight": 0,
  "tracked_api_keys": 0,
  "open_fds": 7,
  "admitted_total": 0,
  "rejected_in_flight_total": 0,
  "rejected_rpm_total": 0,
  "close_reasons": {
    "normal_completion": 0,
    "request_rejected": 0,
    "rate_limited": 0,
    "request_read_timeout": 0,
    "upstream_timeout": 0,
    "stream_idle_timeout": 0,
    "downstream_write_timeout": 0,
    "client_disconnected": 0,
    "upstream_error": 0,
    "event_overflow": 0,
    "downstream_error": 0,
    "server_stopped": 0,
    "internal_error": 0
  }
}
```

- **`active_connections`**：当前在 `Server` 中未关闭的活跃会话数（接入时递增、`close_once()` 时递减，与迟到 OS DNS 回调短暂持有的 `shared_ptr<Session>` 引用计数解耦）。网关完全空闲且仅有单次 `GET /stats` 查询时，值为 `1`。
- **`open_fds`**：FluxGate 进程当前打开的 FD 数值计数（macOS 读 `/dev/fd`、Linux 读 `/proc/self/fd`，扣除列目录本身占用的 FD）。测试断言 `open_fds` 必为整数，并对比预热静默后的基线 `B` 与异常风暴静默后的 `open_fds == B`。
- **管理端点归类规则**：
  - 仅合法返回 `200 OK` 的 `GET /healthz` 与 `GET /stats` 归为管理请求，**不计入** `admitted_total`、`in_flight` 及 `close_reasons`。
  - 管理路径上的错误方法（`POST /stats`、`HEAD /stats`、`POST /healthz`、`HEAD /healthz` → `405` + `Allow: GET`）、畸形请求（`400`/`431`）及路由识别前的读请求超时（`408`）均属于**非管理**拒绝，按对应桶记入 `request_rejected` / `request_read_timeout`（写出失败则记 `downstream_write_timeout` / `downstream_error`）。

---

## 3. Python Mock 上游第 2 周故障场景（`tools/mock_upstream/server.py`）

在保留**全部既有第 1 周场景选择器**与 `/_control/*` 接口的前提下扩展：
- **仅统计数据面的 `GET /_control/stats`**：严格只统计数据面（`/v1/chat/completions`）连接——排除 `/_control/*` 与 `/healthz` 连接，确保查询 `GET /_control/stats` 时可观测到 `active_connections == 0`。返回 `active_connections`、`total_connections`、`entered_streams`、`completed_streams`、`aborted_streams`、`burst_events_written` 以及按场景分类的计数器（`scenarios: { <name>: int }`）。
  - 每条数据面流严格只登记一次终态（`completed_streams` 与 `aborted_streams` 互斥），EOF 监控任务以 `finally:` 保证取消清理；`POST /_control/reset` 明确重置计数并作废旧代际。
- **第 2 周新增场景**：
  1. **`delay_headers`**：解析完 POST 后立即递增 `entered_streams`，延迟 `delay_ms` 期间监控上游 socket 是否提前收到 EOF/RST（提前断开则立即记录 `aborted_streams` 与单调时钟中止时间戳），否则正常返回 `200 text/event-stream` + `[DONE]`。
  2. **`role_then_stall`**：立即写出 `200 text/event-stream` 与一条仅含 `role: "assistant"` 的 SSE 事件，递增 `entered_streams`，停顿 `stall_ms`（同时监控提前断连），之后再发正文与 `[DONE]`。
  3. **`slow_error_body`**：写出 `500`（或指定状态码）与 `Content-Length: 100`，先发 10 字节，递增 `entered_streams`，停顿 `stall_ms`（同时监控提前断连，证明预提交 `relay()` 超时回 `504` 时已切断上游）。
  4. **`burst_stream`**：显式配置较小传输层写水位（`set_write_buffer_limits(high=16384, low=4096)`），流式写出 `event_count` 条 `event_bytes` 字节合法 SSE 事件（默认规模足够超出 macOS/Linux 回环 TCP 缓冲，如 `4096 * 4096` = 16 MiB），**仅在每次 `await writer.drain()` 完成后**递增 `burst_events_written`，若未发完即断开则登记 `aborted_streams`。
  5. **`delayed_103`**（可作为 `informational_103` 的延迟参数或独立场景）：间隔发送多条 `103 Early Hints` 累计超出 `first_response_timeout_ms`，证明 `1xx` 绝不重置累计首响应截止时间。

---

## 4. 验收标准（第 2 周退出闸门）

1. **确定性单元测试（GTest，零 `sleep`）**：
   - **`AdmissionController`（`tests/admission_test.cpp`）**：注入时钟验证精确整数补给与 `Retry-After` 边界（含 **RPM 10、空桶经过 1.000s → `Retry-After == 5`**、多次 1ms 零漂移小数补给、触顶 `burst` 饱和、被拒请求更新时间戳），全局/单 Key 在途上限、拒绝顺序（在途满不扣 RPM 令牌；RPM 满不增在途）、RAII `InFlightGuard` 单次释放/移动/析构语义、`Authorization: Bearer` 解析（大小写不敏感、OWS 去空白、畸形空/含空白/含逗号回 `400`、`Connection: authorization` 归匿名、带标签匿名不与字面量 `Bearer __anonymous__` 冲突），以及独立 O(1) LRU `rpm_buckets_` 与 `active_in_flight_by_key_` 在容量饱和（`max_tracked_api_keys = 1`）下的正确性。
   - **生产定时器卫兵与延迟 DNS 解析测试（`tests/lifecycle_test.cpp`）**：
     - 显式验证旧定时器回调**确实以 `!ec`（成功状态）被派发**到状态/代际变更之后，并被生产卫兵拦截：(a) 跨状态陈旧成功忽略，(b) `Streaming` 同状态下解除/重装后的陈旧成功忽略，(c) 当前代际到期的正向对照测试确实触发动作。
     - 确定性延迟解析测试（可注入解析器）：解析超过 `first_response_timeout_ms` → `504` 按时发出、`InFlightGuard` 立即释放，迟到解析结果安全丢弃且 ASan 零 UAF。
     - 排队 I/O 完成与超时竞态测试：已排队的成功 `async_read_some` 在 `408` 超时抢占 `response_claimed_` 后恢复 → 协程干净退出，不发第二个响应也不进入准入。
   - **`ConfigTest`（`tests/config_test.cpp`）**：覆盖 9 个新参数默认值、`non_negative_integer()` 对 `0` 禁用项支持、毫秒上限（`86400000`）拒回、全参解析后交叉校验（`--rpm-limit 0 --rpm-burst > 0`）与 `print_usage()`。

2. **超时与管理路由 E2E 测试（`tests/e2e/test_lifecycle_backpressure.py`，注册进 CTest）**：
   - 管理路由与准入绕过：`GET /stats` 返回合法 JSON；`POST /stats` 与 `HEAD /stats` 返回 `405` + `Allow: GET`（`HEAD` 无响应体）；在 `in_flight == max_in_flight` 满载时 `GET /healthz` 与 `GET /stats` 仍返回 `200`。
   - 客户端读请求超时：(a) 静默连接 → `408` JSON 响应，(b) 请求体中途停顿 → `408` JSON 响应，(c) 部分 `HEAD /stats HTTP/1.1\r\nHost:` → `408` **无响应体**（RFC 9112 §6.3）；上游零接触。
   - 首响应超时：`delay_headers` 与 `delayed_103` 超出 `first_response_timeout_ms` → 返回 `504`（`type: "gateway_error"`），上游记录中止（`aborted_streams >= 1`），`len(mock.requests) == 1`（绝不重试 `POST`）。
   - 预提交错误体超时：`slow_error_body` 超出 `stream_idle_timeout_ms` → 返回 `504`（`type: "gateway_error"`），上游记录中止（`aborted_streams >= 1`）。
   - 流空闲超时：`role_then_stall` 超出 `stream_idle_timeout_ms` → 收到 `200` + `role` 后无 `0\r\n\r\n` 且无 `[DONE]` 直接断连，`close_reasons.stream_idle_timeout == 1`。
   - 下游写超时与空闲计时暂停分离：
     - 在 `stream_idle_timeout_ms < downstream_write_timeout_ms`（如 300ms 空闲 vs 1500ms 写超时）下，持续 600ms 的慢下游写能正常完成而不误触流空闲超时；
     - 冻结慢消费者 + `burst_stream` 配短 `downstream_write_timeout_ms`（如 400ms）→ 网关在 Mock 仍满足 `burst_events_written < event_count` 时中止，上游记录 `aborted_streams >= 1`，`close_reasons.downstream_write_timeout == 1`。

3. **客户端断连级联取消与管线化字节 E2E 测试**：
   - 首字前（`delay_headers` 10s）：等待 Mock `entered_streams >= 1`，记录 `t0 = monotonic()` 后关闭客户端 socket → 断言 Mock 在距 `t0` `< 1.0s` 内达到 `active_connections == 0` 且 `aborted_streams >= 1`，`close_reasons.client_disconnected == 1`。
   - `role` 帧后（`role_then_stall` 10s）：读完 `role` 事件并确认 `entered_streams >= 1`，记录 `t0` 后关闭客户端 → `< 1.0s` 内上游观测到中止，`close_reasons.client_disconnected == 1`。
   - 管线化多余字节（分别测试**路径 A** 与 POST 体同包粘连、以及**路径 B** 在 `role_then_stall` 期间到达）：响应正常完成，且独立的**非空转断言**验证网关进程 CPU 消耗有界（如 500ms 停顿期间 user+sys CPU `< 150ms`）。

4. **确定性慢消费者背压停顿与恢复证明**：
   - 与写超时测试分离（使用宽松 `downstream_write_timeout_ms`，如 10s）：原始 socket 客户端在 `connect()` **之前**设小 `SO_RCVBUF`，从 16 MiB `burst_stream` 读完响应头与第 1 条事件后真正停止读取。
   - 验证 Mock 持续停滞：相隔 >= 300ms 的两次采样中 `burst_events_written` 不再增长且严格 `< event_count`。
   - 恢复读取后，全部 `event_count` 条事件按精确顺序与字节 100% 完整送达。

5. **确定性准入控制 E2E 测试**：
   - RPM + Burst（采用低速率消除调度抖动，如 `--rpm-limit 6 --rpm-burst 2`）：前 2 次放行、紧接第 3 次返回 `429` + `Retry-After >= 1` + `rpm_limit_exceeded`（未触达上游）；不同 `Authorization: Bearer key-b` 仍放行；`Connection: authorization` 剥离凭证后归入匿名桶。
   - 最大在途并发（同时开启 `--max-in-flight 2 --rpm-limit 6 --rpm-burst 2`）：以独立 `lockstep` ID 占满 `key-a` 与 `key-b` 两条流，此时 `key-c` 的第 3 条请求返回 `429` + `Retry-After: 1` + `max_in_flight_exceeded`（未触达上游）；释放 1 条流后，`key-c` 连续 **2** 次突发请求全部成功（直接证明此前的在途 `429` 绝未消耗 `key-c` 的 RPM 令牌！）。

6. **预热静默异常风暴资源回收证明**：
   - 先执行 1 次预热请求并等待静默，采集基线 `GET /stats`：确认 `open_fds` 为整数、`active_connections == 1`、`in_flight == 0`，记录 `B = open_fds` 与初始 `close_reasons`。
   - 混合注入 >= 40 次异常请求，**逐类覆盖**全部故障类型（上游 `429`、本地 `429`、`408` 读超时、`504` 首响应超时、流空闲超时、中途断流、冻结慢写超时及首字前/`role` 后客户端断连）。
   - 有界轮询 `GET /stats`（无盲 `sleep`）：断言 `active_connections == 1`、`in_flight == 0`、`peak_in_flight <= max_in_flight`、`open_fds == B`（零 FD 泄漏！），每一类注入故障在 `close_reasons` 中的增量均 `>= 1`，且 `close_reasons` 总增量等于非管理请求总数。

7. **零回归与门禁全绿**：
   - 第 1 周全部 26 项 CTest 用例不做任何弱化、100% 保持绿灯；
   - `./scripts/check.sh`（`clang-format` + `debug` + `asan` ASan/UBSan + `--no-tests=error`）零警告全绿。
