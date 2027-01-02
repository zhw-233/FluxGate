# FluxGate 性能基准报告（第 3 周自对照评测）

[English](BENCHMARKS.md) | **简体中文**

本报告记录 FluxGate 第 3 周（`003-ac-redaction-bench`）可复现的 4 组自对照基准实测数据，量化纯代理转发开销、固定滞留（`L - 1`）与 AC 状态感知最小滞留（`hold_depth[u]`）对 TTFT 的影响、慢消费者背压下的内存与 FD 收敛性，以及客户端主动取消时的上游中止耗时。

---

## 1. 测试环境与复现命令

以下全部实测均基于干净工作树的 **Release（`-O3`）** 构建，**每组启动全新独立的 FluxGate 进程**，并在组间调用 `POST /_control/reset`。

| 项目 | 配置与实测值 |
|---|---|
| **采样时间（UTC）** | `2027-01-02T09:37:07Z`（带节奏）/ `2027-01-02T09:37:34Z`（零间隔对照） |
| **Git 提交** | `3ffe0093e2bc19bb1b544f29d74b6c6471a2507d`（`git_dirty: false`） |
| **构建配置与编译选项** | `Release`（`-O3 -DNDEBUG`，单线程 `asio::io_context`） |
| **编译器** | `Apple clang version 21.0.0 (clang-2100.1.1.101)` |
| **操作系统 / 架构** | `macOS-27.2.1-arm64-arm-64bit-Mach-O`（`arm64`） |
| **CPU** | `Apple M5`（10 逻辑核心） |
| **压测驱动** | `Python 3.15.3`（纯标准库，零第三方依赖） |

### 完整复现命令

```bash
# 1. 编译 Release（-O3）可执行文件
cmake --preset release && cmake --build --preset release

# 2. 主 4 组带节奏基准（第 1–3 组 2.0 ms/token 节奏；第 4 组慢消费背压与主动取消）
python3 -B tools/bench/run_bench.py \
  --fluxgate-bin build/release/fluxgate \
  --output-json build/release/bench_paced.json

# 3. 零间隔本机环回吞吐对照（第 1–3 组 0.0 ms 间隔）
python3 -B tools/bench/run_bench.py \
  --fluxgate-bin build/release/fluxgate \
  --interval-ms 0 --requests 200 --concurrency 16 --warmup 20 --event-count 64 \
  --output-json build/release/bench_unthrottled.json
```

### 固定控制变量

- **确定性流生成器**：`MockUpstreamServer` 的 `bench_stream`，`seed = 20270301`，每条流固定 `event_count = 64` 条内容 SSE 事件（外加 1 条空内容 `role: "assistant"` 首帧、1 条 `finish_reason: "stop"` 终结帧、1 条 `data: [DONE]` 帧），每条内容事件 `chunk_chars = 8` 字节。
- **词典**：64 条固定字面量模式（总计 `2,747` 字节，最长模式 `L = 64` 字节 → 固定滞留 `L - 1 = 63` 字节），替换串 `"[REDACTED]"`。
- **第 1–3 组控制变量**：
  - 主带节奏组：`interval_ms = 2.0`，`concurrency = 16`，`warmup = 16`（不计入统计），每负载 `measured = 120`。
  - 零间隔对照组：`interval_ms = 0.0`，`concurrency = 16`，`warmup = 20`（不计入统计），每负载 `measured = 200`。
  - `clean` 负载：确定性纯小写文本，**0** 次词典命中（隔离长词典下正常流量上的滞留延迟）。
  - `pattern_rich` 负载：与 `clean` 保持完全相同的事件数与逐事件字节长度，尝试每 `8` 条事件跨事件边界插入敏感词（`pattern_every_attempted = 8`）；在 `seed = 20270301` 下实际成功无重叠嵌入 **6** 处跨事件命中（边界 8、24、32、40、48、56；边界 16 因前一条 64 字节模式防重叠保护而被跳过）。
- **第 4 组控制变量**（独立全新 `--redact-mode state-aware` 进程，`warmup = 0` 以在无业务流量前采集精确空闲 `open_fds` 与 `baseline_rss_kib`，`interval_ms = 0.0`）：
  - 阶段 4A（慢消费者）：在独立的 16 线程 `ThreadPoolExecutor`（`slow_concurrency = 16`）中并发运行 `16` 条阻塞套接字（`SO_RCVBUF = 4096`），首帧后暂停 `150 ms`、此后每 4 块暂停 `5 ms` 慢速消费与第 1–3 组相同的 `64 × 8 B` `pattern_rich` 负载（验证 16 路并发在途 `peak_in_flight = 16` 下的实时 RSS 与 FD 回收；需说明 `64 × 8 B` 原始文本负载可被内核套接字缓冲吸收，因此持续多 MiB 上游 TCP 背压停滞与无损恢复由 `e2e_redaction_diff::test_redaction_backpressure_stall_and_resume_with_oracle` 在 `4,096 × 1 KiB` 且显式限定 `SO_SNDBUF = 16,384` 的负载上独立实证）。
  - 阶段 4B（主动取消）：`48` 次并发取消（`cancel_concurrency = 8`），每条携带唯一 `stream_id`（`bench_stream` `clean`，`stall_after_events = 2`、`stall_ms = 10000`），收到首条非空内容后立即关闭客户端套接字。
  - 独立 RSS 采样线程：专用操作系统线程独立于 `asyncio` 事件循环与慢消费者线程池按 `25.0 ms` 请求周期轮询实时 RSS，并记录实测采样间隔。
- **各组校验范围说明**：
  - **第 1–3 组**：第 1 组预热建立确定性原始基线文本（`clean` 0 命中、`pattern_rich` 6 命中）；第 1、2 组每条实测请求均校验 HTTP `200` chunked `0\r\n\r\n` 完整终结、`finish_reason`、`[DONE]` 与原始文本完全一致；第 3A、3B 组每条实测请求均校验 HTTP `200` chunked `0\r\n\r\n` 完整终结、`finish_reason`、`[DONE]`，并与独立 Python 全量最左最长参考模型保持 **100% 逐字节等价**。
  - **第 4A 组（慢消费者）**：每条慢消费者均校验 HTTP `200` 规范 `0\r\n\r\n` + EOF、`finish_reason`、`[DONE]` 以及 100% Oracle 脱敏一致。
  - **第 4B 组（主动取消）**：客户端刻意在首条非空内容后立即断连；校验 `abort_ts >= t_close`、`48/48` 条 Mock 中止记录、`GET /stats` 中 `close_reasons.client_disconnected == 48`（其余错误原因为 0）、`in_flight == 0` 且 `open_fds` 精确回落至空闲基线。
- **TTFT 与分位数定义**：TTFT 严格测量从客户端开始发送请求到收到**首条携带非空解码 `choices[0].delta.content` 的 SSE 事件**耗时（忽略仅含 `role` 的首帧）；分位数采用精确 **nearest-rank**（`ceil(p/100 * N)`）。

---

## 2. 主 4 组带节奏流式实测（`interval_ms = 2.0`，并发 = 16）

### 第 1–3 组：TTFT 与端到端延迟对比

| 分组 | 负载 | 完成数 | 失败率 | TTFT P50 (ms) | TTFT P95 (ms) | TTFT P99 (ms) | E2E P50 (ms) | E2E P95 (ms) | E2E P99 (ms) | 吞吐 (req/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **第 1 组** — Client 直连 Mock | `clean` | 120/120 | 0.00% | 1.292 | 1.978 | 1.996 | 142.925 | 154.124 | 154.297 | 101.2 |
| **第 2 组** — FluxGate（`--redact-mode off`） | `clean` | 120/120 | 0.00% | 2.263 | 2.776 | 3.364 | 143.346 | 150.300 | 152.648 | 101.9 |
| **第 3A 组** — FluxGate（`--redact-mode fixed`，`L-1=63B`） | `clean` | 120/120 | 0.00% | **17.313** | 18.617 | 18.782 | 144.238 | 156.070 | 156.523 | 101.2 |
| **第 3B 组** — FluxGate（`--redact-mode state-aware`） | `clean` | 120/120 | 0.00% | **2.482** | 2.901 | 3.092 | 143.513 | 157.579 | 158.276 | 100.6 |
| **第 1 组** — Client 直连 Mock | `pattern_rich` | 120/120 | 0.00% | 1.292 | 2.027 | 2.146 | 145.721 | 154.040 | 154.543 | 100.0 |
| **第 2 组** — FluxGate（`--redact-mode off`） | `pattern_rich` | 120/120 | 0.00% | 2.277 | 3.624 | 3.664 | 142.577 | 157.604 | 158.580 | 102.0 |
| **第 3A 组** — FluxGate（`--redact-mode fixed`，`L-1=63B`） | `pattern_rich` | 120/120 | 0.00% | **17.134** | 19.778 | 22.103 | 147.748 | 157.051 | 157.523 | 98.7 |
| **第 3B 组** — FluxGate（`--redact-mode state-aware`） | `pattern_rich` | 120/120 | 0.00% | **1.796** | 2.998 | 3.265 | 146.783 | 155.206 | 157.497 | 99.5 |

**核心观察（第 1–3 组）**：
- **纯代理转发开销（第 2 组 vs 第 1 组）**：TTFT P50 增量仅 `+0.971 ms`（`clean`）/ `+0.985 ms`（`pattern_rich`），240 条实测流 `0.00%` 失败（含 32 条预热共计 `normal_completion = 272`）。
- **固定滞留 vs 状态感知最小滞留（第 3A 组 vs 第 3B 组）**：
  - `fixed`（`L - 1 = 63 B`）在每事件 8 字节、`2.0 ms/事件` 下必须扣留前 7 条事件（`56 B < 63 B`），直到第 8 条事件到达（`64 B`）才能释放首字节，相比透传引入 **`+15.050 ms`**（`clean`）/ **`+14.857 ms`**（`pattern_rich`）的 TTFT P50 惩罚。
  - `state-aware`（`hold_depth[u]`）在无前缀命中时 `hold_depth == 0`，第 1 条事件即刻释放：在 `clean` 负载下相比透传仅增加 **`+0.219 ms`**，消除了固定滞留**相对透传的额外 TTFT 增量的 98.54%**（**总 TTFT** 降低 **85.66%**）；在 `pattern_rich` 负载下 TTFT P50 为 `1.796 ms`（较透传 `-0.481 ms`，处于同机环回亚毫秒调度波动范围内，完全消除了 `+14.857 ms` 的固定滞留惩罚，**总 TTFT** 降低 **89.52%**），同时脱敏结果与 `fixed` 及 Python 参考模型逐字节完全一致。

### 第 4 组：慢消费者与客户端主动取消（开启 `state-aware` 脱敏）

| 指标 | 实测结果 |
|---|---|
| **慢消费者完成情况** | `16 / 16` 全部完成（失败率 `0.00%`；`close_reasons.normal_completion = 16`，完整终结与 Oracle 校验通过） |
| **主动取消上游中止记录** | `48 / 48` 全部精准中止（失败率 `0.00%`；`close_reasons.client_disconnected = 48`，错误关闭原因为 0） |
| **取消清理耗时（客户端断开 → Mock 感知中止）** | P50 = `0.904 ms`，P95 = `1.268 ms`，P99 = `1.300 ms`，max = `1.300 ms`（min `0.335 ms`，mean `0.885 ms`） |
| **FluxGate 实时 RSS**（macOS `ps -o rss=`，独立采样线程，请求周期 `25.0 ms`，实测均值 `25.292 ms` [min `20.957`, max `33.077`]，共 `13` 次） | 基线 = `2,800 KiB`（~2.73 MiB），采样峰值 = `3,952 KiB`（~3.86 MiB），结束 = `3,952 KiB`，`VmHWM` = macOS 无此字段（Linux 通过 `/proc/<pid>/status` 上报） |
| **文件描述符恢复（`GET /stats`）** | 空闲基线 `open_fds = 10`，运行后 `open_fds = 10`（精确回落至基线：`true`） |
| **并发槽位与连接回收** | `peak_in_flight = 16`（16 条慢消费者完全并发在途），运行后 `in_flight = 0`，`active_connections = 1`（查询 `/stats` 自身） |
| **配置的每连接缓冲上限** | `max_request_header_bytes = 16,384`，`max_request_body_bytes = 1,048,576`，`max_upstream_header_bytes = 16,384`，`max_error_body_bytes = 65,536`，`max_read_chunk_bytes = 8,192`，`max_sse_event_bytes = 65,536`，`max_in_flight = 64` |

---

## 3. 零间隔本机环回吞吐对照（`interval_ms = 0.0`，并发 = 16）

每组每负载 20 次预热 + **200 次实测**，无事件间隔（上游负载为每条流 `64` 条内容事件 + `role` + `finish_reason` + `[DONE]` 共 `67` 帧上游 SSE；开启脱敏时下游出站帧数会随滞留或空帧抑制而有所差异）。

| 分组 | 负载 | 完成数 | 失败率 | TTFT P50 (ms) | E2E P50 (ms) | E2E P99 (ms) | 吞吐 (req/s) |
|---|---|---:|---:|---:|---:|---:|---:|
| **第 1 组** — Client 直连 Mock | `clean` | 200/200 | 0.00% | 4.040 | 6.114 | 7.046 | 2,078.0 |
| **第 2 组** — FluxGate（`off`） | `clean` | 200/200 | 0.00% | 4.893 | 5.622 | 7.232 | 2,132.3 |
| **第 3A 组** — FluxGate（`fixed`） | `clean` | 200/200 | 0.00% | 2.197 | 6.443 | 9.492 | 1,930.4 |
| **第 3B 组** — FluxGate（`state-aware`） | `clean` | 200/200 | 0.00% | 2.242 | 6.610 | 10.149 | 1,866.4 |
| **第 1 组** — Client 直连 Mock | `pattern_rich` | 200/200 | 0.00% | 4.132 | 5.892 | 6.890 | 2,077.3 |
| **第 2 组** — FluxGate（`off`） | `pattern_rich` | 200/200 | 0.00% | 4.997 | 5.729 | 6.887 | 2,146.7 |
| **第 3A 组** — FluxGate（`fixed`） | `pattern_rich` | 200/200 | 0.00% | 2.435 | 5.216 | 8.333 | 2,156.8 |
| **第 3B 组** — FluxGate（`state-aware`） | `pattern_rich` | 200/200 | 0.00% | 2.431 | 5.404 | 8.320 | 2,089.1 |

对照运行中的第 4 组结果一致：`16/16` 慢消费者完成、`48/48` 主动取消中止（`client_disconnected = 48`，P50 = `0.821 ms`、P95 = `1.162 ms`、P99 = `3.116 ms`）、实时 RSS `2,816 KiB → 3,952 KiB`（实测采样均值 `25.053 ms`，共 14 次）、`peak_in_flight = 16`、`open_fds` 精确回落（`10 → 10`）。

---

## 4. 适用边界与方法学说明

1. **同机环回压测驱动**：Python `asyncio` 客户端与 `MockUpstreamServer` 同处单个 Python 进程内，与单线程 C++20 FluxGate 共用 `127.0.0.1` 环回口。在零间隔（`0 ms`）极限压测中，Python 事件循环调度本身占显著比重，也会导致第 3 组 TTFT 表面上略低于第 1 组（FluxGate 的内核套接字缓冲解耦了同一 Python 事件循环内 Mock 写出与客户端读取的竞争）。因此零间隔吞吐代表同机环回下的相对开销对比，而非独立多机 C++ 压测器的极限压测值。
2. **RSS 采样粒度**：macOS 上通过独立采样线程以 `ps -o rss=` 采集实时常驻内存（实测均值 `~25.0 ms`），不提供 Linux `VmHWM` 类型的内核历史高水位字段，短于采样间隔的瞬时分配脉冲可能落在采样间隙之间。因此内存有界性由**实时采样 RSS（16 路并发慢流峰值 ~3.8 MiB）**与**硬性每连接缓冲上限**及**启动期紧凑 `AcAutomaton`（最大 256 KiB 词典编译后约 6.0 MiB < 16 MiB）**共同佐证。
3. **协议与功能范围**：本报告严格覆盖单线程 `asio::io_context` 明文 HTTP/1.1 SSE 代理与单 `choices[0].delta.content` 固定词典精确 UTF-8 脱敏，不涵盖上游 TLS 握手开销、多线程扩展、通用 DLP/正则检测或与第三方网关的横向对比。
