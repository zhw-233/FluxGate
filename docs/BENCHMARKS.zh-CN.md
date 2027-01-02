# FluxGate 性能基准报告（第 3 周自对照评测）

[English](BENCHMARKS.md) | **简体中文**

本报告记录 FluxGate 第 3 周（`003-ac-redaction-bench`）可复现的 4 组自对照基准实测数据，量化纯代理转发开销、固定滞留（`L - 1`）与 AC 状态感知最小滞留（`hold_depth[u]`）对 TTFT 的影响、慢消费者背压下的内存与 FD 收敛性，以及客户端主动取消时的上游中止耗时。

---

## 1. 测试环境与复现命令

以下全部实测均基于干净工作树的 **Release（`-O3`）** 构建，**每组启动全新独立的 FluxGate 进程**，并在组间调用 `POST /_control/reset`。

| 项目 | 配置与实测值 |
|---|---|
| **采样时间（UTC）** | `2027-01-02T08:05:38Z`（带节奏）/ `2027-01-02T08:05:49Z`（零间隔对照） |
| **Git 提交** | `06286c8d03819240a4f7869dee1fdabffa285390`（`git_dirty: false`） |
| **构建配置与编译选项** | `Release`（`-O3 -DNDEBUG`，单线程 `asio::io_context`） |
| **编译器** | `Apple clang version 21.0.0 (clang-2100.1.1.101)` |
| **操作系统 / 架构** | `macOS-27.2.1-arm64-arm-64bit-Mach-O`（`arm64`） |
| **CPU** | `Apple M5`（10 逻辑核心） |
| **压测驱动** | `Python 3.15.3`（纯标准库，零第三方依赖） |

### 完整复现命令

```bash
# 1. 编译 Release（-O3）可执行文件
cmake --preset release && cmake --build --preset release

# 2. 主 4 组带节奏基准（2.0 ms/token 节奏，每组每负载 16 预热 + 120 实测）
python3 -B tools/bench/run_bench.py \
  --fluxgate-bin build/release/fluxgate \
  --output-json build/release/bench_paced.json

# 3. 零间隔本机环回吞吐对照（0.0 ms 间隔，20 预热 + 200 实测）
python3 -B tools/bench/run_bench.py \
  --fluxgate-bin build/release/fluxgate \
  --interval-ms 0 --requests 200 --concurrency 16 --warmup 20 --event-count 64 \
  --output-json build/release/bench_unthrottled.json
```

### 固定控制变量

- **确定性流生成器**：`MockUpstreamServer` 的 `bench_stream`，`seed = 20270301`，每条流固定 `event_count = 64` 条内容 SSE 事件（外加 1 条空内容 `role: "assistant"` 首帧、1 条 `finish_reason: "stop"` 终结帧、1 条 `data: [DONE]` 帧），每条内容事件 `chunk_chars = 8` 字节。
- **词典**：64 条固定字面量模式（总计 `2,747` 字节，最长模式 `L = 64` 字节 → 固定滞留 `L - 1 = 63` 字节），替换串 `"[REDACTED]"`。
- **双负载**：
  - `clean`：确定性纯小写文本，**0** 次词典命中（用于隔离长词典下正常流量上的滞留延迟）。
  - `pattern_rich`：与 `clean` 保持完全相同的事件数与逐事件字节长度，每 `8` 条事件跨事件边界切分嵌入敏感词（`pattern_every = 8`）。
- **逐请求正确性校验**：全部 4 组的每一条实测请求均校验 HTTP `200` chunked 完整终结（`0\r\n\r\n`）、终结帧完整性，并与独立 Python 全量最左最长参考模型进行 **100% 逐字节等价校验**。
- **TTFT 与分位数定义**：TTFT 严格测量从客户端开始发送请求到收到**首条携带非空解码 `choices[0].delta.content` 的 SSE 事件**耗时（忽略仅含 `role` 的首帧）；分位数采用精确 **nearest-rank**（`ceil(p/100 * N)`）。

---

## 2. 主 4 组带节奏流式实测（`interval_ms = 2.0`，并发 = 16）

每组每负载先执行 16 次不计入统计的预热请求，再执行 **120 次实测请求**（`64` 条内容事件 × `8` 字节，`2.0 ms/事件` 节奏）。

### 第 1–3 组：TTFT 与端到端延迟对比

| 分组 | 负载 | 完成数 | 失败率 | TTFT P50 (ms) | TTFT P95 (ms) | TTFT P99 (ms) | E2E P50 (ms) | E2E P95 (ms) | E2E P99 (ms) | 吞吐 (req/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **第 1 组** — Client 直连 Mock | `clean` | 120/120 | 0.00% | 1.560 | 2.016 | 2.071 | 144.003 | 156.368 | 156.643 | 100.6 |
| **第 2 组** — FluxGate（`--redact-mode off`） | `clean` | 120/120 | 0.00% | 2.041 | 2.999 | 3.464 | 143.331 | 152.388 | 153.408 | 102.1 |
| **第 3A 组** — FluxGate（`--redact-mode fixed`，`L-1=63B`） | `clean` | 120/120 | 0.00% | **17.473** | 18.810 | 19.180 | 145.799 | 156.176 | 157.044 | 99.7 |
| **第 3B 组** — FluxGate（`--redact-mode state-aware`） | `clean` | 120/120 | 0.00% | **2.237** | 4.596 | 4.761 | 144.164 | 154.971 | 155.640 | 100.9 |
| **第 1 组** — Client 直连 Mock | `pattern_rich` | 120/120 | 0.00% | 1.417 | 2.051 | 2.096 | 141.783 | 157.430 | 158.209 | 102.4 |
| **第 2 组** — FluxGate（`--redact-mode off`） | `pattern_rich` | 120/120 | 0.00% | 1.934 | 2.833 | 3.075 | 143.227 | 154.604 | 154.844 | 101.2 |
| **第 3A 组** — FluxGate（`--redact-mode fixed`，`L-1=63B`） | `pattern_rich` | 120/120 | 0.00% | **16.347** | 18.018 | 18.041 | 147.817 | 154.355 | 155.303 | 99.6 |
| **第 3B 组** — FluxGate（`--redact-mode state-aware`） | `pattern_rich` | 120/120 | 0.00% | **2.095** | 2.947 | 3.605 | 147.800 | 154.003 | 156.153 | 99.1 |

**核心观察（第 1–3 组）**：
- **纯代理转发开销（第 2 组 vs 第 1 组）**：TTFT P50 增量仅 `+0.481 ms`（`clean`）/ `+0.517 ms`（`pattern_rich`），240 条实测流 `0.00%` 失败（含 32 条预热共计 `normal_completion = 272`）。
- **固定滞留 vs 状态感知最小滞留（第 3A 组 vs 第 3B 组）**：
  - `fixed`（`L - 1 = 63 B`）在每事件 8 字节、`2.0 ms/事件` 下必须扣留前 7 条事件（`56 B < 63 B`），直到第 8 条事件到达（`64 B`）才能释放首字节，相比透传引入 **`+15.432 ms`**（`clean`）/ **`+14.413 ms`**（`pattern_rich`）的 TTFT P50 惩罚。
  - `state-aware`（`hold_depth[u]`）在无前缀命中时 `hold_depth == 0`，第 1 条事件即刻释放，相比透传仅增加 **`+0.196 ms`**（`clean`）/ **`+0.161 ms`**（`pattern_rich`），消除了固定滞留 **~98.7%** 的 TTFT 额外延迟，同时保证脱敏结果与 `fixed` 及 Python 参考模型逐字节完全一致。

### 第 4 组：慢消费者与客户端主动取消（开启 `state-aware` 脱敏）

使用全新 FluxGate 进程（`--redact-mode state-aware`、`--max-in-flight 64`），先执行 16 路并发慢消费者（`SO_RCVBUF = 4096`，首帧后暂停 `150 ms` 并分段慢读），再执行 48 次并发主动取消（`concurrency = 8`，按唯一 `stream_id` 记录 Mock 上游中止单调时间戳）。

| 指标 | 实测结果 |
|---|---|
| **慢消费者完成情况** | `16 / 16` 全部完成（失败率 `0.00%`，100% 通过 Oracle 校验） |
| **主动取消上游中止记录** | `48 / 48` 全部精准中止（失败率 `0.00%`；`close_reasons.client_disconnected = 48`） |
| **取消清理耗时（客户端断开 → Mock 感知中止）** | P50 = `0.907 ms`，P95 = `1.069 ms`，P99 = `1.105 ms`，max = `1.105 ms`（min `0.386 ms`，mean `0.868 ms`） |
| **FluxGate 实时 RSS**（macOS `ps -o rss=`，每 `25.0 ms` 采样一次，共 `11` 次） | 基线 = `2,752 KiB`（~2.69 MiB），采样峰值 = `3,792 KiB`（~3.70 MiB），结束 = `3,792 KiB`，`VmHWM` = macOS 无此字段（Linux 通过 `/proc/<pid>/status` 上报） |
| **文件描述符恢复（`GET /stats`）** | 空闲基线 `open_fds = 10`，运行后 `open_fds = 10`（精确回落至基线：`true`） |
| **并发槽位与连接回收** | `peak_in_flight = 14`，运行后 `in_flight = 0`，`active_connections = 1`（查询 `/stats` 自身） |
| **配置的每连接缓冲上限** | `max_request_header_bytes = 16,384`，`max_request_body_bytes = 1,048,576`，`max_upstream_header_bytes = 16,384`，`max_error_body_bytes = 65,536`，`max_read_chunk_bytes = 8,192`，`max_sse_event_bytes = 65,536`，`max_in_flight = 64` |

---

## 3. 零间隔本机环回吞吐对照（`interval_ms = 0.0`，并发 = 16）

每组每负载 20 次预热 + **200 次实测**，无事件间隔（每条流 `64` 条内容事件 + `role` + `finish_reason` + `[DONE]` 共 `67` 帧 SSE）。

| 分组 | 负载 | 完成数 | 失败率 | TTFT P50 (ms) | E2E P50 (ms) | E2E P99 (ms) | 吞吐 (req/s) |
|---|---|---:|---:|---:|---:|---:|---:|
| **第 1 组** — Client 直连 Mock | `clean` | 200/200 | 0.00% | 3.795 | 3.951 | 5.501 | 2,165.6 |
| **第 2 组** — FluxGate（`off`） | `clean` | 200/200 | 0.00% | 4.995 | 5.302 | 7.295 | 2,089.6 |
| **第 3A 组** — FluxGate（`fixed`） | `clean` | 200/200 | 0.00% | 2.437 | 6.596 | 9.248 | 1,946.2 |
| **第 3B 组** — FluxGate（`state-aware`） | `clean` | 200/200 | 0.00% | 2.390 | 6.634 | 9.947 | 1,854.9 |
| **第 1 组** — Client 直连 Mock | `pattern_rich` | 200/200 | 0.00% | 3.751 | 3.913 | 5.216 | 2,164.0 |
| **第 2 组** — FluxGate（`off`） | `pattern_rich` | 200/200 | 0.00% | 4.898 | 5.133 | 7.153 | 2,065.8 |
| **第 3A 组** — FluxGate（`fixed`） | `pattern_rich` | 200/200 | 0.00% | 2.633 | 5.183 | 7.761 | 2,175.2 |
| **第 3B 组** — FluxGate（`state-aware`） | `pattern_rich` | 200/200 | 0.00% | 2.782 | 5.415 | 8.108 | 2,054.9 |

对照运行中的第 4 组结果一致：`16/16` 慢消费者完成、`48/48` 主动取消中止（`P50 = 0.894 ms`、`P95 = 1.236 ms`、`P99 = 1.245 ms`）、实时 RSS `2,784 KiB → 3,792 KiB`、`open_fds` 精确回落（`10 → 10`）。

---

## 4. 适用边界与方法学说明

1. **同机环回压测驱动**：Python `asyncio` 客户端与 `MockUpstreamServer` 同处单个 Python 进程内，与单线程 C++20 FluxGate 共用 `127.0.0.1` 环回口。在零间隔（`0 ms`）极限压测中，Python 事件循环调度本身占显著比重，也会导致第 3 组 TTFT 表面上略低于第 1 组（FluxGate 的内核套接字缓冲解耦了同一 Python 事件循环内 Mock 写出与客户端读取的竞争）。因此零间隔吞吐代表同机环回下的相对开销对比，而非独立多机 C++ 压测器的极限压测值。
2. **RSS 采样粒度**：macOS 上 `ps -o rss=` 以 `25 ms` 周期采集实时常驻内存（不提供 Linux `VmHWM` 类型的内核历史高水位字段），短于 `25 ms` 的瞬时分配脉冲可能落在采样间隙之间。因此内存有界性由**实时采样 RSS（峰值 ~3.7 MiB）**与**硬性每连接缓冲上限**及**启动期紧凑 `AcAutomaton`（最大 256 KiB 词典编译后约 6.0 MiB < 16 MiB）**共同佐证。
3. **协议与功能范围**：本报告严格覆盖单线程 `asio::io_context` 明文 HTTP/1.1 SSE 代理与单 `choices[0].delta.content` 固定词典精确 UTF-8 脱敏，不涵盖上游 TLS 握手开销、多线程扩展、通用 DLP/正则检测或与第三方网关的横向对比。
