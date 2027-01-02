# 规格 003：跨事件流式 AC 脱敏、差分验证与自对照压测（第 3 周）

[English](spec.md) | **简体中文**

**里程碑**：第 3 周（收官里程碑）  
**目标**：在 JSON 反转义后的 `choices[0].delta.content` 层实现确定性的跨 SSE 事件 Aho-Corasick 固定词典脱敏，在随机分片下证明固定滞留与 AC 状态感知最小滞留两种策略均与独立 Python 全量文本参考模型 100% 一致，并交付可一键复现的 4 组自对照压测报告。

*（范围诚实声明：脱敏严格限定于单 `choices[0]`、纯文本 `delta.content`、有限固定词典与精确 UTF-8 字节序列匹配；明确**不是**通用 DLP、不支持工具调用/函数参数审查、多模态过滤、Unicode 归一化/形近字绕过防御或任意正则密钥识别。）*

---

## 1. 范围

### 本周实现范围（第 3 周）
直接建立在第 2 周已完成的单线程 `boost::asio::io_context` 网关之上（`Session::stream()`、`SseFramer`、`Config`、`GatewayStats`、`MockUpstreamServer`）：

1. **CLI 参数、安全词典加载与启动期编译（与第 1、2 周完全向后兼容）**：
   - 保留第 1、2 周全部既有 CLI 参数不变（包括 `--redact-mode off` 时第 1 周的小 `max_sse_event_bytes` 行为）。
   - 新增第 3 周 CLI 参数（在 `parse_cli()` 校验，非法/越界退出码 `2`，全部列于 `print_usage()`）：
     - `--redact-mode <off|fixed|state-aware>`（默认 `off`）。
     - `--redact-word <pattern>`（可重复指定，每次添加一条字面量 UTF-8 敏感词；支持 `--` 开头的字面量值，如 `--redact-word --secret` 或 `--redact-word=--secret`）。
     - `--redact-words-file <path>`（可重复指定，逐行流式读取 UTF-8 文本文件）。
     - `--redact-replacement <text>`（默认 `"***"`；须为合法 UTF-8、长度 `<= 256` 字节、不含内嵌 NUL；允许空串 `""` 表示删除；支持 `--` 开头字面量；跟踪显式传参标志 `redact_replacement_set`，使 `--redact-mode off --redact-replacement '***'` 被明确拒回）。
   - **文件解析与增量有界词典校验（全参解析后）**：
     - `--redact-words-file` 解析：仅在文件字节 0 处剥离可选 UTF-8 BOM（`\xEF\xBB\xBF`）；支持 `\r\n` 与 `\n` 行尾（含无尾换行的末行）；拒绝孤立 `\r` 与内嵌 NUL（`'\0'`）；忽略空行（`""`）；保留纯空白非空行作为字面量敏感词；不设 `#` 注释语法以确保 `#` 开头敏感词无歧义。
     - **读取过程中增量限额**（绝不先把超大或重词文件整文件读入内存）：跨 `--redact-words-file` 总读取字节 `<= 4 MiB`；每条词非空、合法 UTF-8、`<= 1024` 字节、无内嵌 NUL；边读边去重，去重后总词数 `<= 4096` 且去重后总词字节数 `<= 262,144` 字节（256 KiB）。
     - 跨参数校验：若 `--redact-mode off` 但显式传入 `--redact-word`、`--redact-words-file` 或 `--redact-replacement` → 退出码 `2`；若 `--redact-mode` 为 `fixed` 或 `state-aware` 且总词数为 0 → 退出码 `2`；`--redact-words-file` 不可读 → 退出码 `2`。
   - **紧凑启动期编译与零每会话词典拷贝**：
     - 仅当 `--redact-mode != off` 时，`Server` 启动期一次性编译不可变 `std::shared_ptr<const AcAutomaton>`，采用紧凑转移存储（如排序边表 / 扁平邻接数组，绝不使用每节点 256 路稠密 `uint32_t` 表），确保即便在 256 KiB 满载词典下编译内存也严格有界（`<= 262,145` Trie 节点、`< 16 MiB`）。
     - `Session` 绝不按连接拷贝原始词表 vector，仅持有 `std::shared_ptr<const AcAutomaton>`（`off` 模式下为空）。`--redact-mode off` 走既有第 1/2 周零开销透传路径，不做 JSON 解析。

2. **精确匹配、`hold_depth[u]` 不变量与有界流式脱敏器（`AcAutomaton` + `StreamRedactor`）**：
   - **规范匹配语义 — 最左最长非重叠（Leftmost-Longest Non-Overlapping）精确 UTF-8 匹配**：
     - 从拼接纯文本 `i = 0` 扫描；在最早出现一个或多个匹配的位置 `i`，选取起点为 `i` 的**最长**匹配词 `p`，输出 `replacement` 并推进 `i += len(p)`；否则输出位置 `i` 的 UTF-8 标量并推进至下一字符。
     - `--redact-mode fixed` 与 `--redact-mode state-aware` 的最终脱敏输出必须与该规范语义**逐字节完全一致**。
   - **AC 自动机 `hold_depth[u]` 递推关系（`state-aware`）**：
     - 对每个 Trie 节点 `u`，定义 `hold_depth[u]` 为从 `root` 到 `u` 的路径后缀中，属于词典某词**真前缀**的最大长度：
       - 若 `u` 至少有一条真实 Trie 子边（`has_trie_child[u] == true`）：`hold_depth[u] = depth[u]`；
       - 否则（`has_trie_child[u] == false`）：`hold_depth[u] = hold_depth[fail[u]]`。
     - 精确限定性质：
       - 恒有 `0 <= hold_depth[u] <= max_pattern_len - 1`。
       - 当且仅当**不存在可继续扩展的词典真前缀后缀**（`hold_depth[u] == 0`）时，`state-aware` 滞留为 0；若当前末尾是可继续扩展的非匹配前缀（如词典 `{"ab"}` 遇 `"a"`），会先扣留 `"a"` 直到后续字节打断前缀（如 `"x"`）才放行。
       - 叶节点匹配立即结算的前提是它在最左最长优先级上胜过全部更早未决起点（如 `{"ab", "abc", "bd"}` 遇 `"abd"` 必须输出 `"***d"`，因更早的 `"ab"` 胜过叶节点 `"bd"`）。
   - **流式起点承诺前沿不变量（`fixed` 与 `state-aware` 共用）**：
     - 记 `hold_len = hold_depth[u]`（`state-aware`）、`hold_len = min(pending.size(), max_pattern_len - 1)`（`fixed`），在 `StreamRedactor::flush()` 中 `hold_len = 0`。
     - 定义**起点承诺前沿** `cut = pending.size() - hold_len`：
       - 按最左最长顺序结算所有起点严格 `< cut` 的位置。
       - 若最早未决起点 `s < cut` 存在已完成匹配，选取起点为 `s` 的最长匹配 `[s, e)`，先吐出字面量 `pending[0 .. s)` 再吐出 `replacement`，**即使 `e >= cut` 也完整消费 `[0, e)`**，丢弃所有 `start < e` 的重叠候选，仅对未消费尾巴 `pending[e .. end)` 重算/恢复 AC 状态（**绝不**扫描 `replacement` 字节）。
       - 若 `cut` 之前无匹配起点，吐出经 UTF-8 码点对齐后的安全字面量前缀至 `cut`。
   - **独立未完结 UTF-8 残字节缓冲与有界候选/输出**：
     - 生产 JSON 的每个 `delta.content` 字符串必须各自为合法 UTF-8。面向单元测试的任意字节切分喂入，`StreamRedactor` 在扫描完整 UTF-8 标量前维护独立的**未完结 UTF-8 残字节缓冲（`<= 3` 字节）**，在正常 `flush()` 时拒绝非法 UTF-8 字节序列或非空残余字节（报脱敏错误）。
     - 吐出字面量前缀 `pending[0 .. emit_len)` 且 `emit_len < pending.size()` 时，若 `pending[emit_len]` 为 UTF-8 续字节（`(byte & 0xC0) == 0x80`），回退 `emit_len` 至该字符首字节（至多 3 字节）。由此经对齐后的 `pending` 字面量尾长严格有界于 **`(max_pattern_len - 1) + 3` 字节**（另加独立 UTF-8 解码缓冲 `<= 3` 字节）。
     - **有界候选存储与增量单帧输出（防 `O(N*L)` 与全量膨胀缓冲）**：`pending` 内每个未决起点最多只存 **1** 个最长匹配长度（绝不物化全部重叠出现列表），并通过拉取式增量接口每次只生成并持有**至多 1 条出站 SSE 帧**（绝不在内存中整批展开全部替换帧）。

3. **SSE 字段解析、应用层状态机、失败即闭 JSON 与出站大小上限（`SseJsonRedactor`）**：
   当 `--redact-mode != off` 时，严格作用于 `SseFramer` 产出的每条完整事件：
   - **WHATWG SSE 字段解析**：
     - 在 SSE 字节流最开头剥离至多一个可选 UTF-8 BOM（`\xEF\xBB\xBF`）。
     - 混在字段间的注释行（`:`）在组装载荷时忽略；纯注释块（无字段）原样透传，不触碰也不刷出 `StreamRedactor`。
     - 纯元数据块（含 `event:`/`id:`/`retry:` 但无 `data:` 行）原样透传（受出站大小上限约束），不触碰也不刷出 `StreamRedactor`。
     - 无冒号字段按 WHATWG SSE 视为空值（单独 `data` 行追加空串）；未知字段名忽略。
     - 多行 `data:` 去掉 `data:` 后至多一个 ASCII 空格（`0x20`），用 `'\n'` 拼接为 `data_payload`。
     - 转发、重写、`[DONE]` 与拆帧事件均保留附带的 `event:`、`id:`、`retry:` 元数据（拆帧时附在首帧，绝不静默丢弃携带 `event:`/`id:`/`retry:` 的滞留帧）。
   - **应用层 SSE 流状态机（根治提前刷出绕过脱敏！）**：
     维护 `RedactionStreamState`：`StreamingContent` → `Finished` → `UsageSeen` → `DoneSeen`（任何非法转换都必须在**刷出任何滞留字节之前**立刻 `close_once(CloseReason::RedactionError)`！）：
     - **`StreamingContent` 状态**：
       - 合法单 `choices[0]` 事件（无 `finish_reason`）：非空字符串 `delta.content` 喂入 `StreamRedactor::feed()`；首片保留 `role`；仅当 `emitted` 为空且该事件无 `role`、无 `usage`、无 `event:`/`id:`/`retry:` 元数据时抑制冗余空帧。
       - 合法单 `choices[0]` 事件且含非 null `finish_reason`：若 `delta.content` 非空先喂入 `StreamRedactor::feed()`，随后调用 `StreamRedactor::flush()` **一次**，**先**发出全部剩余安全正文帧（`finish_reason: null`，若带 `role` 则放在首个正文帧），**再**发出 1 条终结帧承载 `finish_reason`（`delta: {}`，若原帧同带 `usage` 则置于此帧）；转入 `Finished`（同带 `usage` 则转 `UsageSeen`）。
       - 真正的 `usage`-only 事件（`usage` 必须为非 null JSON 对象，且 `choices` 缺失或为 `[]`）：调用 `StreamRedactor::flush()` **一次**，**先**发出剩余安全正文帧，再转发该 `usage` 事件；转入 `UsageSeen`。
       - 精确 `[DONE]` 事件（WHATWG 去单空格后 `data_payload == "[DONE]"`；多余空白交 JSON 解析失败 → `RedactionError`）：调用 `StreamRedactor::flush()` **一次**，**先**发出剩余安全正文帧，再发 `data: [DONE]\n\n`（保留 `event:`/`id:`/`retry:`）；转入 `DoneSeen`。
     - **`Finished` 状态**：仅允许纯注释/纯元数据块、至多 1 条合法 `usage`-only 事件（`→ UsageSeen`）或精确 `[DONE]`（`→ DoneSeen`）；任何后续 `choices` 内容或重复 `finish_reason` → **失败即闭（`RedactionError`）**。
     - **`UsageSeen` 状态**：仅允许纯注释/纯元数据块或精确 `[DONE]`（`→ DoneSeen`）；任何后续内容、`finish_reason` 或第二条 `usage` → **失败即闭（`RedactionError`）**。
     - **`DoneSeen` 状态**：仅允许纯注释/纯元数据块（或干净 HTTP EOF）；任何后续 `data:` 事件（内容、`usage`、重复 `[DONE]`、畸形 JSON）→ **失败即闭（`RedactionError`）**。
   - **严格失败即闭 JSON 与信封校验（在任何刷出之前执行！）**：
     - 调用 `nlohmann::json::parse()` **之前**先扫描拒绝 `data_payload` 中的原始 NUL（`'\0'`）字节（避免 `nlohmann::json` 将 `{}\0junk` 误判为 `{}`）。
     - 通过 SAX 重复键校验拒绝 JSON 对象内的重复成员键（防止重复 `choices` 夹带内容）。
     - 用带长度的 `std::string`/`std::string_view` 完整保留反转义后的 `\u0000`（`dump()` 安全重转义），支持合法 UTF-16 代理对（`\uD83D\uDE00`），将全部 `nlohmann::json::exception`（孤立代理项、数值溢出 `1e999`、非法语法）映射为 `CloseReason::RedactionError`。
     - 拒绝非对象 JSON、空对象 `{}` 或错误信封 `{"error":...}`（既无合法 `choices[0]` 也无真正非 null 对象 `usage`）、非数组 `choices`、`choices.size() > 1`、非对象 `choices[0]`、跨事件变化的 `choices[0].index`（须为非负整数，缺失默认 `0`，首次观测后须保持恒定）、非对象 `choices[0].delta`（存在且非 null 时）、非字符串非 null `delta.content`、非字符串非 null `delta.role`，以及**任何其他非 null `delta` 字段**（`tool_calls`、`function_call`、`refusal`、`reasoning_content`、`audio` 等）→ 立即 `CloseReason::RedactionError`。
     - 合成刷出信封：产出最小合法 `{"choices":[{"index":<cached_index>,"delta":{"content":"..."},"finish_reason":null}]}`，仅附带先前分片已缓存的顶层 `id`/`object`/`created`/`model`（未出现过的字段不凭空伪造）。
   - **出站事件大小上限（每条序列化出站事件严格 `<= max_sse_event_bytes`）**：
     - 对**每一条**序列化出站 SSE 事件执行 `serialized_bytes <= max_sse_event_bytes`（计入 `event:`/`id:`/`retry:`、`data: ` 前缀、含转义的紧凑 UTF-8 JSON 与末尾 `\n\n`）。
     - 将脱敏后文本按 UTF-8 码点边界打包拆分成多条有界 delta SSE 帧（首片保留 `role`，`finish_reason`/`usage` 仅置于独立终结帧）。
     - **无法满足上限时失败即闭**：若任意不可拆分的必需出站事件（如规范 14 字节 `data: [DONE]\n\n`、`finish_reason`/`usage` 终结帧、保留的元数据，或最小 delta 信封加上**单个** JSON 编码后的 UTF-8 码点）超出 `max_sse_event_bytes`，立即以 **`CloseReason::EventOverflow`** 中止（不再发起任何写出及 `0\r\n\r\n`）。
   - **HTTP 完成 vs `SseFramer::Complete`/`Incomplete` 与逐帧写生命周期**：
     - 当 `--redact-mode != off` 时，HTTP 正常完成后先通过 `SseJsonRedactor` 排空 `framer.finish()` 可能返回的精确上限待决 CR 事件，再调用一次 `framer.finish()`：
       - 仅当返回 **`SseFramer::Status::Complete`**：刷出尚未刷出的 `StreamRedactor` 安全文本（若仍处 `StreamingContent`）、逐帧写出、写 `0\r\n\r\n` 并记 `NormalCompletion`。
       - 若返回 **`SseFramer::Status::Incomplete`**（EOF 时残留未终结 SSE 字节）：立即以 **`CloseReason::RedactionError`** 中止（丢弃滞留字节，不写 `0\r\n\r\n`）。
     - `--redact-mode off` 完整保留第 1/2 周对 `Incomplete` 的既有行为。
     - `SseJsonRedactor` 产出的每一条出站帧（刷出帧、拆帧、终结帧、`[DONE]`）都必须经由既有的 `start_write_timer() -> async_write -> finish_write(ec)` 串行写出（写期间暂停 `stream_idle_timeout_ms`，写失败/超时/关闭立即停止）。
     - 任何异常中止（`partial_message`、超时、`ClientDisconnected`、`EventOverflow`、`RedactionError`、`UpstreamError`）：丢弃滞留字节且**不再发起任何**终结写出（`0\r\n\r\n` 或 `[DONE]`）；此前已转发的字节/事件不可撤回。

4. **`GatewayStats` 与 `GET /stats` 扩展**：
   - 规范新增 `CloseReason::RedactionError`（置于哨兵之前或引入显式 `CloseReason::Count`，同步更新 `src/stats.cpp` 的 `close_reason_names` 及 `tests/lifecycle_test.cpp` 的 `GatewayStatsTest.ExactSchemaIncludesEveryCloseReasonAndExcludesSuccessfulAdmin` 以覆盖全部 14 种关闭原因与互异计数）。

5. **Mock 上游扩展与独立 Python 差分套件**：
   - 在保留全部既有第 1、2 周场景选择器的前提下扩展 `tools/mock_upstream/server.py`：
     - **`custom_sse`**：支持调用方自定义 SSE 帧（文本或 raw hex/base64 字节以注入非法 UTF-8 与原始 NUL）、可选的逐帧独立派发门闩（经 `/_control/custom/ack` 与 `/_control/custom/status` 带代际控制，不依赖客户端是否收到正文）、随机字节碎包，以及在第 `k` 帧后强制中断 TCP。
     - **`bench_stream`**：固定随机种子且固定长度的确定性压测 SSE 负载（覆盖无命中常规文本与高密度跨事件命中文本两种模式）。
     - **逐流中止时间戳**：按调用方传入的 `stream_id` 记录单调时钟中止时间戳（通过 `/_control/stats` 或 `/_control/aborts` 查询），杜绝并发取消互相覆盖单一全局时间戳。
   - 在 `tests/e2e/test_redaction_diff.py`（以显式超时和 `$<TARGET_FILE:fluxgate>` 注册进 `CMakeLists.txt`）中实现：
     - 零共享逻辑的独立 Python 全量最左最长参考实现 + 独立 WHATWG SSE 线缆解析器（支持多行 `data:`、注释与 `event:`/`id:`/`retry:`）。

6. **4 组自对照压测套件与报告（`tools/bench/run_bench.py`、`docs/BENCHMARKS*.md`）**：
   - 零第三方依赖 Python 压测脚本，支持 `--fluxgate-bin`、`--output-json`、`--output-md` 与 `--quick`（有界快速冒烟模式，注册进 CTest，在 Debug 与 ASan/UBSan 下校验正确性与输出结构，不设脆弱延迟阈值）。
   - 在 Release（`-O3`）构建下对第 1–3 组采用**完全相同的确定性控制条件**（固定 token 序列、词典、事件数、发送节奏、并发数、排除在统计外的预热轮次，且**每组启动全新 FluxGate 进程**，同时覆盖**无命中长词典常规文本**与**高密度跨事件命中文本**；第 4 组则运行专用的无节流慢消费者与并发取消阶段，预热轮次为 0，以便在流量前测得空闲基线 `open_fds` 与实时 RSS，并在压测报告中明确标注）：
     1. **第 1 组 — 客户端直连 Mock**：基线 TTFT（发请求至收到首条含**非空解码 `delta.content`** 的 SSE 事件）、端到端延迟、吞吐、完成/失败率（`failed / total_attempted`）。
     2. **第 2 组 — 客户端 → FluxGate（`--redact-mode off`）→ Mock**：纯代理附加开销。
     3. **第 3 组 A/B — 客户端 → FluxGate（`--redact-mode fixed` vs `--redact-mode state-aware`）→ Mock**：在常规与命中两种负载下对比 TTFT（最近秩 P50/P95/P99）与端到端延迟。
     4. **第 4 组 — 慢消费者与客户端主动断连**：通过跨平台进程级采样（macOS `ps -o rss=` / Linux `/proc/<pid>/status` `VmRSS` 与 `VmHWM`，严禁使用 `RUSAGE_CHILDREN`）记录 FluxGate 自身实时 RSS 峰值并明示采样间隔与配置缓冲上限、对比空闲基线 vs 压测后 `open_fds`（`GET /stats`）、`peak_in_flight`，以及逐流取消回收耗时（客户端断开至 Mock 逐流中止时间戳的 P50/P95/P99）。
   - 在 `docs/BENCHMARKS.md` 与 `docs/BENCHMARKS.zh-CN.md` 中完整公布 Release（`-O3`）实测表、精确复现命令、硬件/OS/编译器/提交 SHA、样本数、失败率与能力边界，并同步更新 `README.md` 与 `README.zh-CN.md`。

### 第 3 周明确不做
- 通用 DLP、正则/熵值密钥识别、Unicode NFKC/形近字防绕过、工具调用/refusal/reasoning/多 choice（`n > 1`）脱敏、多模态内容审查。
- 上游 TLS 连接池、非幂等 `POST` 静默重试、精确实时 TPM、动态 TTFT 路由、MCP 动态控制面。
- LiteLLM 跑分对比竞赛或预设 5000 并发虚荣指标。

---

## 2. 验收标准（第 3 周退出闸门）

1. **确定性 C++ 单元测试（GTest：`tests/config_test.cpp`、`tests/lifecycle_test.cpp`、`tests/ac_redactor_test.cpp`）**：
   - `ConfigTest`：覆盖 `--redact-mode`、可重复 `--redact-word` 与 `--redact-words-file`（BOM、CRLF/LF、无尾换行末行、`#` 与 `--` 开头字面量、拒回孤立 `\r`/内嵌 NUL/超长行/4 MiB 文件上限/256 KiB 总词字节上限/4096 去重词数上限）、`--redact-replacement`（空串 `""`、`--` 开头、非法 UTF-8、`--redact-mode off` 显式传默认值拒回）与 `print_usage()`。
   - `GatewayStatsTest`（`tests/lifecycle_test.cpp`）：更新精确结构测试，断言全部 14 种关闭原因（含 `redaction_error`）与互异计数。
   - `AcRedactorTest`：
     - 最左最长核心用例：`{"ab"}` 对 `"a"` 后 `"x"`（先扣 `"a"` 再吐 `"ax"`）；`{"ab","abc","bd"}` 对 `"abd"` → `"***d"`；`{"ab","bc"}` 对 `"ab"` 后 `"c"` → `"***c"`；`{"abcd","bc"}` 对 `"abc"` 后 `"e"` → `"a***e"`、对 `"abcd"` → `"***"`；`{"abc","abcd"}` 对 `"abcd"` → `"***"`（`state-aware` 于 `'d'` 立即输出）与 `"abcx"` → `"***x"`；`{"a","aa"}` 对 `"aaa"` → `"******"`。
     - `fixed` 与 `state-aware` 在 1 字节、2 字节及随机切分下对 ASCII、3 字节中文、4 字节 Emoji、转义 `\u0000`、删除（`""`）与膨胀产出 100% 一致；独立未完结 UTF-8 残字节缓冲正确处理拆开的多字节字符（如 `L=1` 喂入 `😀` 首字节 `F0`），`flush()` 拒绝非法/未完结 UTF-8，且每次吐出切片恒为合法 UTF-8。
     - 对抗有界性：`{"a", "aa", ..., "a^256"}` + 256 字节替换串增量逐帧产出，不整批物化展开输出。
     - `SseJsonRedactor` 单元用例：流首 BOM、纯注释/纯元数据透传、无冒号 `data`、多行 `data:`、滞留/拆帧/`[DONE]` 元数据保留、原始 NUL（`{}\0junk`）拒回、重复 JSON 键拒回、孤立代理项与 `1e999` 拒回、合法 `\uD83D\uDE00` 与 `\u0000` 保留、全部提前刷出绕过变体（`{}`、无 `usage` 的 `choices: []`、`{"error":...}`、`finish_reason`/`usage`/`[DONE]` 后继续发正文、重复终结帧）、合并 `content` + `finish_reason` 顺序（先正文后终结帧）、`choices[0].index` 变化拒回、非 null 不支持 `delta` 字段（`tool_calls`/`refusal`/`reasoning_content`/`audio`）拒回、出站大小精确刚好/超 1 字节/不可拆 Emoji/`\u0001` 转义/14 字节 `[DONE]` → `EventOverflow`，以及 `SseFramer::Incomplete` → `RedactionError`。

2. **独立 Python 差分与对抗性 E2E 套件（`tests/e2e/test_redaction_diff.py`，注册进 CTest）**：
   - **随机差分测试**：>= 100 组固定随机种子（失败打印复现种子），混合重叠词、中文/Emoji UTF-8、`\uXXXX` 转义、代理对、`\u0000`、删除 `""`、膨胀、多行 `data:`、`event:`/`id:`/`retry:`、插空 `:注释`、`role`/`finish_reason`/`usage`/`[DONE]` 与随机 TCP/SSE 碎包；使用独立线缆解析器断言每次输出 UTF-8 合法、每帧 `<= max_sse_event_bytes`、终结帧顺序与数量正确、HTTP 终结块 `0\r\n\r\n` 完整，且 Python 全量参考模型、`fixed`、`state-aware` 三方还原文本 **100% 完全一致**。
   - **门闩同步滞留延迟对照（`custom_sse`）**：16 字节词（`"0123456789abcdef"`）、2 字节无前缀短事件（`"zz"`）并在第 7 条（累计 14 字节）后插 `:sync\n\n` 注释：`state-aware` 在放行第 2 条前即收到第 1 条；`fixed` 收到 `:sync` 时正文仍为 0 字节，待放行第 8 条（累计 16 字节）后恰好吐出 **1** 字节（`"z"`）。
   - **失败即闭安全证明**：
     - `custom_sse` 先发安全标记 `"ok-"` 再发滞留 `"pass"`（词典 `{"password"}`）后中途强断 TCP → 客户端收到 `"ok-"`、绝不收到 `"pass"`、观测到 HTTP 截断（无 `0\r\n\r\n`、无 `[DONE]`）。
     - 滞留 `"pass"` 期间注入畸形 JSON、原始 NUL JSON、非法 UTF-8 字节、重复 JSON 键、`{}` 提前刷出攻击、多 choice、`delta.tool_calls`、`delta.refusal` 及尾部未终结 SSE（`SseFramer::Incomplete`）→ 客户端绝不收到 `"pass"`、无 `[DONE]`、无 `0\r\n\r\n`，`GET /stats` 精确记录 `redaction_error` 增量 == 1。
     - 不可满足的 `max_sse_event_bytes`（如 47 字节配 `a -> 😀`）→ 失败即闭并记 `event_overflow` 增量 == 1。
   - **脱敏开启下的慢读、断连与写超时测试**：在替换膨胀的多帧输出中途卡住慢客户端，验证背压、客户端取消与 `downstream_write_timeout_ms` 及 FD/在途基线回归。
   - **刷出顺序证明**：滞留 `"pas"` 后分别接 (a) 空 `finish_reason: "stop"` + `usage` + `[DONE]` 与 (b) 合并 `content` + `finish_reason: "stop"` → `"pas"` 严格先于 `finish_reason`、`usage` 与 `[DONE]` 到达。
   - **OpenAI Python SDK 兼容验证**：真实 `openai.OpenAI` 流式客户端在 `--redact-mode state-aware` 下端到端通过（缺少 `openai` 包时优雅跳过，本地实测通过）。

3. **压测冒烟、Release 报告与验证门禁**：
   - `bench_smoke`（`tools/bench/run_bench.py --quick --fluxgate-bin $<TARGET_FILE:fluxgate>`）在 Debug 与 ASan/UBSan CTest 中均通过。
   - 在本地 Release（`-O3`）跑完 4 组完整压测并写入 `docs/BENCHMARKS.md` 与 `docs/BENCHMARKS.zh-CN.md`（附精确命令、环境/编译器/提交 SHA、缓冲上限、RSS 采样节奏、样本数、失败率与能力边界）。
   - 第 1、2 周全部既有 CTest 用例不做任何弱化、100% 保持绿灯；`./scripts/check.sh`（`clang-format` + `debug` + `asan` + `--no-tests=error`）与 GitHub Actions CI 零警告全绿。
