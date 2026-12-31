# 第 2 周任务清单（`002-lifecycle-backpressure`）

[English](tasks.md) | **简体中文**

遵循铁律 2：在实现 C++ 生命周期与准入核心**之前**或同步构建独立的 Mock 故障场景、单元测试与 E2E 故障注入套件。先将本规格提交至 `main`，再从 `main` 切出短生命周期特性分支开发。

- [x] **T2.1 — Mock 上游故障扩展与独立 E2E 故障验收套件**：在保留全部既有第 1 周场景选择器的前提下，为 `tools/mock_upstream/server.py` 补充仅统计数据面的 `GET /_control/stats`（含 `entered_streams` 与按场景计数）以及 `delay_headers`、`role_then_stall`、`slow_error_body`、`burst_stream`（显式写水位 + `drain()` 后进度计数）和 `delayed_103`，并补齐自测；实现 `tests/e2e/test_lifecycle_backpressure.py`，覆盖管理路由与准入绕过、四类超时（含部分 `HEAD` 408、`delayed_103`/`slow_error_body` 504、流空闲、下游写及写期间空闲暂停分离）、带同步门闩的首字前与 `role` 后断连、路径 A/B 管线化字节及非空转 CPU 检查、确定性慢消费背压停顿与恢复、低速率 RPM 与在途拒回不扣令牌验证，以及预热静默 >=40 次全类别故障风暴的 FD/会话/在途基线回归闸门，并在 `CMakeLists.txt` 注册为 CTest。
- [x] **T2.2 — `AdmissionController`、`GatewayStats`、CLI 配置与生命周期卫兵单元测试**：在 `include/fluxgate/config.hpp` 与 `src/config.cpp` 中实现第 2 周 CLI 参数（`non_negative_integer()`、时长上限、全参解析后交叉校验）；实现带可注入纳秒时钟、防溢出 `60e9` 整数缩放补给与 `Retry-After`、带标签匿名键、O(1) 有界 LRU `rpm_buckets_`、独立 `active_in_flight_by_key_` 与 RAII `InFlightGuard` 的 `AdmissionController`（`include/fluxgate/admission.hpp`、`src/admission.cpp`）；实现 `GatewayStats` 与跨平台 `open_fds` 读取（`include/fluxgate/stats.hpp`、`src/stats.cpp`）及可复用的定时器阶段代际卫兵与可注入解析器接口。在 `tests/config_test.cpp`、`tests/admission_test.cpp` 与 `tests/lifecycle_test.cpp` 中补齐确定性零 `sleep` 单元测试（覆盖跨状态与 `Streaming` 同状态下真实派发 `!ec` 陈旧定时器回调 + 正向对照、延迟 DNS 解析按时回 504 与迟到结果丢弃、以及排队 I/O 与超时竞态）。
- [ ] **T2.3 — `Session` 与 `Server` 生命周期加固集成**：在 `Session` 与 `Server`（`include/fluxgate/session.hpp`、`src/session.cpp`、`include/fluxgate/server.hpp`、`src/server.cpp`）中接入 `Admitting`、`GET /stats` 与管理端点归类、排他性 `response_claimed_` 单一响应写者、`TimerPhase` + `timer_generation_` 累计/空闲/写超时、读头阶段逐跳一致的 `AdmissionKey` 提取、覆盖全部上游等待期且安全退场的非阻塞 1 字节 `MSG_PEEK` 断连探测，以及幂等单次释放的 `close_once()`。
- [ ] **T2.4 — 全量验证、跨提供商独立审查与里程碑封版**：运行 `./scripts/check.sh`（格式 + Debug + ASan/UBSan + 第 1/2 周全部 CTest 套件），对第 2 周 diff 发起全新跨提供商独立审查（`xhigh` 推理强度），解决全部阻塞项并同步更新双语文档与勾选清单（`README*.md`、`tasks*.md`）。
