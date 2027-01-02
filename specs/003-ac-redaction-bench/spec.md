# Spec 003: Cross-Event AC Redaction, Differential Verification & Benchmarks (Week 3)

**English** | [简体中文](spec.zh-CN.md)

**Milestone**: Week 3 (Capstone)  
**Goal**: Add deterministic cross-SSE-event Aho-Corasick fixed-dictionary text redaction on JSON-unescaped `choices[0].delta.content`, prove 100% equivalence between `fixed` and `state-aware` holdback against an independent full-text Python oracle under random fragmentation, and deliver a reproducible 4-group self-controlled benchmark report.

*(Scope honesty: Redaction strictly covers single `choices[0]`, plain-text `delta.content`, finite fixed keyword dictionaries, and exact UTF-8 byte-sequence matching. It is explicitly **not** general DLP, tool-call/function-call inspection, multimodal filtering, Unicode normalization/homoglyph defense, or arbitrary regex secret detection.)*

---

## 1. Scope

### In Scope (Week 3)
Builds directly on the completed Week 2 single-threaded `boost::asio::io_context` gateway (`Session::stream()`, `SseFramer`, `Config`, `GatewayStats`, `MockUpstreamServer`):

1. **CLI Flags, Safe Dictionary Loading & Startup Compilation (Backward-Compatible with Weeks 1–2)**:
   - Retain all Week 1 and Week 2 CLI flags unchanged (including Week 1's small `max_sse_event_bytes` behavior when `--redact-mode off`).
   - New Week 3 CLI flags (validated in `parse_cli()`, invalid/out-of-range exits with code `2`, all listed in `print_usage()`):
     - `--redact-mode <off|fixed|state-aware>` (default `off`).
     - `--redact-word <pattern>` (repeatable; adds one literal UTF-8 pattern; accepts literal values starting with `--`, e.g., `--redact-word --secret` or `--redact-word=--secret`).
     - `--redact-words-file <path>` (repeatable; streams UTF-8 text file line-by-line).
     - `--redact-replacement <text>` (default `"***"`; must be valid UTF-8, length `<= 256` bytes, no embedded NUL; empty string `""` allowed for deletion; accepts literal `--`-prefixed values; track explicit flag presence `redact_replacement_set` so `--redact-mode off --redact-replacement '***'` is rejected).
   - **File parsing & bounded dictionary validation (post-parse)**:
     - `--redact-words-file` parsing: strip optional UTF-8 BOM (`\xEF\xBB\xBF`) at byte 0 of the file only; accept `\r\n` and `\n` line terminators (including an unterminated final line); reject lone `\r` and embedded NUL (`'\0'`); ignore empty lines (`""`); preserve literal whitespace-only lines as valid non-empty patterns; no `#` comment syntax so `#`-prefixed patterns work literally.
     - Enforce limits **incrementally while reading** (never buffering an unbounded file or duplicate-heavy file): total file bytes read across `--redact-words-file` `<= 4 MiB`, each pattern non-empty, valid UTF-8, `<= 1024` bytes, no embedded NUL; deduplicate incrementally with deduplicated count `<= 4096` patterns and total deduplicated pattern bytes `<= 262,144` bytes (256 KiB).
     - Cross-flag validation: if `--redact-mode off` and any `--redact-word`, `--redact-words-file`, or explicit `--redact-replacement` is supplied -> exit code `2`; if `--redact-mode` is `fixed` or `state-aware` and total loaded patterns == 0 -> exit code `2`; unreadable `--redact-words-file` -> exit code `2`.
   - **Compact startup compilation & zero per-session dictionary copy**:
     - When `--redact-mode != off`, `Server` compiles an immutable `std::shared_ptr<const AcAutomaton>` **once at startup** using compact transition storage (e.g., sorted edge lists / flat adjacency arrays—NOT a dense `256`-way `uint32_t` table per node) so even the maximum 256 KiB total-pattern-bytes dictionary stays strictly bounded in compiled memory (`<= 262,145` trie nodes, `< 16 MiB` total).
     - `Session` MUST NOT copy raw pattern vectors per connection; it holds only `std::shared_ptr<const AcAutomaton>` (null when `--redact-mode off`). When `--redact-mode off`, `Session::stream()` uses the existing Week 1/2 pass-through path with zero JSON parsing.

2. **Exact Matching, `hold_depth[u]` Invariant & Bounded Streaming Redactor (`AcAutomaton` + `StreamRedactor`)**:
   - **Canonical matching semantics — Leftmost-Longest Non-Overlapping exact UTF-8 match**:
     - Scan concatenated plain text from `i = 0`; at the earliest index `i` where one or more patterns match, select the **longest** pattern `p` starting at `i`, emit `replacement`, and advance `i += len(p)`; otherwise emit the UTF-8 scalar at `i` and advance past it.
     - Both `--redact-mode fixed` and `--redact-mode state-aware` MUST produce **byte-for-byte identical final output** to this canonical semantics.
   - **Aho-Corasick `hold_depth[u]` recurrence (`state-aware`)**:
     - For every Trie node `u`, define `hold_depth[u]` as the length of the longest **proper prefix** of any dictionary pattern that is a suffix of the path from `root` to `u`:
       - If `u` has at least one genuine Trie child (`has_trie_child[u] == true`): `hold_depth[u] = depth[u]`.
       - Otherwise (`has_trie_child[u] == false`): `hold_depth[u] = hold_depth[fail[u]]`.
     - Qualified properties:
       - `0 <= hold_depth[u] <= max_pattern_len - 1` always.
       - Zero `state-aware` holdback occurs whenever **no extendable suffix remains** (`hold_depth[u] == 0`); an extendable non-matching prefix (e.g. `"a"` for `{"ab"}`) is held until a subsequent byte breaks the prefix.
       - Immediate leaf resolution occurs when the leaf match holds leftmost-longest precedence over all earlier unresolved starts (e.g., `{"ab", "abc", "bd"}` on `"abd"` emits `"***d"` because earlier `"ab"` beats leaf `"bd"`).
   - **Streaming start-position commitment frontier invariant (verified for both `fixed` and `state-aware`)**:
     - Define `hold_len = hold_depth[u]` (`state-aware`), `hold_len = min(pending.size(), max_pattern_len - 1)` (`fixed`), and `hold_len = 0` inside `StreamRedactor::flush()`.
     - Define the **start-position commitment frontier** `cut = pending.size() - hold_len`:
       - Resolve starts strictly `< cut` in canonical leftmost-longest order.
       - When the earliest unresolved start `s < cut` has a completed match, pick the longest match `[s, e)` starting at `s`, emit literal `pending[0 .. s)` then `replacement`, **consume `[0, e)` completely even when `e >= cut`**, discard overlapping candidates with `start < e`, and recompute/restore AC state over ONLY the remaining unconsumed tail `pending[e .. end)` (**never** scan `replacement` bytes!).
       - When no match starts before `cut`, emit the UTF-8-aligned safe literal prefix up to `cut`.
   - **Separate incomplete UTF-8 carry & bounded memory/candidate storage**:
     - Production JSON `delta.content` strings MUST individually be valid UTF-8. For byte-sliced feeds in unit tests, `StreamRedactor` maintains a separate **incomplete UTF-8 carry buffer (`<= 3` bytes)** before scanning complete UTF-8 scalars, rejecting invalid UTF-8 byte sequences or a non-empty trailing carry at normal `flush()` as a redaction error.
     - When emitting a literal prefix `pending[0 .. emit_len)` with `emit_len < pending.size()`, back `emit_len` up past any UTF-8 continuation bytes (`(byte & 0xC0) == 0x80`, at most 3 bytes) so every emitted slice is valid UTF-8. Consequently, the aligned literal tail in `pending` is strictly bounded by **`(max_pattern_len - 1) + 3` bytes** (plus `<= 3` bytes in the separate UTF-8 carry).
     - **Bounded candidate storage & incremental emission (no O(N*L) blowup / no full output buffering)**: Store at most **one** longest-match length per unresolved start position in `pending` (never materializing all overlapping match occurrences), and emit redacted output incrementally via a bounded pull interface (generating at most **one** outbound SSE frame at a time; never buffering all expanded replacement frames for a large event in memory).

3. **SSE Field Parsing, Application State Machine, Fail-Closed JSON & Outbound Size Bounds (`SseJsonRedactor`)**:
   Operates strictly on each complete event emitted by `SseFramer` when `--redact-mode != off`:
   - **WHATWG SSE field parsing**:
     - Strip one optional UTF-8 BOM (`\xEF\xBB\xBF`) at the very start of the SSE byte stream.
     - Comment lines (`:`) mixed with fields are ignored during payload assembly; pure comment-only blocks (zero fields) pass through verbatim without touching or flushing `StreamRedactor`.
     - Metadata-only blocks (`event:`, `id:`, `retry:` with zero `data:` lines) pass through verbatim without touching or flushing `StreamRedactor` (subject to the outbound size bound).
     - Colonless field names follow WHATWG SSE (empty value; bare `data` contributes an empty `data` line). Unknown field names are ignored.
     - Multiple `data:` lines strip at most one leading ASCII space (`0x20`) after `data:` and join with `'\n'` into `data_payload`.
     - Retain attached `event:`, `id:`, and `retry:` metadata on forwarded, rewritten, `[DONE]`, and split events (attaching metadata to the first emitted frame of a split; never silently dropping a held frame if it carries `event:`, `id:`, or `retry:`).
   - **Application-level SSE stream state machine (prevents premature-flush redaction bypass!)**:
     Track `RedactionStreamState`: `StreamingContent` -> `Finished` -> `UsageSeen` -> `DoneSeen` (every forbidden transition immediately aborts via `close_once(CloseReason::RedactionError)` **before** flushing any held bytes!):
     - **In `StreamingContent`**:
       - Valid single-choice `choices[0]` chunk (no `finish_reason`): feed `delta.content` (if non-empty string) to `StreamRedactor::feed()`; preserve `role` on first emitted chunk; suppress empty rewritten frame ONLY if `emitted` is empty AND the event has no `role`, no `usage`, and no SSE metadata (`event:`/`id:`/`retry:`).
       - Valid single-choice `choices[0]` chunk WITH non-null `finish_reason`:
         - If `delta.content` is non-empty, feed it to `StreamRedactor::feed()`; then call `StreamRedactor::flush()` **once**, emit ALL remaining safe content frames FIRST (with `finish_reason: null`, preserving `role` on the first content chunk if present), and **THEN** emit ONE terminal frame carrying `finish_reason` (with `delta: {}`, plus `usage` if present on that same event). Transition to `Finished` (or `UsageSeen` if `usage` was present on the finish frame).
       - Genuine usage-only event (`usage` is a non-null JSON object AND `choices` is absent or empty `[]`):
         - Call `StreamRedactor::flush()` **once**, emit any remaining safe content frames FIRST, then emit the usage event. Transition to `UsageSeen`.
       - Exact `[DONE]` event (`data_payload == "[DONE]"` after WHATWG single-space strip; extra whitespace fails JSON parse -> `RedactionError`):
         - Call `StreamRedactor::flush()` **once**, emit any remaining safe content frames FIRST, then emit `data: [DONE]\n\n` (preserving any `event:`/`id:`/`retry:` metadata). Transition to `DoneSeen`.
     - **In `Finished`**: allow ONLY comment/metadata-only blocks, at most one genuine usage-only event (`-> UsageSeen`), or exact `[DONE]` (`-> DoneSeen`). Any further `choices` content or duplicate `finish_reason` -> **fail closed (`RedactionError`)**.
     - **In `UsageSeen`**: allow ONLY comment/metadata-only blocks or exact `[DONE]` (`-> DoneSeen`). Any further content, `finish_reason`, or second `usage` -> **fail closed (`RedactionError`)**.
     - **In `DoneSeen`**: allow ONLY comment/metadata-only blocks (or clean HTTP EOF). Any further `data:` event (content, `usage`, duplicate `[DONE]`, malformed JSON) -> **fail closed (`RedactionError`)**.
   - **Strict fail-closed JSON & envelope validation (before any flush!)**:
     - Reject any raw NUL (`'\0'`) byte in `data_payload` **before** calling `nlohmann::json::parse()` (since `nlohmann::json` otherwise accepts `{}\0junk`).
     - Reject duplicate JSON object keys (using a SAX duplicate-key check during parse) so duplicate `choices` keys cannot smuggle content.
     - Preserve decoded `\u0000` NUL bytes via length-aware `std::string` / `std::string_view` (safely re-escaped by `dump()`), accept valid UTF-16 surrogate pairs (`\uD83D\uDE00`), and map all `nlohmann::json::exception` parse/dump errors (lone surrogates, numeric overflow `1e999`, invalid JSON) to `CloseReason::RedactionError`.
     - Reject non-object JSON, unknown/empty objects such as `{}` or `{"error":...}` (missing both valid `choices[0]` and genuine non-null object `usage`), non-array `choices`, `choices.size() > 1`, non-object `choices[0]`, inconsistent `choices[0].index` across events (must be non-negative integer; defaults to `0` if omitted and must remain constant once observed), non-object `choices[0].delta` (when present and non-null), non-string/non-null `delta.content`, non-string/non-null `delta.role`, and **any other non-null `delta` field** (`tool_calls`, `function_call`, `refusal`, `reasoning_content`, `audio`, etc.) -> immediate `CloseReason::RedactionError`!
     - Synthetic flush delta envelope: emit minimal `{"choices":[{"index":<cached_index>,"delta":{"content":"..."},"finish_reason":null}]}` plus whichever top-level `id`, `object`, `created`, `model` fields were cached from prior chunks (omitting any field never observed rather than fabricating values).
   - **Outbound event size bound (`<= max_sse_event_bytes` on EVERY serialized outbound event)**:
     - Enforce `serialized_bytes <= max_sse_event_bytes` on EVERY outbound SSE event (including `event:`/`id:`/`retry:` lines, `data: ` prefix, compact UTF-8 JSON with escapes, and `\n\n` terminator).
     - Pack emitted redacted text across as many bounded UTF-8-safe delta SSE frames as needed so each serialized frame fits `<= max_sse_event_bytes` (preserving `role` on the first split frame only; emitting `finish_reason`/`usage` on the separate terminal frame).
     - **Fail-closed on unsatisfiable bound**: If a mandatory non-splittable outbound event (such as canonical `data: [DONE]\n\n`, a terminal `finish_reason`/`usage` frame, retained metadata, or the minimal delta envelope plus **one** JSON-encoded UTF-8 codepoint) exceeds `max_sse_event_bytes`, abort immediately with **`CloseReason::EventOverflow`** (initiating no further writes and no `0\r\n\r\n`).
   - **HTTP completion vs `SseFramer::Complete` / `Incomplete` & per-frame write lifecycle**:
     - When `--redact-mode != off`, at HTTP completion first drain any exact-cap pending-CR `Event` returned by `framer.finish()` through `SseJsonRedactor`, then call `framer.finish()` again:
       - Only if `framer.finish()` returns **`SseFramer::Status::Complete`**: flush any remaining un-flushed `StreamRedactor` bytes (if still in `StreamingContent`), write each outbound frame, write `0\r\n\r\n`, and close with `NormalCompletion`.
       - If `framer.finish()` returns **`SseFramer::Status::Incomplete`** (unterminated trailing SSE bytes at EOF): abort immediately with **`CloseReason::RedactionError`** (discard held bytes, initiate NO `0\r\n\r\n`).
     - In `--redact-mode off`, preserve Week 1/2 `Incomplete` behavior verbatim.
     - Every outbound frame emitted by `SseJsonRedactor` (flushed chunks, split chunks, terminal frames, `[DONE]`) MUST execute through the existing serialized `start_write_timer() -> async_write -> finish_write(ec)` loop (keeping `stream_idle_timeout_ms` suspended during all writes and stopping immediately on write error/timeout/closure).
     - On ANY abnormal abort (`partial_message`, timeouts, `ClientDisconnected`, `EventOverflow`, `RedactionError`, `UpstreamError`): discard held bytes and initiate **no further** terminal writes (`0\r\n\r\n` or `[DONE]`); already-forwarded bytes/events cannot be retracted.

4. **`GatewayStats` & `GET /stats` Extension**:
   - Add `CloseReason::RedactionError` cleanly (before the sentinel or using an explicit `CloseReason::Count`, updating `close_reason_names` in `src/stats.cpp` and `GatewayStatsTest.ExactSchemaIncludesEveryCloseReasonAndExcludesSuccessfulAdmin` in `tests/lifecycle_test.cpp` to assert all 14 reasons with distinct counts).

5. **Mock Upstream Extensions & Independent Python Differential Suite**:
   - Extend `tools/mock_upstream/server.py` (preserving all existing Week 1 & Week 2 selectors):
     - **`custom_sse`**: supports caller-defined SSE frames (text or raw hex/base64 bytes for invalid UTF-8 / raw NUL injection), optional per-frame delivery barriers (controlled via `/_control/custom/ack` & `/_control/custom/status` with generation tracking, independent of content receipt!), random byte fragmentation, and optional abrupt mid-stream abort after frame `k`.
     - **`bench_stream`**: fixed-seed, fixed-length deterministic SSE workload (identical token sequence, dictionary patterns, event count, and pacing across clean and pattern-rich benchmark modes).
     - **Per-stream abort timestamps**: record monotonic abort timestamps keyed by caller-supplied `stream_id` (queryable via `/_control/stats` or `/_control/aborts`) so concurrent cancellation benchmarks never overwrite a single global timestamp.
   - Implement `tests/e2e/test_redaction_diff.py` (registered in `CMakeLists.txt` with explicit timeout and `$<TARGET_FILE:fluxgate>`) with:
     - An independent full-text Python leftmost-longest reference oracle (zero shared AC logic with C++) AND an independent WHATWG SSE wire parser (handling multi-line `data:`, comments, `event:`/`id:`/`retry:`).

6. **4-Group Self-Controlled Benchmark Suite & Report (`tools/bench/run_bench.py`, `docs/BENCHMARKS*.md`)**:
   - Reproducible stdlib-Python runner supporting `--fluxgate-bin`, `--output-json`, `--output-md`, and `--quick` (bounded smoke mode registered in CTest, validating correctness & output schema under Debug and ASan/UBSan with no latency thresholds).
   - Fixed deterministic controls across Groups 1–3: identical token sequence, dictionary, event count, send cadence, concurrency, warmup count (excluded from metrics), and both **clean** (no-match, long dictionary) and **pattern-rich** (cross-event matches) workloads, launching a **fresh FluxGate process per group** on the Release (`-O3`) build (with Group 4 running dedicated unthrottled slow-consumer and concurrent cancellation phases with 0 warmup so idle baseline `open_fds` and live RSS are measured before traffic, explicitly documented in the report):
     1. **Group 1 — Direct Client -> Mock**: baseline TTFT (request send start -> first SSE event with **non-empty decoded `delta.content`**), end-to-end latency, throughput, completion/failure rates (`failed / total_attempted`).
     2. **Group 2 — Client -> FluxGate (`--redact-mode off`) -> Mock**: pure proxy overhead.
     3. **Group 3A & 3B — Client -> FluxGate (`--redact-mode fixed` vs `--redact-mode state-aware`) -> Mock**: TTFT (nearest-rank P50/P95/P99) and end-to-end latency comparison on both clean and pattern-rich workloads.
     4. **Group 4 — Slow Consumers & Active Client Cancellations**: live FluxGate process RSS (sampled via platform-specific `ps -o rss=` on macOS / `/proc/<pid>/status` `VmRSS` & `VmHWM` on Linux—never `RUSAGE_CHILDREN`—labeled accurately with sampling cadence alongside configured buffer ceilings), idle baseline vs post-run `open_fds` (`GET /stats`), `peak_in_flight`, and per-stream cancellation teardown latency (P50/P95/P99 from client close to Mock per-stream abort timestamp).
   - Publish full Release (`-O3`) results, exact command, hardware/OS/compiler/commit SHA, sample counts, failure rates, and scope boundaries in `docs/BENCHMARKS.md` & `docs/BENCHMARKS.zh-CN.md`, and update `README.md` & `README.zh-CN.md`.

### Explicitly Out of Scope for Week 3
- General DLP, regex/entropy secret detection, Unicode NFKC/homoglyph defense, tool-call/refusal/reasoning/multi-choice (`n > 1`) redaction, multimodal inspection.
- Upstream TLS connection pool, generic silent `POST` retry, exact TPM accounting, dynamic TTFT routing, MCP dynamic control plane.
- LiteLLM benchmark comparisons or preset 5,000-concurrency vanity targets.

---

## 2. Acceptance Criteria (Week 3 Exit Gate)

1. **Deterministic C++ Unit Tests (GTest: `tests/config_test.cpp`, `tests/lifecycle_test.cpp`, `tests/ac_redactor_test.cpp`)**:
   - `ConfigTest`: validates `--redact-mode`, repeatable `--redact-word` & `--redact-words-file` (BOM, CRLF/LF, unterminated final line, `#`-prefixed literal lines, `--`-prefixed literal values, rejected lone `\r`/embedded NUL/oversized line/4 MiB file cap/256 KiB total pattern cap/4096 deduplicated cap), `--redact-replacement` (empty `""`, `--`-prefixed, invalid UTF-8, explicit default rejected when `--redact-mode off`), and `print_usage()`.
   - `GatewayStatsTest` (`tests/lifecycle_test.cpp`): updated exact-schema test asserting all 14 close reasons (including `redaction_error`) with distinct counts.
   - `AcRedactorTest`:
     - Canonical leftmost-longest cases: `{"ab"}` on `"a"` then `"x"` (holds `"a"` then emits `"ax"`); `{"ab","abc","bd"}` on `"abd"` -> `"***d"`; `{"ab","bc"}` on `"ab"` then `"c"` -> `"***c"`; `{"abcd","bc"}` on `"abc"` then `"e"` -> `"a***e"` and `"abcd"` -> `"***"`; `{"abc","abcd"}` on `"abcd"` -> `"***"` (immediately at `'d'` in `state-aware`) and `"abcx"` -> `"***x"`; `{"a","aa"}` on `"aaa"` -> `"******"`.
     - Identical output between `fixed` and `state-aware` across 1-byte, 2-byte, and random-byte splits on ASCII, 3-byte Chinese, 4-byte emoji, escaped `\u0000`, deletion (`""`), and expansion; separate incomplete UTF-8 carry handles split multi-byte scalars (`F0` of `😀` with `L=1`), rejects invalid/unfinished UTF-8 at `flush()`, and guarantees every emitted slice is valid UTF-8.
     - Adversarial boundedness: `{"a", "aa", ..., "a^256"}` + 256-byte replacement emits incrementally one bounded frame at a time without materializing full expanded output.
     - `SseJsonRedactor` unit tests: stream BOM, comment-only / metadata-only pass-through, colonless `data`, multi-line `data:`, metadata preservation on held/split/`[DONE]` frames, raw NUL (`{}\0junk`) rejection, duplicate JSON key rejection, lone surrogates & `1e999` rejection, valid `\uD83D\uDE00` & `\u0000` preservation, premature-flush bypasses (`{}`, `choices: []` without usage, `{"error":...}`, content after `finish_reason`/`usage`/`[DONE]`, duplicate terminals), combined `content` + `finish_reason` ordering (content FIRST, terminal frame SECOND), `choices[0].index` mismatch rejection, unsupported non-null `delta` fields (`tool_calls`, `refusal`, `reasoning_content`, `audio`) rejection, outbound size exact-fit / 1-byte-over / unsplittable emoji / `\u0001` escape / 14-byte `[DONE]` -> `EventOverflow`, and `SseFramer::Incomplete` -> `RedactionError`.

2. **Independent Python Differential & Adversarial E2E Suite (`tests/e2e/test_redaction_diff.py`, registered in CTest)**:
   - **Randomized differential fuzzing**: >= 100 deterministic seeded cases (printing reproduction seed on failure) mixing overlapping patterns, Chinese/emoji UTF-8, `\uXXXX` escapes, surrogate pairs, `\u0000`, deletion `""`, expansion, multi-line `data:`, `event:`/`id:`/`retry:`, interleaved `:comments`, `role`/`finish_reason`/`usage`/`[DONE]`, and random TCP/SSE fragmentation. Independently parses wire SSE events and asserts UTF-8 validity, `len(wire_event) <= max_sse_event_bytes`, terminal ordering/counts, raw HTTP `0\r\n\r\n` completion, and **100% exact text equality** among Python full-text oracle, `--redact-mode fixed`, and `--redact-mode state-aware`.
   - **Barrier-synchronized holdback contrast (`custom_sse`)**: With a 16-byte pattern (`"0123456789abcdef"`), 2-byte clean tokens (`"zz"`), and a `:sync\n\n` comment marker after 7 tokens (14 cumulative bytes): `state-aware` releases event #1 immediately before event #2 is released; `fixed` delivers `:sync` with 0 content bytes received, then releases **1** byte (`"z"`) upon the 8th 2-byte event (16 cumulative bytes).
   - **Fail-closed safety proofs**:
     - `custom_sse` sends safe marker `"ok-"` then `"pass"` (dictionary `{"password"}`) then aborts TCP mid-chunk -> client receives `"ok-"`, NEVER receives `"pass"`, observes raw HTTP truncation (no `0\r\n\r\n`, no `[DONE]`).
     - Malformed JSON, raw-NUL JSON, invalid UTF-8 bytes, duplicate JSON keys, `{}` premature-flush attempt, multi-choice, `delta.tool_calls`, `delta.refusal`, and trailing incomplete SSE (`SseFramer::Incomplete`) while `"pass"` is held -> client NEVER receives `"pass"`, no `[DONE]`, no `0\r\n\r\n`, `GET /stats` records `close_reasons.redaction_error` delta == 1.
     - Unsatisfiable `max_sse_event_bytes` (e.g., 47 bytes with `a -> 😀`) -> fails closed with `close_reasons.event_overflow` delta == 1.
   - **Redaction-enabled slow-reader, cancellation & write-timeout tests**: Stall midway through replacement-expanded multi-frame output to verify backpressure, client disconnect abort, and `downstream_write_timeout_ms` + FD/in-flight recovery under active redaction.
   - **Flush ordering proof**: Held `"pas"` followed by (a) empty `finish_reason: "stop"` + `usage` + `[DONE]` AND (b) combined `content` + `finish_reason: "stop"` -> `"pas"` arrives strictly BEFORE the `finish_reason` frame, `usage`, and `[DONE]`.
   - **OpenAI Python SDK compatibility**: Official `openai.OpenAI` streaming client succeeds end-to-end through FluxGate with `--redact-mode state-aware` (skipped gracefully only if `openai` is unavailable, verified locally).

3. **Benchmark Smoke, Release Report & Verification Gate**:
   - `bench_smoke` (`tools/bench/run_bench.py --quick --fluxgate-bin $<TARGET_FILE:fluxgate>`) passes in CTest under both Debug and ASan/UBSan.
   - Full Release (`-O3`) 4-group benchmark run completed locally and documented in `docs/BENCHMARKS.md` & `docs/BENCHMARKS.zh-CN.md` with exact reproduction command, environment/compiler/commit SHA, buffer ceilings, sampled RSS cadence, sample counts, failure rates, and scope boundaries.
   - All existing Week 1 & Week 2 CTest entries remain 100% green without weakening; `./scripts/check.sh` (`clang-format` + `debug` + `asan` + `--no-tests=error`) and GitHub Actions CI pass with zero warnings.
