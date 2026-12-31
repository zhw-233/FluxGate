# FluxGate Agent Guide

FluxGate is a **C++20 LLM Streaming Gateway & Cross-Event Text Redaction** project (`Boost.Asio` + `Boost.Beast` + `nlohmann::json`).

## 1. Before Editing Any Code

1. Read `docs/DESIGN.md` for architecture, state machine invariants, and scope boundaries.
2. Read the active milestone spec under `specs/` (currently `specs/002-lifecycle-backpressure/spec.md` and `tasks.md`).
3. Keep changes proportional to the active task; do not invent speculative abstractions.
4. Keep bilingual documentation and task checklists in sync: whenever modifying `README.md`, `docs/DESIGN.md`, or `specs/*/spec.md|tasks.md`, update the paired `*.zh-CN.md` file in the same change, and mark finished tasks `[x]` in both `tasks.md` and `tasks.zh-CN.md`.

## 2. Hard Scope Fence (Do Not Re-Introduce Cut Features)

Unless the user explicitly updates `docs/DESIGN.md`, **never** add:
- Upstream TLS connection pooling (use per-request upstream connections).
- Automatic silent retries on non-idempotent `POST` requests after upstream acceptance.
- Exact per-chunk real-time TPM accounting.
- Dynamic TTFT-quantile routing weights.
- MCP hot-reload / dynamic control-plane mutation.
- LiteLLM benchmark comparisons or preset 5,000-concurrency claims.

## 3. Three Engineering Iron Rules

1. **State machine & ownership first**: Every async operation must fit the documented `Session` state machine, single-cleanup invariant, and explicit object lifetime rules. Never issue concurrent `async_write` on the same Beast stream, never bind multiple concurrent operations to a single `asio::cancellation_signal`, and guard timer completions with explicit state + generation checks.
2. **Independent tests first**: Write failing counterexamples and independent tests (Python Mock upstream / differential oracle) before or alongside implementation. Never share core parsing or matching logic between C++ implementation and Python reference tests.
3. **Evidence over adjectives**: Never claim performance, boundedness, or safety without reproducible commands, hard limits, and stated scope boundaries.

## 4. Bug-Fix Protocol (Reproduce -> Root Cause -> Regression Test)

- **Red-green regression first**: Reproduce every bug with a minimal failing test before fixing (never mask timing/protocol bugs with arbitrary `sleep`, loosened assertions, or swallowed errors), then verify both the new regression test and `./scripts/check.sh` pass.
- **Two-strike escalation**: If two fix attempts fail to resolve a bug, stop patching and hand only the raw symptoms, logs, and minimal reproducer (not unverified hypotheses) to the opposite provider for independent root-cause analysis.
- **Fresh re-review on high-risk fixes**: For bugs touching state machine, lifetime/memory safety, or HTTP/SSE framing, run a fresh cross-provider review on the fix diff and reproducer.

## 5. Build, Code Quality & Verification Gates

- Standard: C++20, single-threaded `asio::io_context` baseline first.
- Warnings: Zero warnings under `-Wall -Wextra -Wpedantic -Wconversion -Werror` on project targets.
- Tests: Never weaken, skip, or delete tests to make a build pass.
- Required verification before reporting completion:
  ```bash
  ./scripts/check.sh
  ```
- Inspect actual `git status` and `git diff` plus real test output; never report unverified claims.

## 6. Git & Multi-Agent (T3 Code) Workflow Rules

- **Short-lived feature branches**: Keep `main` always buildable and green. Aside from initial baseline or trivial doc syncs, develop features and fixes on short-lived branches cut from `main` (e.g., `feat/w1-mock-and-e2e`, `fix/...`); never write feature code directly on `main`.
- **Merge gate & cleanup**: Before merging back into `main`, `./scripts/check.sh` must pass and (for milestones or high-risk changes) blocking findings from a cross-provider independent review must be resolved; never `git push` or merge into `main` without explicit user approval, and delete merged branches promptly.
- **Commit hygiene**: Keep commits focused with conventional prefixes (`feat:`, `fix:`, `test:`, `docs:`, `chore:`); never commit `build/` or local artifacts.
- **Spec commit before worktree**: Commit any new or updated `spec.md` before delegating with `isolation: "worktree"`.
- **Single writer**: Keep at most one writer in a shared workspace; use `isolation: "worktree"` for parallel writes.
- **Recommended model pairing (flexible by quota/speed)**: Prefer **Gemini** for specs, architecture/bilingual docs, spec-conformance reviews, and design walkthroughs; prefer **Codex (`gpt-6.3-astra`)** for low-level C++20/Asio/Beast/RFC implementation, raw protocol fault tests, and deep edge-case reviews. Always keep implementation and independent review on opposite providers.
- **Independent review**: For milestone or high-risk reviews, invoke a fresh cross-provider `delegate_task` with explicit model & reasoning effort (`reasoningEffort` for Codex, `thought_level` for Antigravity; default `high` for routine reviews, `xhigh` for milestone gates or core state-machine/concurrency changes). Read-only review tasks must leave `git status --porcelain` identical before and after review (no created, modified, or deleted files) and cite file/line/reproduction evidence.
