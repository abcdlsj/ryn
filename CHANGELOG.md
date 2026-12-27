# Changelog

All notable changes to `ryn` are documented in this file.

## v0.2.6 - 2026-12-27

Fixes two `codex` adapter lifecycle issues: turns no longer hang when Codex enters a multi-hour retry backoff on terminal auth/quota errors (`401`/`402`/`403` or long `Retry-After`), and `Compact` now waits for the compaction turn to finish before accepting new input.

### Fixed
- **Codex retry backoff & error details (`adapter/codex`, `adapter`)**: Parse `additionalDetails` and structured `codexErrorInfo` on `error` and `turn/completed` notifications. When Codex reports `willRetry: true` for a non-retryable upstream failure (HTTP `400`/`401`/`402`/`403`/`404`/`422`, quota/spend/usage-limit/auth/policy errors), immediately interrupt the turn and surface the underlying upstream error as `StopReasonError` instead of waiting on Codex's retry timer. Also cap silent retry wait time (`2m`) on retryable errors such as `429`/`503` with multi-hour `Retry-After` headers.
- **Codex compaction turn queuing (`adapter/codex`)**: Hold the session lock in `Compact` until the standalone compaction turn completes so subsequent `RunTurn`/`Deliver` calls queue cleanly instead of racing an active compaction.

## v0.2.5 - 2026-12-22

`Compact` on the `claude`, `codex`, and `pi` adapters now honors a caller deadline longer than the 60s default, so callers can compact a large context without it timing out.

### Changed
- **Compact timeout (`adapter.CompactContext`)**: When the context passed to `Compact` has a deadline, that deadline applies instead of the adapter's 60s default. Without one, the default is unchanged.

## v0.2.4 - 2026-12-22

The `claude` adapter keeps a turn open while Claude Code background tasks are still running, so the follow-up run Claude starts when a task finishes is part of the same turn instead of being dropped.

### Fixed
- **Background tasks (`adapter/claude`)**: Claude Code emits `result` and then, when a `run_in_background` Bash command, Monitor, or async subagent finishes, sends `task_notification` and starts a new run by itself. `RunTurn` used to return on the first `result`, so those runs had no reader and their output was lost. The adapter now tracks `background_tasks_changed` and, after a `result` with tasks pending, waits for the follow-up runs. It also waits 2s for a follow-up run when a notification arrived late in the run. Text and usage are summed across runs. The wait is capped at 30 minutes per turn so long-lived processes cannot pin it. `Steer` still works while waiting, and `Abort` ends a waiting turn with `aborted`.

## v0.2.3 - 2026-12-21

Treats agy's quota-exhausted reply as a turn error instead of a normal answer, so callers can pause and retry after the reset.

### Fixed
- **Agy quota exhaustion (`adapter/agy`)**: When the plan quota runs out, agy sends a bare `⚠ Individual quota reached. ... Resets in 2h18m55s.` chunk and ends with `stopReason=end_turn`. The adapter now reports it as `auth_or_upstream` with `StopReasonError` and keeps the reset hint in the message.

## v0.2.2 - 2026-12-17

Reports how much of a turn's cached input was written to the prompt cache, so callers can tell cache writes from much cheaper cache reads.

### Added
- **Cache write split (`Usage.CacheWriteInputTokens`)**: The `claude` adapter fills it from `cache_creation_input_tokens`. It is a subset of `CachedInputTokens`, which keeps its existing meaning; other adapters leave it at zero.

## v0.2.1 - 2026-12-17

Adds `Config.DisallowedTools` so callers can remove built-in provider tools (for example runtime-local schedulers) from a session, and hardens `agy` / ACP tool update and transient error handling.

### Added
- **Disallowed tools (`Config.DisallowedTools`, `Capabilities.DisallowedTools`)**: The `claude` adapter passes the list as `--disallowedTools`; other adapters refuse on open with `unsupported_capability` instead of ignoring it.

### Fixed
- **Agy / ACP (`adapter/agy`, `acp`, `adapter`)**: Handle array `tool_call_update` content and classify transient timeout/EPIPE errors as retryable upstream failures.

## v0.2.0 - 2026-12-12

Adds a reusable, pure-Go-stdlib `acp` package (`github.com/abcdlsj/ryn/acp`) providing low-level Agent Client Protocol (ACP v1) JSON-RPC 2.0 transport, protocol types, login-shell sentinel process launching, and an optional detachable Unix-socket process holder for daemon-restart survival.

### Added
- **Reusable ACP v1 client & transport package (`acp`)**:
  - `Conn` / `Request` / `Handler` / `NewResumedConn`: concurrency-safe JSON-RPC 2.0 newline-delimited stdio wire framing, request/response correlation, inbound permission/tool request handling, and auth-required error helpers (`IsAuthRequired`).
  - Standard ACP v1 protocol types (`Initialize*`, `NewSession*`, `LoadSession*`, `ResumeSession*`, `Prompt*`, `SessionUpdate`, `ToolCallUpdate`, `Permission*`, `ConfigOption`, `ModeState`, `Terminal*`).
  - `Process` / `Start` / `LookPathInShell`: direct and login-shell sentinel subprocess launching (isolating JSON-RPC stdout/stdin from shell startup noise via sentinel markers and fd-3 redirection).
  - `Hold` / `StartHold` / `SpawnHold` / `ServeHold` / `Attach`: optional detachable Unix-socket process holder so long-lived daemons can restart without terminating running ACP agent subprocesses.

## v0.1.3 - 2026-12-11

Surfaces `agy acp` synthetic executor errors as structured turn failures instead of silent `end_turn` completions, and expands upstream network error classification for Go `net/http` TLS/EOF/DNS failures.

### Fixed
- **Agy ACP executor error detection (`adapter/agy`)**: Detect terminal `⚠ agent executor error:` and `⚠ failed to construct executor:` chunks emitted before `stopReason: "end_turn"` (as well as unexpected non-`end_turn` stop reasons) and surface them as `StopReasonError` with `EventError` while avoiding false positives when normal output continues.
- **Upstream network error classification (`adapter`)**: Classify Go `net/http` TLS handshake timeouts, I/O timeouts, DNS lookup failures, broken pipe, and `: EOF` request errors as `ErrAuthOrUpstream`.

## v0.1.2 - 2026-12-07

Adds explicit per-session MCP servers, skill directory wiring, and host skill discovery with isolated provider configs, and aligns `pi` RPC settle lifecycles with improved socket error classification.

### Added
- **Explicit MCP servers & skill directories**: Added `MCPServers`, `SkillDirs`, and `DiscoverSkills` APIs with isolated provider wiring so callers can inject curated MCP servers and skill roots per session without leaking host configs.

### Fixed
- **Pi RPC settle lifecycle & socket errors (`adapter/pi`)**: Aligned `pi` RPC turn settle lifecycles and improved socket error classification for cleaner failure recovery.

## v0.1.1 - 2026-12-04

Fixes `pi` RPC subprocess recovery when an abort fails or a prompt turn terminates with an error.

### Fixed
- **Pi RPC subprocess recycling (`adapter/pi`)**: Terminate and recycle a stuck `pi --mode rpc` child process after a failed abort or prompt error so subsequent turns spawn a clean subprocess instead of hanging on a dead/wedged RPC session.

## v0.1.0 - 2026-12-03

Initial Phase 1 release of `ryn`, a minimal, observable Go SDK and stdio JSON-RPC server for driving local Agent CLIs (`codex`, `claude`, `pi`, `agy`, and generic `acp`) through one unified contract.

### Added
- **Core API & Runtime Foundation (M1)**: Unified `Open` / `Session` / `Turn` / `Event` contract, process-group lifecycle and env hygiene (`proc`), structured observability with trace IDs and redaction (`observability`), JSONL Flight Recorder (`recorder`), and an in-memory fake runtime for deterministic tests (`testing`).
- **Governance & Session Persistence (M2)**: Host configuration isolation (`isolation`) preventing unintended leakage of host MCPs, hooks, skills, or auto-memory, plus fingerprint-validated file session store (`session`) with resume fallback.
- **Native CLI Adapters (M3)**: Built-in adapters for `codex` (`app-server --stdio`), `claude` (`-p stream-json`), `pi` (`--mode rpc`), `agy` (`acp`), and generic `acp`, with one-import registration via `adapter/all`.
- **Wire Protocol & CLI (M4)**: Versioned JSON Schema definitions, `ryn serve --stdio` JSON-RPC 2.0 server (`server`), and the `ryn` CLI (`cmd/ryn`) supporting `probe`, `run`, `inspect`, and `serve`.
- **Parity & Hardening (M5)**: Real-CLI smoke fixes, adapter parity audit, and `-race` test hardening across all packages.
