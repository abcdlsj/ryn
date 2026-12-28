# `ryn` — Design Document

> **Goal**: Provide one minimal, honest, observable SDK for driving local Agent CLIs (`pi`, `claude`, `codex`, `agy`, and generic `acp`) from **Go, TypeScript, Python, and Rust** — deleting repeated harness logic without becoming a heavy agent framework.

---

## 1. Scope & Non-Goals

### In Scope
- Unified session/turn lifecycle over local Agent CLI subprocesses (`Open`, `RunTurn`, `Steer`, `Deliver`, `Abort`, `Compact`, `Reset`, `Close`, `GracefulClose`).
- First-class support for command wrapper prefixes (e.g., `["ak", "bili-codex"]`).
- Honest `Capabilities` declaration and **refuse-on-open** validation (never silently drop unsupported options).
- Opt-in governance layers: host config isolation (`isolation`), persistent session store with fingerprint validation (`session`), and runtime guardrails (tool-call budgets, context usage thresholds).
- First-class observability: trace-attributed structured events, `Observer`/`Hook` interface (OTel/Prometheus/slog bridgeable), Flight Recorder (`.jsonl`) + offline replay, turn/session metrics snapshots, and redaction by default.
- Built-in `testing` package (Scripted Fake Runtime + Replay Harness) for zero-LLM-cost downstream tests.
- Schema-first stdio JSON-RPC 2.0 server (`ryn serve --stdio`) + thin clients for TypeScript, Python, and Rust.
- Thin diagnostic CLI (`ryn probe`, `ryn run`, `ryn inspect`).

### Explicit Non-Goals
- **No account login / billing / quota management**: credential routing belongs to wrappers like `ak`.
- **No agent orchestration / memory / prompt template framework**: `ryn` drives a single CLI session cleanly; multi-agent orchestration stays in upper layers (Sumi, Warren, etc.).
- **No heavy runtime dependencies in core**: core Go packages use the Go standard library only.

---

## 2. Architecture Overview

**Single Go Core + Schema-First Stdio Sidecar + Thin Multi-Language Clients** (Playwright / LSP model):

```text
                ┌─── Go (Sumi / Warren / ak) ──▶ import "github.com/abcdlsj/ryn" (in-process)
                │
  ryn Core ─────┼─── TypeScript SDK (~250 LoC) ──┐
  (Go library   ├─── Python SDK     (~250 LoC) ──┼──▶ spawn `ryn serve --stdio`
   & binary)    ├─── Rust crate     (~300 LoC) ──┘    (JSON-RPC 2.0 over JSONL)
                │
                └─── Diagnostic CLI ────────────▶ `ryn probe` | `ryn run --record` | `ryn inspect`
```

Why this architecture:
1. **Single source of truth**: All 4+1 CLI protocol quirks, isolation rules, and process cleanup live in one Go codebase; fixing a CLI protocol break fixes all 4 languages immediately.
2. **Zero overhead for Go**: Sumi, Warren, and `ak` import `github.com/abcdlsj/ryn` directly in-process.
3. **Zero FFI build matrix**: Subprocess execution is already I/O- and LLM-bound; stdio JSON-RPC avoids cgo/PyO3/NAPI cross-compilation pain while keeping TS/Python/Rust clients under ~300 LoC each.

---

## 3. Repository Layout

```text
ryn/
├── DESIGN.md
├── AGENTS.md
├── README.md
├── go.mod
├── ryn.go                  # Public entrypoints: Open, Probe, Config, Session interface
├── types.go                # Provider, Turn, TurnResult, Event, Usage, ControlResult, Capabilities
├── errors.go               # Structured Error type + stable ErrorCode constants
├── observer.go             # Observer / Hook interfaces, MetricsSnapshot, Redaction helpers
├── guardrails.go           # Opt-in tool budget & context threshold hooks
├── recorder/               # Flight Recorder (.jsonl writer/reader + credential/body redaction)
├── isolation/              # Opt-in host config isolation per provider (pi/claude/codex/agy)
├── session/                # Opt-in file-backed SessionStore + fingerprint validation
├── proc/                   # Subprocess hygiene (CommandPrefix, Setpgid, env sanitize, WorkDir check)
├── adapter/
│   ├── registry.go         # Adapter factory registration & capability lookup
│   ├── pi/                 # pi --mode rpc (JSONL)
│   ├── claude/             # claude -p --input/output-format stream-json + control_request
│   ├── codex/              # codex app-server --stdio (JSON-RPC 2.0)
│   ├── agy/                # agy acp (+ _meta.antigravity)
│   └── acp/                # Generic ACP fallback
├── server/                 # JSON-RPC 2.0 over stdio (`ryn serve --stdio`)
├── protocol/
│   └── schema.json         # Single source of truth for wire requests, responses, events, errors
├── testing/                # Scripted Fake Runtime + Flight Recorder Replay Harness
├── cmd/ryn/                # Thin CLI: serve, probe, run, inspect
└── sdk/                    # Phase 2 thin clients
    ├── ts/
    ├── python/
    └── rust/
```

---

## 4. Layer 1: Core Go API

### 4.1 Providers & Capabilities

```go
type Provider string

const (
    ProviderPi     Provider = "pi"
    ProviderClaude Provider = "claude"
    ProviderCodex  Provider = "codex"
    ProviderAgy    Provider = "agy"
    ProviderACP    Provider = "acp"
)

type Capabilities struct {
    SystemPromptMode SystemPromptMode // "replace" | "append" | "inline_first_turn"
    Resume           bool
    Steer            bool
    Abort            bool
    Compact          bool
    TokenUsage       bool
    ModelStrictCheck bool
    Effort           bool
    Isolation        bool
}
```

**Refuse-on-Open Rule**:
- `Open(ctx, cfg)` validates `cfg` against the target adapter's `Capabilities` **before** spawning any subprocess.
- If `cfg.Effort != ""` and `!caps.Effort`, or `cfg.Isolation.Mode == IsolationIsolated` and `!caps.Isolation`, `Open` immediately returns `*ryn.Error{Code: ErrUnsupportedCapability, ...}`.
- Likewise, calling `sess.Steer(...)` or `sess.Compact(...)` on an adapter where the capability is false returns `ControlResult{Status: ControlRejected, Reason: ...}` and/or `ErrUnsupportedCapability` — never a silent no-op.

### 4.2 Opening & Driving a Session

```go
type Config struct {
    Provider      Provider
    Command       []string         // Optional full command or wrapper prefix, e.g. ["ak", "bili-codex"]
    WorkDir       string           // Required; validated to exist as a directory before spawn
    Model         string           // Optional; strict-checked where supported
    Effort        string           // Optional: low | medium | high | xhigh (adapter-validated)
    Env           map[string]string

    // Opt-in Layer 2 policies (zero value = minimal defaults)
    Isolation     IsolationConfig  // Default: InheritHost
    SessionStore  SessionStore     // Default: in-memory; optional file store + fingerprint
    SessionKey    string           // Optional key in SessionStore for cross-process resume
    Guardrails    GuardrailsConfig // Optional: MaxToolCallsPerTurn, ContextWarnRatio, etc.

    // Opt-in Observability
    Observer      Observer         // Optional hook for OTel / Prometheus / slog
    Recorder      Recorder         // Optional Flight Recorder (.jsonl)
    RawFrameSink  func(RawFrame)   // Optional low-level wire frame tap
}

type Session interface {
    ID() string
    Provider() Provider
    Capabilities() Capabilities

    RunTurn(ctx context.Context, turn Turn) (*TurnResult, error)

    // Control primitives (never swallow errors; return explicit status)
    Steer(ctx context.Context, text string) (ControlResult, error)
    Deliver(ctx context.Context, text string) (ControlResult, error) // Steer if supported & active, else queue
    Abort(ctx context.Context) (ControlResult, error)
    Compact(ctx context.Context) (ControlResult, error)
    Reset(ctx context.Context) error

    Metrics() SessionMetrics
    GracefulClose(ctx context.Context) error
    Close() error
}
```

### 4.3 Turn & Unified Event Stream

```go
type Turn struct {
    SystemPrompt string
    Prompt       string
    OnEvent      func(Event) // Invoked synchronously in monotonic seq order
}

type EventType string

const (
    EventTurnStarted    EventType = "turn_started"
    EventTextDelta      EventType = "text_delta"
    EventReasoningDelta EventType = "reasoning_delta"
    EventToolStarted    EventType = "tool_started"
    EventToolUpdated    EventType = "tool_updated"
    EventToolEnded      EventType = "tool_ended"
    EventUsage          EventType = "usage"
    EventGuardrail      EventType = "guardrail"
    EventTurnCompleted  EventType = "turn_completed"
    EventError          EventType = "error"
)

type Event struct {
    Seq        uint64        `json:"seq"`
    Timestamp  time.Time     `json:"ts"`
    Type       EventType     `json:"type"`
    SessionID  string        `json:"session_id"`
    TurnID     string        `json:"turn_id"`
    Provider   Provider      `json:"provider"`
    Model      string        `json:"model,omitempty"`

    // Type-specific fields (flat, omitempty, schema-friendly)
    Text       string        `json:"text,omitempty"`
    ToolCallID string        `json:"tool_call_id,omitempty"`
    ToolName   string        `json:"tool_name,omitempty"`
    ToolInput  string        `json:"tool_input,omitempty"`  // Summary/redacted preview
    ToolError  string        `json:"tool_error,omitempty"`
    DurationMs int64         `json:"duration_ms,omitempty"`
    Usage      *Usage        `json:"usage,omitempty"`
    StopReason StopReason    `json:"stop_reason,omitempty"`
    ErrorCode  ErrorCode     `json:"error_code,omitempty"`
    Message    string        `json:"message,omitempty"`
}
```

### 4.4 Stable Error Codes

```go
type ErrorCode string

const (
    ErrInvalidConfig         ErrorCode = "invalid_config"
    ErrUnsupportedCapability ErrorCode = "unsupported_capability"
    ErrBinaryNotFound        ErrorCode = "binary_not_found"
    ErrWorkDirInvalid        ErrorCode = "workdir_invalid"
    ErrProcessStartFailed    ErrorCode = "process_start_failed"
    ErrProcessExited         ErrorCode = "process_exited"
    ErrProtocolError         ErrorCode = "protocol_error"
    ErrModelMismatch         ErrorCode = "model_mismatch"
    ErrResumeFailed          ErrorCode = "resume_failed"
    ErrTurnActive            ErrorCode = "turn_active"
    ErrNoActiveTurn          ErrorCode = "no_active_turn"
    ErrBudgetExceeded        ErrorCode = "budget_exceeded"
    ErrAborted               ErrorCode = "aborted"
    ErrTimeout               ErrorCode = "timeout"
    ErrAuthOrUpstream        ErrorCode = "auth_or_upstream"
)
```

### 4.5 Sessionless Probe

```go
type ProbeResult struct {
    Provider     Provider     `json:"provider"`
    Installed    bool         `json:"installed"`
    ResolvedPath string       `json:"resolved_path,omitempty"`
    Version      string       `json:"version,omitempty"`
    Capabilities Capabilities `json:"capabilities"`
    Error        string       `json:"error,omitempty"`
}

func Probe(ctx context.Context, provider Provider, commandPrefix ...string) ProbeResult
func ProbeAll(ctx context.Context) []ProbeResult
```

---

## 5. Layer 2: Opt-In Governance

1. **Isolation (`isolation/`)**:
   - `InheritHost` (default): minimal friction for local scripts/tools.
   - `Isolated(baseDir)`: creates provider-specific isolated state directories and strips host MCPs, hooks, skills, auto-memory, and `CLAUDE.md` / `config.toml` noise.
     - `pi`: `PI_CODING_AGENT_DIR` + `--no-mcp` / `--no-skills` flags.
     - `claude`: `CLAUDE_CONFIG_DIR` + `--setting-sources ""` + disable host `CLAUDE.md`.
     - `codex`: `CODEX_HOME` + allowlist-filtered `config.toml` + clear `CODEX_SANDBOX`.
     - `agy`: `--gemini-dir` + custom `--agent` tool allowlist.
2. **SessionStore (`session/`)**:
   - Default: in-memory.
   - Optional: JSON file store keyed by `SessionKey`, storing `{provider_session_id, fingerprint, updated_at}`.
   - Fingerprint hashes `{provider, command_prefix, model, effort, workdir, isolation_mode, system_prompt_hash}`.
   - On mismatch: invalidate stored session and start clean; on resume error from CLI: emit observable event and fall back to fresh session (configurable strict vs fallback).
3. **Guardrails (`guardrails.go`)**:
   - `MaxToolCallsPerTurn`: aborts turn with `ErrBudgetExceeded` and emits `EventGuardrail` when exceeded.
   - `ContextUsageWarnRatio` / `ContextUsageRecycleRatio`: emits `EventGuardrail` so upper layers decide whether to `Compact` or recycle.

---

## 6. Layer 3: 4+1 Native Adapters

All 4 native adapters draw directly from battle-tested implementations in `~/Workspace/gh/abcdlsj/sumi/internal/driver/{pi,claude,codex,agy,acp}` and `sumi`'s isolation helpers, refactored to have **zero Sumi domain coupling**.

| Capability | `pi` | `claude` | `codex` | `agy` | `acp` (generic) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Wire Protocol** | `pi --mode rpc` (JSONL) | `claude -p stream-json` + `control_request` | `codex app-server --stdio` (JSON-RPC 2.0) | `agy acp` (ACP + `_meta.antigravity`) | Standard ACP stdio |
| **Wrapper Prefix (`ak`)** | Yes | Yes | Yes | Yes | Depends on command |
| **System Prompt** | `replace` (`--system-prompt`) | `replace` (`--system-prompt-file`) | `replace` (`developerInstructions`) | `append` (`_meta`) | `inline_first_turn` |
| **Cross-Process Resume** | Yes (`--session <jsonl>`, 30MB rotate) | Yes (`--resume <id>`) | Yes (`thread/resume`) | Yes (`session/resume`, fallback `load`) | Best-effort (`session/load`) |
| **In-Flight Steer** | Yes (`steer` RPC) | Yes (stdin user frame) | Yes (`turn/steer` + `expectedTurnId`) | Yes (concurrent `session/prompt`) | No |
| **Abort / Interrupt** | Yes (`abort`) | Yes (`interrupt` control) | Yes (`turn/interrupt`) | Yes (`session/cancel`) | Yes (`session/cancel`) |
| **Manual Compact** | Yes (`compact` RPC) | Yes (`/compact`) | Yes (`thread/compact/start`, wait for matching `turn/completed`) | No (env auto-compact only) | No |
| **Token Usage** | Yes (`get_session_stats`) | Yes (`get_context_usage`) | Yes (`thread/tokenUsage/updated`) | Yes (`usage_update`) | No |
| **Model / Effort Check** | Strict (`get_state`) | Flag/env | Strict (`thread/turn` + `config.toml`) | Strict (`set_config_option`) | No |
| **Host Isolation** | Yes | Yes | Yes | Yes | No |

---

## 7. First-Class Observability (5 Layers, All Opt-In)

1. **Trace-Attributed Events & `Observer` Interface (`observer.go`)**:
   - Every event carries `session_id`, `turn_id`, `tool_call_id`, monotonic `seq`, `ts`, `duration_ms`, `provider`, `model`, `stop_reason`, `error_code`.
   - `Observer` interface (`OnSessionOpen`, `OnSessionClose`, `OnTurnStart`, `OnEvent`, `OnTurnEnd`) lets callers bridge to **OpenTelemetry**, **Prometheus**, or `log/slog` in ~10 lines with zero core deps.
2. **Flight Recorder & Offline Replay (`recorder/`, `testing/`)**:
   - Opt-in `.jsonl` recorder captures bidirectional raw wire frames (`dir: "in" | "out" | "stderr"`), normalized `Event`s, and session metadata.
   - Any production failure can be replayed offline in `testing/replay` to reproduce parser/state-machine bugs at **$0 LLM cost**.
3. **Metrics Snapshot (`SessionMetrics` & `TurnMetrics`)**:
   - Codex reports cumulative usage for the active turn. Count each request once, split cached input out of input, and keep reasoning within output. The latest request supplies `context_tokens` and the context ratio independently of the turn total.
   - Tracks TTFT (`ttft_ms`), total duration, token breakdown (`input`, `cached_input`, `output`, `reasoning`, `context_window`, `context_ratio`), tool call count & per-tool latency, steer/abort/compact/retry counts, and error code counts.
4. **Redaction by Default**:
   - Errors, logs, and metrics labels **never** include secrets, tokens, prompt text, or raw tool output.
   - Flight Recorder always scrubs credential patterns (Bearer tokens, `sk-*`, `*_API_KEY`, `*_TOKEN`, auth headers) and supports `RedactPayloads: true` (records structure & byte lengths only).
5. **Diagnostic CLI (`cmd/ryn`)**:
   - `ryn probe [--json]`: checks installed CLIs, paths, versions, and capabilities.
   - `ryn run --provider codex [--cmd "ak bili-codex"] [--record run.jsonl] [--json] "<prompt>"`: runs a turn with live terminal status or JSONL event stream.
   - `ryn inspect run.jsonl`: prints timeline, TTFT, token breakdown, tool latency table, and error summary from a Flight Recorder file.

---

## 8. Cross-Language Wire Protocol (`ryn serve --stdio`)

Newline-delimited **JSON-RPC 2.0** over `stdin`/`stdout` (logs/diagnostics strictly on `stderr`), defined in `protocol/schema.json`.

### 8 Methods + 1 Notification
- `probe` -> `ProbeResult[]`
- `session.open` -> `{session_id, capabilities}`
- `turn.start` -> `{turn_id}` (followed by `event` notifications until `turn_completed` or `error`)
- `turn.steer` -> `ControlResult`
- `turn.deliver` -> `ControlResult`
- `turn.abort` -> `ControlResult`
- `session.compact` -> `ControlResult`
- `session.reset` -> `{ok: true}`
- `session.close` -> `{metrics}`
- Notification: `event` -> `Event`

### Thin Client Conventions (Phase 2: `sdk/ts`, `sdk/python`, `sdk/rust`)
- Idiomatic streaming per language: TS `AsyncIterable<Event>`, Python `async for event in ...`, Rust `tokio::Stream<Item = Event>`.
- Binary discovery order: `RYN_BIN` env -> `ryn` on `PATH` -> cached GitHub Release binary at `~/.cache/ryn/<version>/ryn`.
- Shared cross-language conformance test suite driven by `ryn serve --stdio --fake`.

---

## 9. Phased Roadmap

### Phase 1 — Go Core, 4+1 Adapters, Observability & CLI
- **M1 (Foundation)**: Core types, errors, capabilities, `proc/` hygiene, `observer.go`, `guardrails.go`, `recorder/` (with redaction), `testing/` Scripted Fake Runtime + Replay Harness.
- **M2 (Governance & Storage)**: `isolation/` (4 providers) + `session/` file store with fingerprint validation.
- **M3 (4+1 Native Adapters)**: `adapter/pi`, `adapter/claude`, `adapter/codex`, `adapter/agy`, `adapter/acp`, each with offline fake-subprocess & replay unit tests.
- **M4 (Protocol & CLI)**: `protocol/schema.json`, `server/` (`ryn serve --stdio`), `cmd/ryn` (`probe`, `run`, `inspect`).
- **M5 (Production Validation)**: Migrate `~/Workspace/gh/abcdlsj/sumi` from `internal/driver/*` to `github.com/abcdlsj/ryn` and verify end-to-end.

### Phase 2 — Cross-Language Thin Clients
- `sdk/ts` (TypeScript / Node / Bun)
- `sdk/python` (asyncio + typing)
- `sdk/rust` (tokio + serde)
- Shared conformance test suite across all 4 languages + Homebrew/GitHub Release distribution via `Ship`.
