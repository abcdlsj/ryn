# ryn

A minimal, observable, cross-language SDK for driving local Agent CLIs (`pi`, `claude`, `codex`, `agy`, and generic `acp`) through one honest contract.

> **Go single core + stdio JSON-RPC 2.0 wire protocol + thin TypeScript / Python / Rust clients.**

## Why `ryn`?

Integrating multiple Agent CLIs in production means re-solving the same 7 layers of harness plumbing every time:
1. 4 incompatible stdio protocols (`pi --mode rpc`, `claude -p stream-json`, `codex app-server --stdio`, `agy acp`)
2. Wrapper prefixes (`ak <profile>`), process-group cleanup (`Setpgid`), and env hygiene
3. Host config isolation (preventing silent leakage of host MCPs, hooks, skills, or auto-memory)
4. System prompt injection & hot-reload differences
5. Session resume with fingerprint validation and automatic fallback
6. Runtime controls (`Steer`, `Deliver`, `Abort`, `Compact`) and guardrails (tool budgets, context usage)
7. Structured observability (trace IDs, token/latency metrics, Flight Recorder `.jsonl` replay, redaction by default)

`ryn` isolates all of that behind one tiny API — without turning into a bloated agent framework.

## Architecture

```text
                ┌─── Go (Sumi / Warren / ak) ──▶ import "github.com/abcdlsj/ryn" (in-process, zero overhead)
                │
  ryn Core ─────┼─── TypeScript SDK (~250 LoC) ──┐
  (Go library   ├─── Python SDK     (~250 LoC) ──┼──▶ spawn `ryn serve --stdio` (JSON-RPC 2.0 over JSONL)
   & binary)    ├─── Rust crate     (~300 LoC) ──┘
                │
                └─── CLI / Shell ───────────────▶ `ryn probe` / `ryn run --record run.jsonl` / `ryn inspect`
```

## Quickstart (Go)

```go
sess, err := ryn.Open(ctx, ryn.Config{
    Provider: ryn.ProviderCodex,            // pi | claude | codex | agy | acp
    Command:  []string{"ak", "bili-codex"}, // optional wrapper prefix
    WorkDir:  "/path/to/repo",
})
if err != nil {
    return err
}
defer sess.Close()

res, err := sess.RunTurn(ctx, ryn.Turn{
    SystemPrompt: "You are a careful engineer.",
    Prompt:       "Run the unit tests and summarize any failures.",
    OnEvent: func(e ryn.Event) {
        // Unified TextDelta / ToolStart / ToolEnd / Usage / TurnCompleted / Error
    },
})
```

## Design Document

See [DESIGN.md](DESIGN.md) for the full architecture, Go API, capability matrix, observability design, wire protocol, and phased roadmap.
