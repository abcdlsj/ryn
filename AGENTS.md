# AGENTS.md — `ryn` Engineering Discipline

Read `DESIGN.md` before changing public APIs, wire schemas, or adapter contracts.

## Core Principles
1. **Zero Heavy Dependencies in Core**: The root `ryn` Go module and `adapter/*` packages must stay stdlib-first and zero-heavy-dependency (no OTel SDK, no web frameworks, no database engines in core).
2. **Honest Capabilities, Never Silent Drop**: Every adapter declares its exact `Capabilities`. If a caller requests an option or operation an adapter cannot honor (e.g., `Compact` on `agy`, `Steer` on generic `acp`, unsupported `Effort`), refuse explicitly with a stable `ErrorCode` — never silently ignore it.
3. **Redaction by Default**: Never include API keys, bearer tokens, raw credentials, or unredacted secrets in errors, logs, metrics labels, or Flight Recorder output. Follow `DESIGN.md` Section 7.4 strictly.
4. **Process & Wrapper Hygiene**:
   - First-class `CommandPrefix` support (e.g., `["ak", "bili-codex"]`).
   - Always spawn subprocesses in their own process group (`Setpgid: true` on Unix) and clean up the entire group on close/abort to prevent zombies.
   - Sanitize polluting env vars (`TERM=dumb`, strip `CLAUDECODE`, `CODEX_SANDBOX`, etc. per adapter).
   - Validate `WorkDir` exists and is a directory before `exec`.
5. **Schema-First Wire Contract**: `protocol/schema.json` is the single source of truth for `ryn serve --stdio` and all thin multi-language clients (`sdk/ts`, `sdk/python`, `sdk/rust`).

## Verification Gate (Required Before Commit / Review)
```bash
gofmt -l .
go vet ./...
go test -race ./...
```
Every adapter and core package must have deterministic unit tests that run **offline with zero LLM calls** (using scripted fake subprocesses or Flight Recorder replay fixtures).

## Collaboration & Release Rules
- Use repository git author defaults; do not override with agent-local emails.
- Small, focused commits with conventional commit messages (`feat(...)`, `fix(...)`, `test(...)`, `docs(...)`).
- Never self-tag or publish releases. Releases go through `Ship` after review and owner sign-off.
