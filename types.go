package ryn

import "time"

// Provider identifies a supported Agent CLI backend.
type Provider string

const (
	ProviderPi     Provider = "pi"
	ProviderClaude Provider = "claude"
	ProviderCodex  Provider = "codex"
	ProviderAgy    Provider = "agy"
	ProviderACP    Provider = "acp"
)

// KnownProviders returns the built-in providers in deterministic order.
func KnownProviders() []Provider {
	return []Provider{
		ProviderPi,
		ProviderClaude,
		ProviderCodex,
		ProviderAgy,
		ProviderACP,
	}
}

// Valid reports whether p is a non-empty provider identifier.
func (p Provider) Valid() bool {
	return p != ""
}

// SystemPromptMode describes how an adapter injects a system prompt.
type SystemPromptMode string

const (
	SystemPromptReplace         SystemPromptMode = "replace"
	SystemPromptAppend          SystemPromptMode = "append"
	SystemPromptInlineFirstTurn SystemPromptMode = "inline_first_turn"
)

// MCPTransport identifies the transport used to connect to an MCP server.
type MCPTransport string

const (
	MCPTransportStdio MCPTransport = "stdio"
	MCPTransportHTTP  MCPTransport = "http"
)

// MCPServer declares an MCP server to expose to an Agent session.
type MCPServer struct {
	Name      string            `json:"name"`
	Transport MCPTransport      `json:"transport,omitempty"`
	Command   string            `json:"command,omitempty"`
	Args      []string          `json:"args,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Cwd       string            `json:"cwd,omitempty"`
	URL       string            `json:"url,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Enabled   *bool             `json:"enabled,omitempty"`
}

// IsEnabled reports whether this MCP server is enabled (nil defaults to true).
func (s MCPServer) IsEnabled() bool {
	return s.Enabled == nil || *s.Enabled
}

// EffectiveTransport returns the explicit transport or infers it from Command/URL.
func (s MCPServer) EffectiveTransport() MCPTransport {
	if s.Transport != "" {
		return s.Transport
	}
	if s.URL != "" && s.Command == "" {
		return MCPTransportHTTP
	}
	return MCPTransportStdio
}

// EnabledMCPServers filters servers to only enabled entries.
func EnabledMCPServers(servers []MCPServer) []MCPServer {
	if len(servers) == 0 {
		return nil
	}
	var out []MCPServer
	for _, s := range servers {
		if s.IsEnabled() {
			out = append(out, s)
		}
	}
	return out
}

// SkillInfo describes a discovered SKILL.md skill entry.
type SkillInfo struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Path        string `json:"path"`
	Source      string `json:"source,omitempty"`
}

// Capabilities declares the exact features supported by an adapter.
// Callers can inspect Capabilities before opening a session, and Open enforces
// refuse-on-open validation against these declarations.
type Capabilities struct {
	SystemPromptMode SystemPromptMode `json:"system_prompt_mode"`
	Resume           bool             `json:"resume"`
	Steer            bool             `json:"steer"`
	Abort            bool             `json:"abort"`
	Compact          bool             `json:"compact"`
	TokenUsage       bool             `json:"token_usage"`
	ModelStrictCheck bool             `json:"model_strict_check"`
	Effort           bool             `json:"effort"`
	Isolation        bool             `json:"isolation"`
	MCPTransports    []MCPTransport   `json:"mcp_transports,omitempty"`
	Skills           bool             `json:"skills"`
	DisallowedTools  bool             `json:"disallowed_tools"`
}

// SupportsMCPTransport reports whether c declares support for transport t.
func (c Capabilities) SupportsMCPTransport(t MCPTransport) bool {
	for _, supported := range c.MCPTransports {
		if supported == t {
			return true
		}
	}
	return false
}

// IsolationMode controls whether a session inherits host CLI configuration or
// runs in an isolated state directory.
type IsolationMode string

const (
	IsolationInheritHost IsolationMode = "inherit_host"
	IsolationIsolated    IsolationMode = "isolated"
)

// IsolationConfig configures opt-in host configuration isolation.
type IsolationConfig struct {
	Mode    IsolationMode `json:"mode,omitempty"`
	BaseDir string        `json:"base_dir,omitempty"`
}

// InheritHost returns an IsolationConfig that inherits host CLI settings.
func InheritHost() IsolationConfig {
	return IsolationConfig{Mode: IsolationInheritHost}
}

// Isolated returns an IsolationConfig that isolates provider state under baseDir.
func Isolated(baseDir string) IsolationConfig {
	return IsolationConfig{
		Mode:    IsolationIsolated,
		BaseDir: baseDir,
	}
}

// EffectiveMode returns the normalized isolation mode (defaulting empty to InheritHost).
func (c IsolationConfig) EffectiveMode() IsolationMode {
	if c.Mode == "" {
		return IsolationInheritHost
	}
	return c.Mode
}

// SessionRecord stores persisted cross-process session metadata.
type SessionRecord struct {
	ProviderSessionID string    `json:"provider_session_id"`
	Fingerprint       string    `json:"fingerprint"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// SessionStore persists provider session IDs and fingerprints across processes.
type SessionStore interface {
	Get(key string) (*SessionRecord, bool, error)
	Put(key string, rec SessionRecord) error
	Delete(key string) error
}

// Turn represents a single prompt/response cycle within a Session.
type Turn struct {
	SystemPrompt string
	Prompt       string
	OnEvent      func(Event) // Invoked synchronously in monotonic seq order.
}

// StopReason explains why a turn terminated.
type StopReason string

const (
	StopReasonEndTurn        StopReason = "end_turn"
	StopReasonAborted        StopReason = "aborted"
	StopReasonBudgetExceeded StopReason = "budget_exceeded"
	StopReasonTimeout        StopReason = "timeout"
	StopReasonError          StopReason = "error"
)

// Usage captures token and context window consumption for a turn or session.
type Usage struct {
	InputTokens       int64 `json:"input_tokens,omitempty"`
	CachedInputTokens int64 `json:"cached_input_tokens,omitempty"`
	// CacheWriteInputTokens is the part of CachedInputTokens that was written to the prompt
	// cache rather than read from it (Claude cache_creation_input_tokens). Zero when the
	// provider does not report the split.
	CacheWriteInputTokens int64 `json:"cache_write_input_tokens,omitempty"`
	OutputTokens          int64 `json:"output_tokens,omitempty"`
	ReasoningTokens       int64 `json:"reasoning_tokens,omitempty"`
	// ContextTokens is the latest request's occupancy, even when the window is unknown.
	ContextTokens       int64   `json:"context_tokens,omitempty"`
	ContextWindowTokens int64   `json:"context_window_tokens,omitempty"`
	ContextRatio        float64 `json:"context_ratio,omitempty"`
}

// EffectiveContextRatio returns ContextRatio if explicitly populated, or
// computes it from input tokens divided by ContextWindowTokens when available.
func (u Usage) EffectiveContextRatio() float64 {
	if u.ContextRatio > 0 {
		return u.ContextRatio
	}
	if u.ContextWindowTokens > 0 {
		used := u.ContextTokens
		if used == 0 {
			used = u.InputTokens + u.CachedInputTokens
		}
		if used > 0 {
			return float64(used) / float64(u.ContextWindowTokens)
		}
	}
	return 0
}

// Add accumulates another Usage snapshot into u.
func (u *Usage) Add(other Usage) {
	u.InputTokens += other.InputTokens
	u.CachedInputTokens += other.CachedInputTokens
	u.CacheWriteInputTokens += other.CacheWriteInputTokens
	u.OutputTokens += other.OutputTokens
	u.ReasoningTokens += other.ReasoningTokens
	if other.ContextTokens > 0 {
		u.ContextTokens = other.ContextTokens
	}
	if other.ContextWindowTokens > 0 {
		u.ContextWindowTokens = other.ContextWindowTokens
	}
	if ratio := other.EffectiveContextRatio(); ratio > 0 {
		u.ContextRatio = ratio
	}
}

// TurnResult is the structured outcome of Session.RunTurn.
type TurnResult struct {
	SessionID  string      `json:"session_id"`
	TurnID     string      `json:"turn_id"`
	Provider   Provider    `json:"provider"`
	Model      string      `json:"model,omitempty"`
	Text       string      `json:"text"`
	Reasoning  string      `json:"reasoning,omitempty"`
	StopReason StopReason  `json:"stop_reason"`
	Usage      Usage       `json:"usage"`
	Metrics    TurnMetrics `json:"metrics"`
}

// ControlStatus describes the explicit outcome of a control operation.
type ControlStatus string

const (
	ControlAccepted ControlStatus = "accepted"
	ControlQueued   ControlStatus = "queued"
	ControlRejected ControlStatus = "rejected"
)

// ControlResult is returned by control primitives (Steer, Deliver, Abort, Compact).
type ControlResult struct {
	Status ControlStatus `json:"status"`
	Reason string        `json:"reason,omitempty"`
}

// EventType identifies the kind of normalized event emitted during a turn.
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

// Event is a normalized, trace-attributed event in the unified event stream.
type Event struct {
	Seq       uint64    `json:"seq"`
	Timestamp time.Time `json:"ts"`
	Type      EventType `json:"type"`
	SessionID string    `json:"session_id"`
	TurnID    string    `json:"turn_id"`
	Provider  Provider  `json:"provider"`
	Model     string    `json:"model,omitempty"`

	// Type-specific fields (flat, omitempty, schema-friendly).
	Text       string     `json:"text,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolName   string     `json:"tool_name,omitempty"`
	ToolInput  string     `json:"tool_input,omitempty"` // Summary/redacted preview.
	ToolError  string     `json:"tool_error,omitempty"`
	DurationMs int64      `json:"duration_ms,omitempty"`
	Usage      *Usage     `json:"usage,omitempty"`
	StopReason StopReason `json:"stop_reason,omitempty"`
	ErrorCode  ErrorCode  `json:"error_code,omitempty"`
	Message    string     `json:"message,omitempty"`
}

// RawFrameDirection identifies the wire direction of a captured subprocess frame.
type RawFrameDirection string

const (
	FrameIn     RawFrameDirection = "in"
	FrameOut    RawFrameDirection = "out"
	FrameStderr RawFrameDirection = "stderr"
)

// RawFrame represents a low-level wire frame exchanged with an Agent CLI subprocess.
type RawFrame struct {
	Timestamp time.Time         `json:"ts"`
	SessionID string            `json:"session_id,omitempty"`
	TurnID    string            `json:"turn_id,omitempty"`
	Provider  Provider          `json:"provider,omitempty"`
	Direction RawFrameDirection `json:"dir"`
	Payload   []byte            `json:"payload,omitempty"`
	ByteLen   int               `json:"byte_len,omitempty"`
}

// ProbeResult reports the sessionless discovery status of a provider CLI.
type ProbeResult struct {
	Provider     Provider     `json:"provider"`
	Installed    bool         `json:"installed"`
	ResolvedPath string       `json:"resolved_path,omitempty"`
	Version      string       `json:"version,omitempty"`
	Capabilities Capabilities `json:"capabilities"`
	Error        string       `json:"error,omitempty"`
}
