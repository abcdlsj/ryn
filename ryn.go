package ryn

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/abcdlsj/ryn/proc"
)

// Recorder captures bidirectional raw frames and normalized events for offline replay.
type Recorder interface {
	RecordFrame(frame RawFrame) error
	RecordEvent(event Event) error
	Close() error
}

// Config configures a Session opened via ryn.Open.
type Config struct {
	Provider Provider
	Command  []string // Optional full command or wrapper prefix, e.g. ["ak", "bili-codex"].
	WorkDir  string   // Required; validated to exist as a directory before spawn.
	Model    string   // Optional; strict-checked where supported.
	Effort   string   // Optional: low | medium | high | xhigh (adapter-validated).
	Env      map[string]string

	// Opt-in Layer 2 policies (zero value = minimal defaults).
	Isolation    IsolationConfig  // Default: InheritHost.
	SessionStore SessionStore     // Default: in-memory; optional file store + fingerprint.
	SessionKey   string           // Optional key in SessionStore for cross-process resume.
	Guardrails   GuardrailsConfig // Optional: MaxToolCallsPerTurn, ContextUsageWarnRatio, etc.
	MCPServers   []MCPServer      // Optional explicit MCP server allowlist.
	SkillDirs    []string         // Optional explicit skill file/directory allowlist.
	// DisallowedTools names built-in provider tools to remove from the session (e.g. "CronCreate").
	DisallowedTools []string

	// Opt-in Observability.
	Observer     Observer       // Optional hook for OTel / Prometheus / slog.
	Recorder     Recorder       // Optional Flight Recorder (.jsonl).
	RawFrameSink func(RawFrame) // Optional low-level wire frame tap.
}

// Session drives a single local Agent CLI subprocess lifecycle.
type Session interface {
	ID() string
	Provider() Provider
	Capabilities() Capabilities

	RunTurn(ctx context.Context, turn Turn) (*TurnResult, error)

	// Control primitives (never swallow errors; return explicit status).
	Steer(ctx context.Context, text string) (ControlResult, error)
	Deliver(ctx context.Context, text string) (ControlResult, error) // Steer if supported & active, else queue.
	Abort(ctx context.Context) (ControlResult, error)
	Compact(ctx context.Context) (ControlResult, error)
	Reset(ctx context.Context) error

	Metrics() SessionMetrics
	GracefulClose(ctx context.Context) error
	Close() error
}

// AdapterFactory is implemented by each provider adapter (pi, claude, codex, agy, acp,
// or test fakes) and registered with ryn.RegisterAdapter.
type AdapterFactory interface {
	Provider() Provider
	Capabilities() Capabilities
	Probe(ctx context.Context, commandPrefix ...string) ProbeResult
	Open(ctx context.Context, cfg Config) (Session, error)
}

var (
	adaptersMu sync.RWMutex
	adapters   = make(map[Provider]AdapterFactory)
)

// RegisterAdapter registers an AdapterFactory for its Provider.
// Re-registering an existing Provider replaces the previous factory.
func RegisterAdapter(factory AdapterFactory) error {
	if factory == nil {
		return NewError(ErrInvalidConfig, "", "register_adapter", "adapter factory must not be nil")
	}
	p := factory.Provider()
	if !p.Valid() {
		return NewError(ErrInvalidConfig, "", "register_adapter", "adapter provider must not be empty")
	}
	adaptersMu.Lock()
	adapters[p] = factory
	adaptersMu.Unlock()
	return nil
}

// UnregisterAdapter removes a registered AdapterFactory by provider (primarily for tests).
func UnregisterAdapter(provider Provider) {
	adaptersMu.Lock()
	delete(adapters, provider)
	adaptersMu.Unlock()
}

// LookupAdapter returns the registered AdapterFactory for provider, if any.
func LookupAdapter(provider Provider) (AdapterFactory, bool) {
	adaptersMu.RLock()
	f, ok := adapters[provider]
	adaptersMu.RUnlock()
	return f, ok
}

// RegisteredProviders returns all registered providers in deterministic sorted order.
func RegisteredProviders() []Provider {
	adaptersMu.RLock()
	out := make([]Provider, 0, len(adapters))
	for p := range adapters {
		out = append(out, p)
	}
	adaptersMu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ValidateEffort validates that effort is empty or one of low|medium|high|xhigh.
func ValidateEffort(effort string) bool {
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "", "low", "medium", "high", "xhigh":
		return true
	default:
		return false
	}
}

// ValidateConfig checks static Config invariants before capability negotiation or spawn.
func ValidateConfig(cfg Config) error {
	if !cfg.Provider.Valid() {
		return NewError(ErrInvalidConfig, "", "open", "provider is required")
	}
	if err := proc.ValidateWorkDir(cfg.WorkDir); err != nil {
		return WrapError(ErrWorkDirInvalid, cfg.Provider, "open", "invalid workdir", err)
	}
	if !ValidateEffort(cfg.Effort) {
		return NewError(ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("invalid effort %q: must be one of low, medium, high, xhigh", cfg.Effort))
	}
	mode := cfg.Isolation.EffectiveMode()
	switch mode {
	case IsolationInheritHost:
		// OK
	case IsolationIsolated:
		if strings.TrimSpace(cfg.Isolation.BaseDir) == "" {
			return NewError(ErrInvalidConfig, cfg.Provider, "open", "isolation.base_dir is required when isolation mode is isolated")
		}
	default:
		return NewError(ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("invalid isolation mode %q", cfg.Isolation.Mode))
	}
	if err := cfg.Guardrails.Validate(cfg.Provider); err != nil {
		return err
	}
	seenMCP := make(map[string]struct{}, len(cfg.MCPServers))
	for _, srv := range EnabledMCPServers(cfg.MCPServers) {
		name := strings.TrimSpace(srv.Name)
		if name == "" {
			return NewError(ErrInvalidConfig, cfg.Provider, "open", "mcp_servers entry name is required")
		}
		if _, dup := seenMCP[name]; dup {
			return NewError(ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("duplicate mcp_servers entry %q", name))
		}
		seenMCP[name] = struct{}{}
		switch srv.EffectiveTransport() {
		case MCPTransportStdio:
			if strings.TrimSpace(srv.Command) == "" {
				return NewError(ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("mcp server %q (stdio) requires command", name))
			}
		case MCPTransportHTTP:
			if strings.TrimSpace(srv.URL) == "" {
				return NewError(ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("mcp server %q (http) requires url", name))
			}
		default:
			return NewError(ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("mcp server %q has invalid transport %q", name, srv.Transport))
		}
	}
	for _, rawDir := range cfg.SkillDirs {
		if strings.TrimSpace(rawDir) == "" {
			return NewError(ErrInvalidConfig, cfg.Provider, "open", "skill_dirs entry must not be empty")
		}
	}
	return nil
}

// ValidateCapabilities enforces the refuse-on-open rule: any requested feature
// that the target adapter cannot honor is refused explicitly before spawn.
func ValidateCapabilities(cfg Config, caps Capabilities) error {
	if strings.TrimSpace(cfg.Effort) != "" && !caps.Effort {
		return NewError(ErrUnsupportedCapability, cfg.Provider, "open", "provider does not support effort configuration")
	}
	if cfg.Isolation.EffectiveMode() == IsolationIsolated && !caps.Isolation {
		return NewError(ErrUnsupportedCapability, cfg.Provider, "open", "provider does not support host isolation")
	}
	if strings.TrimSpace(cfg.SessionKey) != "" && !caps.Resume {
		return NewError(ErrUnsupportedCapability, cfg.Provider, "open", "provider does not support cross-process session resume")
	}
	for _, srv := range EnabledMCPServers(cfg.MCPServers) {
		t := srv.EffectiveTransport()
		if !caps.SupportsMCPTransport(t) {
			return NewError(ErrUnsupportedCapability, cfg.Provider, "open", fmt.Sprintf("provider does not support MCP transport %q", t))
		}
	}
	if len(cfg.SkillDirs) > 0 && !caps.Skills {
		return NewError(ErrUnsupportedCapability, cfg.Provider, "open", "provider does not support explicit skill directories")
	}
	if len(cfg.DisallowedTools) > 0 && !caps.DisallowedTools {
		return NewError(ErrUnsupportedCapability, cfg.Provider, "open", "provider does not support disallowed tools")
	}
	return nil
}

// Open validates cfg, enforces refuse-on-open capability checks against the
// registered adapter, and opens a new Session.
func Open(ctx context.Context, cfg Config) (Session, error) {
	if err := ValidateConfig(cfg); err != nil {
		return nil, err
	}
	factory, ok := LookupAdapter(cfg.Provider)
	if !ok {
		return nil, NewError(ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("no adapter registered for provider %q", cfg.Provider))
	}
	if err := ValidateCapabilities(cfg, factory.Capabilities()); err != nil {
		return nil, err
	}
	return factory.Open(ctx, cfg)
}

// Probe performs sessionless discovery of a provider CLI via its registered adapter.
func Probe(ctx context.Context, provider Provider, commandPrefix ...string) ProbeResult {
	factory, ok := LookupAdapter(provider)
	if !ok {
		return ProbeResult{
			Provider:  provider,
			Installed: false,
			Error:     fmt.Sprintf("no adapter registered for provider %q", provider),
		}
	}
	return factory.Probe(ctx, commandPrefix...)
}

// ProbeAll probes all built-in providers (plus any additional registered providers)
// in deterministic order.
func ProbeAll(ctx context.Context) []ProbeResult {
	seen := make(map[Provider]struct{})
	order := make([]Provider, 0, len(KnownProviders()))
	for _, p := range KnownProviders() {
		seen[p] = struct{}{}
		order = append(order, p)
	}
	for _, p := range RegisteredProviders() {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			order = append(order, p)
		}
	}

	results := make([]ProbeResult, 0, len(order))
	for _, p := range order {
		results = append(results, Probe(ctx, p))
	}
	return results
}
