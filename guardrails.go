package ryn

import (
	"fmt"
	"sync"
)

// GuardrailKind identifies which guardrail threshold triggered.
type GuardrailKind string

const (
	GuardrailToolBudgetExceeded GuardrailKind = "tool_budget_exceeded"
	GuardrailContextWarn        GuardrailKind = "context_warn"
	GuardrailContextRecycle     GuardrailKind = "context_recycle"
)

// GuardrailsConfig configures opt-in runtime safety thresholds.
type GuardrailsConfig struct {
	MaxToolCallsPerTurn      int     `json:"max_tool_calls_per_turn,omitempty"`
	ContextUsageWarnRatio    float64 `json:"context_usage_warn_ratio,omitempty"`
	ContextUsageRecycleRatio float64 `json:"context_usage_recycle_ratio,omitempty"`
}

// Validate checks that guardrail thresholds are within valid ranges.
func (g GuardrailsConfig) Validate(provider Provider) error {
	if g.MaxToolCallsPerTurn < 0 {
		return NewError(ErrInvalidConfig, provider, "validate_config", "guardrails.max_tool_calls_per_turn must be >= 0")
	}
	if g.ContextUsageWarnRatio < 0 || g.ContextUsageWarnRatio > 1 {
		return NewError(ErrInvalidConfig, provider, "validate_config", "guardrails.context_usage_warn_ratio must be in [0, 1]")
	}
	if g.ContextUsageRecycleRatio < 0 || g.ContextUsageRecycleRatio > 1 {
		return NewError(ErrInvalidConfig, provider, "validate_config", "guardrails.context_usage_recycle_ratio must be in [0, 1]")
	}
	if g.ContextUsageWarnRatio > 0 && g.ContextUsageRecycleRatio > 0 && g.ContextUsageWarnRatio > g.ContextUsageRecycleRatio {
		return NewError(ErrInvalidConfig, provider, "validate_config", "guardrails.context_usage_warn_ratio must be <= context_usage_recycle_ratio")
	}
	return nil
}

// GuardrailSignal describes a triggered guardrail condition.
type GuardrailSignal struct {
	Kind    GuardrailKind
	Code    ErrorCode
	Message string
	Abort   bool
}

// GuardrailTracker evaluates tool budget and context usage thresholds for a session.
type GuardrailTracker struct {
	mu              sync.Mutex
	cfg             GuardrailsConfig
	toolCallsInTurn int
	warned          bool
	recycleSignaled bool
}

// NewGuardrailTracker creates a GuardrailTracker for cfg.
func NewGuardrailTracker(cfg GuardrailsConfig) *GuardrailTracker {
	return &GuardrailTracker{cfg: cfg}
}

// ResetTurn resets per-turn tool call counters. Context usage thresholds persist
// across turns until ResetContext is called (e.g., after Compact or Reset).
func (t *GuardrailTracker) ResetTurn() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.toolCallsInTurn = 0
}

// ResetContext resets context usage warning/recycle latch flags (e.g., after Compact or Reset).
func (t *GuardrailTracker) ResetContext() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.warned = false
	t.recycleSignaled = false
}

// OnToolCall increments the active turn's tool call count and returns a signal
// with Abort=true and Code=ErrBudgetExceeded if MaxToolCallsPerTurn is exceeded.
func (t *GuardrailTracker) OnToolCall() *GuardrailSignal {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.toolCallsInTurn++
	if t.cfg.MaxToolCallsPerTurn > 0 && t.toolCallsInTurn > t.cfg.MaxToolCallsPerTurn {
		return &GuardrailSignal{
			Kind:    GuardrailToolBudgetExceeded,
			Code:    ErrBudgetExceeded,
			Message: fmt.Sprintf("tool call budget exceeded: %d > %d", t.toolCallsInTurn, t.cfg.MaxToolCallsPerTurn),
			Abort:   true,
		}
	}
	return nil
}

// OnUsage evaluates usage against ContextUsageWarnRatio and ContextUsageRecycleRatio.
// Each threshold fires at most once until ResetContext is called.
func (t *GuardrailTracker) OnUsage(u Usage) []GuardrailSignal {
	ratio := u.EffectiveContextRatio()
	if ratio <= 0 {
		return nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	var signals []GuardrailSignal
	if t.cfg.ContextUsageWarnRatio > 0 && !t.warned && ratio >= t.cfg.ContextUsageWarnRatio {
		t.warned = true
		signals = append(signals, GuardrailSignal{
			Kind:    GuardrailContextWarn,
			Message: fmt.Sprintf("context usage ratio %.2f reached warn threshold %.2f", ratio, t.cfg.ContextUsageWarnRatio),
		})
	}
	if t.cfg.ContextUsageRecycleRatio > 0 && !t.recycleSignaled && ratio >= t.cfg.ContextUsageRecycleRatio {
		t.recycleSignaled = true
		signals = append(signals, GuardrailSignal{
			Kind:    GuardrailContextRecycle,
			Message: fmt.Sprintf("context usage ratio %.2f reached recycle threshold %.2f", ratio, t.cfg.ContextUsageRecycleRatio),
		})
	}
	return signals
}
