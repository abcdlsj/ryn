package ryn

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"strings"
	"sync"
	"time"
)

// RedactedPlaceholder replaces sensitive values in logs, errors, and recordings.
const RedactedPlaceholder = "[REDACTED]"

// SessionInfo carries non-sensitive metadata for session lifecycle hooks.
type SessionInfo struct {
	SessionID    string       `json:"session_id"`
	Provider     Provider     `json:"provider"`
	Model        string       `json:"model,omitempty"`
	WorkDir      string       `json:"work_dir,omitempty"`
	Capabilities Capabilities `json:"capabilities"`
}

// TurnInfo carries non-sensitive metadata for turn lifecycle hooks.
type TurnInfo struct {
	SessionID string   `json:"session_id"`
	TurnID    string   `json:"turn_id"`
	Provider  Provider `json:"provider"`
	Model     string   `json:"model,omitempty"`
}

// Observer is the opt-in hook interface for bridging ryn to OpenTelemetry,
// Prometheus, slog, or custom telemetry pipelines without core dependencies.
type Observer interface {
	OnSessionOpen(ctx context.Context, info SessionInfo)
	OnSessionClose(ctx context.Context, info SessionInfo, metrics SessionMetrics)
	OnTurnStart(ctx context.Context, info TurnInfo)
	OnEvent(ctx context.Context, event Event)
	OnTurnEnd(ctx context.Context, result *TurnResult, err error)
}

// NopObserver is a no-op Observer implementation.
type NopObserver struct{}

func (NopObserver) OnSessionOpen(context.Context, SessionInfo)                  {}
func (NopObserver) OnSessionClose(context.Context, SessionInfo, SessionMetrics) {}
func (NopObserver) OnTurnStart(context.Context, TurnInfo)                       {}
func (NopObserver) OnEvent(context.Context, Event)                              {}
func (NopObserver) OnTurnEnd(context.Context, *TurnResult, error)               {}

// ObserverHooks lets callers implement only the Observer callbacks they need.
type ObserverHooks struct {
	SessionOpen  func(ctx context.Context, info SessionInfo)
	SessionClose func(ctx context.Context, info SessionInfo, metrics SessionMetrics)
	TurnStart    func(ctx context.Context, info TurnInfo)
	Event        func(ctx context.Context, event Event)
	TurnEnd      func(ctx context.Context, result *TurnResult, err error)
}

func (h ObserverHooks) OnSessionOpen(ctx context.Context, info SessionInfo) {
	if h.SessionOpen != nil {
		h.SessionOpen(ctx, info)
	}
}

func (h ObserverHooks) OnSessionClose(ctx context.Context, info SessionInfo, metrics SessionMetrics) {
	if h.SessionClose != nil {
		h.SessionClose(ctx, info, metrics)
	}
}

func (h ObserverHooks) OnTurnStart(ctx context.Context, info TurnInfo) {
	if h.TurnStart != nil {
		h.TurnStart(ctx, info)
	}
}

func (h ObserverHooks) OnEvent(ctx context.Context, event Event) {
	if h.Event != nil {
		h.Event(ctx, event)
	}
}

func (h ObserverHooks) OnTurnEnd(ctx context.Context, result *TurnResult, err error) {
	if h.TurnEnd != nil {
		h.TurnEnd(ctx, result, err)
	}
}

// MultiObserver fans out lifecycle notifications to multiple observers in order.
type MultiObserver []Observer

func (m MultiObserver) OnSessionOpen(ctx context.Context, info SessionInfo) {
	for _, obs := range m {
		if obs != nil {
			obs.OnSessionOpen(ctx, info)
		}
	}
}

func (m MultiObserver) OnSessionClose(ctx context.Context, info SessionInfo, metrics SessionMetrics) {
	for _, obs := range m {
		if obs != nil {
			obs.OnSessionClose(ctx, info, metrics)
		}
	}
}

func (m MultiObserver) OnTurnStart(ctx context.Context, info TurnInfo) {
	for _, obs := range m {
		if obs != nil {
			obs.OnTurnStart(ctx, info)
		}
	}
}

func (m MultiObserver) OnEvent(ctx context.Context, event Event) {
	for _, obs := range m {
		if obs != nil {
			obs.OnEvent(ctx, event)
		}
	}
}

func (m MultiObserver) OnTurnEnd(ctx context.Context, result *TurnResult, err error) {
	for _, obs := range m {
		if obs != nil {
			obs.OnTurnEnd(ctx, result, err)
		}
	}
}

// ToolMetrics aggregates invocation count and latency distribution for a tool.
type ToolMetrics struct {
	Calls           int64 `json:"calls"`
	Errors          int64 `json:"errors,omitempty"`
	TotalDurationMs int64 `json:"total_duration_ms"`
	MinDurationMs   int64 `json:"min_duration_ms,omitempty"`
	MaxDurationMs   int64 `json:"max_duration_ms,omitempty"`
}

// AvgDurationMs returns the mean duration in milliseconds for recorded calls.
func (t ToolMetrics) AvgDurationMs() int64 {
	if t.Calls <= 0 {
		return 0
	}
	return t.TotalDurationMs / t.Calls
}

// TurnMetrics summarizes latency, token usage, tool calls, and status for one turn.
type TurnMetrics struct {
	TurnID     string                 `json:"turn_id"`
	TTFTMs     int64                  `json:"ttft_ms"`
	HasTTFT    bool                   `json:"has_ttft,omitempty"`
	DurationMs int64                  `json:"duration_ms"`
	ToolCalls  int64                  `json:"tool_calls"`
	ToolErrors int64                  `json:"tool_errors,omitempty"`
	ToolStats  map[string]ToolMetrics `json:"tool_stats,omitempty"`
	Usage      Usage                  `json:"usage"`
	StopReason StopReason             `json:"stop_reason,omitempty"`
	ErrorCode  ErrorCode              `json:"error_code,omitempty"`
}

// SessionMetrics aggregates metrics across all turns in a Session.
type SessionMetrics struct {
	SessionID       string                 `json:"session_id"`
	Provider        Provider               `json:"provider"`
	Turns           int64                  `json:"turns"`
	TotalDurationMs int64                  `json:"total_duration_ms"`
	AvgTTFTMs       int64                  `json:"avg_ttft_ms"`
	LastTTFTMs      int64                  `json:"last_ttft_ms"`
	TotalUsage      Usage                  `json:"total_usage"`
	LastUsage       Usage                  `json:"last_usage"`
	ToolCalls       int64                  `json:"tool_calls"`
	ToolErrors      int64                  `json:"tool_errors,omitempty"`
	ToolStats       map[string]ToolMetrics `json:"tool_stats,omitempty"`
	SteerCount      int64                  `json:"steer_count,omitempty"`
	AbortCount      int64                  `json:"abort_count,omitempty"`
	CompactCount    int64                  `json:"compact_count,omitempty"`
	RetryCount      int64                  `json:"retry_count,omitempty"`
	GuardrailCount  int64                  `json:"guardrail_count,omitempty"`
	ErrorCounts     map[ErrorCode]int64    `json:"error_counts,omitempty"`
}

// MetricsCollector aggregates TurnMetrics and SessionMetrics safely across goroutines.
type MetricsCollector struct {
	mu sync.Mutex

	sessionID string
	provider  Provider

	turns           int64
	totalDurationMs int64
	ttftSumMs       int64
	ttftSamples     int64
	lastTTFTMs      int64

	totalUsage     Usage
	lastUsage      Usage
	toolCalls      int64
	toolErrors     int64
	toolStats      map[string]ToolMetrics
	toolCompleted  map[string]int64
	steerCount     int64
	abortCount     int64
	compactCount   int64
	retryCount     int64
	guardrailCount int64
	errorCounts    map[ErrorCode]int64

	// Active turn state.
	activeTurnID        string
	activeTurnStart     time.Time
	activeTurnHasTTFT   bool
	activeTurnTTFTMs    int64
	activeToolCalls     int64
	activeToolErrors    int64
	activeToolStats     map[string]ToolMetrics
	activeToolCompleted map[string]int64
	activeToolStarts    map[string]time.Time
	activeTurnUsage     Usage
	activeStopReason    StopReason
	activeErrorCode     ErrorCode
}

// NewMetricsCollector creates a MetricsCollector for a session.
func NewMetricsCollector(sessionID string, provider Provider) *MetricsCollector {
	return &MetricsCollector{
		sessionID:     sessionID,
		provider:      provider,
		toolStats:     make(map[string]ToolMetrics),
		toolCompleted: make(map[string]int64),
		errorCounts:   make(map[ErrorCode]int64),
	}
}

// StartTurn begins tracking metrics for a new turn at startTime.
func (c *MetricsCollector) StartTurn(turnID string, startTime time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if startTime.IsZero() {
		startTime = time.Now()
	}
	c.activeTurnID = turnID
	c.activeTurnStart = startTime
	c.activeTurnHasTTFT = false
	c.activeTurnTTFTMs = 0
	c.activeToolCalls = 0
	c.activeToolErrors = 0
	c.activeToolStats = make(map[string]ToolMetrics)
	c.activeToolCompleted = make(map[string]int64)
	c.activeToolStarts = make(map[string]time.Time)
	c.activeTurnUsage = Usage{}
	c.activeStopReason = ""
	c.activeErrorCode = ""
}

// ObserveEvent updates turn and session counters from a normalized Event.
func (c *MetricsCollector) ObserveEvent(ev Event) {
	c.mu.Lock()
	defer c.mu.Unlock()

	ts := ev.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}

	// Ensure turn tracking is initialized even if ObserveEvent is called directly (e.g., replay).
	if ev.Type == EventTurnStarted {
		c.activeTurnID = ev.TurnID
		c.activeTurnStart = ts
		c.activeTurnHasTTFT = false
		c.activeTurnTTFTMs = 0
		c.activeToolCalls = 0
		c.activeToolErrors = 0
		c.activeToolStats = make(map[string]ToolMetrics)
		c.activeToolStarts = make(map[string]time.Time)
		c.activeTurnUsage = Usage{}
		c.activeStopReason = ""
		c.activeErrorCode = ""
		return
	}

	if c.activeTurnStart.IsZero() {
		c.activeTurnStart = ts
		c.activeTurnID = ev.TurnID
		c.activeToolStats = make(map[string]ToolMetrics)
		c.activeToolCompleted = make(map[string]int64)
		c.activeToolStarts = make(map[string]time.Time)
	}

	switch ev.Type {
	case EventTextDelta, EventReasoningDelta:
		c.recordTTFTLocked(ts)
	case EventToolStarted:
		c.recordTTFTLocked(ts)
		c.activeToolCalls++
		c.toolCalls++
		if ev.ToolCallID != "" {
			c.activeToolStarts[ev.ToolCallID] = ts
		}
		if ev.ToolName != "" {
			c.recordToolStartLocked(ev.ToolName)
		}
	case EventToolEnded:
		durMs := ev.DurationMs
		if durMs == 0 && ev.ToolCallID != "" {
			if startedAt, ok := c.activeToolStarts[ev.ToolCallID]; ok && !ts.Before(startedAt) {
				durMs = ts.Sub(startedAt).Milliseconds()
			}
		}
		delete(c.activeToolStarts, ev.ToolCallID)
		isErr := ev.ToolError != ""
		if isErr {
			c.activeToolErrors++
			c.toolErrors++
		}
		if ev.ToolName != "" {
			c.recordToolEndLocked(ev.ToolName, durMs, isErr)
		}
	case EventUsage:
		if ev.Usage != nil {
			c.activeTurnUsage = *ev.Usage
			c.lastUsage = *ev.Usage
		}
	case EventGuardrail:
		c.guardrailCount++
		if ev.ErrorCode != "" {
			c.activeErrorCode = ev.ErrorCode
			c.errorCounts[ev.ErrorCode]++
		}
	case EventError:
		if ev.ErrorCode != "" {
			c.activeErrorCode = ev.ErrorCode
			c.errorCounts[ev.ErrorCode]++
		}
	case EventTurnCompleted:
		if ev.Usage != nil {
			c.activeTurnUsage = *ev.Usage
			c.lastUsage = *ev.Usage
		}
		if ev.StopReason != "" {
			c.activeStopReason = ev.StopReason
		}
		if ev.ErrorCode != "" {
			c.activeErrorCode = ev.ErrorCode
		}
	}
}

func (c *MetricsCollector) recordTTFTLocked(ts time.Time) {
	if c.activeTurnHasTTFT {
		return
	}
	ttft := ts.Sub(c.activeTurnStart).Milliseconds()
	if ttft < 0 {
		ttft = 0
	}
	c.activeTurnHasTTFT = true
	c.activeTurnTTFTMs = ttft
}

func (c *MetricsCollector) recordToolStartLocked(name string) {
	tm := c.activeToolStats[name]
	tm.Calls++
	c.activeToolStats[name] = tm

	stm := c.toolStats[name]
	stm.Calls++
	c.toolStats[name] = stm
}

func (c *MetricsCollector) recordToolEndLocked(name string, durMs int64, isErr bool) {
	if durMs < 0 {
		durMs = 0
	}
	update := func(m map[string]ToolMetrics, completed map[string]int64) {
		tm := m[name]
		if tm.Calls == 0 {
			// Handle tool_ended without a matching tool_started.
			tm.Calls = 1
		}
		if isErr {
			tm.Errors++
		}
		tm.TotalDurationMs += durMs
		completed[name]++
		if completed[name] == 1 || durMs < tm.MinDurationMs {
			tm.MinDurationMs = durMs
		}
		if durMs > tm.MaxDurationMs {
			tm.MaxDurationMs = durMs
		}
		m[name] = tm
	}
	if c.activeToolCompleted == nil {
		c.activeToolCompleted = make(map[string]int64)
	}
	update(c.activeToolStats, c.activeToolCompleted)
	update(c.toolStats, c.toolCompleted)
}

// EndTurn finalizes the active turn, updates session totals, and returns TurnMetrics.
func (c *MetricsCollector) EndTurn(endTime time.Time, stopReason StopReason, errCode ErrorCode) TurnMetrics {
	c.mu.Lock()
	defer c.mu.Unlock()

	if endTime.IsZero() {
		endTime = time.Now()
	}
	durMs := int64(0)
	if !c.activeTurnStart.IsZero() && !endTime.Before(c.activeTurnStart) {
		durMs = endTime.Sub(c.activeTurnStart).Milliseconds()
	}

	if stopReason == "" {
		stopReason = c.activeStopReason
	}
	if errCode == "" {
		errCode = c.activeErrorCode
	} else if errCode != c.activeErrorCode {
		c.errorCounts[errCode]++
	}

	c.turns++
	c.totalDurationMs += durMs
	if c.activeTurnHasTTFT {
		c.ttftSumMs += c.activeTurnTTFTMs
		c.ttftSamples++
		c.lastTTFTMs = c.activeTurnTTFTMs
	}
	c.totalUsage.Add(c.activeTurnUsage)

	tm := TurnMetrics{
		TurnID:     c.activeTurnID,
		TTFTMs:     c.activeTurnTTFTMs,
		HasTTFT:    c.activeTurnHasTTFT,
		DurationMs: durMs,
		ToolCalls:  c.activeToolCalls,
		ToolErrors: c.activeToolErrors,
		ToolStats:  cloneToolStats(c.activeToolStats),
		Usage:      c.activeTurnUsage,
		StopReason: stopReason,
		ErrorCode:  errCode,
	}

	c.activeTurnStart = time.Time{}
	c.activeToolStarts = make(map[string]time.Time)
	return tm
}

// RecordSteer increments the session steer counter.
func (c *MetricsCollector) RecordSteer() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.steerCount++
}

// RecordAbort increments the session abort counter.
func (c *MetricsCollector) RecordAbort() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.abortCount++
}

// RecordCompact increments the session compact counter.
func (c *MetricsCollector) RecordCompact() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.compactCount++
}

// RecordRetry increments the session retry counter.
func (c *MetricsCollector) RecordRetry() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.retryCount++
}

// RecordError increments the counter for a specific ErrorCode.
func (c *MetricsCollector) RecordError(code ErrorCode) {
	if code == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.errorCounts[code]++
}

// Snapshot returns an immutable copy of the current SessionMetrics.
func (c *MetricsCollector) Snapshot() SessionMetrics {
	c.mu.Lock()
	defer c.mu.Unlock()

	var avgTTFT int64
	if c.ttftSamples > 0 {
		avgTTFT = c.ttftSumMs / c.ttftSamples
	}

	var errCounts map[ErrorCode]int64
	if len(c.errorCounts) > 0 {
		errCounts = make(map[ErrorCode]int64, len(c.errorCounts))
		maps.Copy(errCounts, c.errorCounts)
	}

	return SessionMetrics{
		SessionID:       c.sessionID,
		Provider:        c.provider,
		Turns:           c.turns,
		TotalDurationMs: c.totalDurationMs,
		AvgTTFTMs:       avgTTFT,
		LastTTFTMs:      c.lastTTFTMs,
		TotalUsage:      c.totalUsage,
		LastUsage:       c.lastUsage,
		ToolCalls:       c.toolCalls,
		ToolErrors:      c.toolErrors,
		ToolStats:       cloneToolStats(c.toolStats),
		SteerCount:      c.steerCount,
		AbortCount:      c.abortCount,
		CompactCount:    c.compactCount,
		RetryCount:      c.retryCount,
		GuardrailCount:  c.guardrailCount,
		ErrorCounts:     errCounts,
	}
}

func cloneToolStats(src map[string]ToolMetrics) map[string]ToolMetrics {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]ToolMetrics, len(src))
	maps.Copy(dst, src)
	return dst
}

// --- Redaction by Default ---

var (
	reBearerHeader = regexp.MustCompile(`(?i)\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{8,}`)
	reAuthHeader   = regexp.MustCompile(`(?i)\b(authorization|x-api-key|api-key|proxy-authorization)\s*:\s*[^\r\n,;]+`)
	reEnvSecret    = regexp.MustCompile(`(?i)\b([A-Z0-9_]{0,64}(?:API_KEY|AUTH_TOKEN|ACCESS_TOKEN|REFRESH_TOKEN|SECRET_KEY|PRIVATE_KEY|TOKEN|SECRET|PASSWORD)[A-Z0-9_]{0,32})\s*=\s*([^\s"',;]+)`)
	reJSONSecret   = regexp.MustCompile(`(?i)("(?:[a-z0-9_-]{0,64}(?:api_key|apikey|token|secret|password|authorization|credential|private_key)[a-z0-9_-]{0,32})"\s*:\s*)"([^"\\]*(?:\\.[^"\\]*)*)"`)
	reKnownTokens  = regexp.MustCompile(`\b(?:sk-(?:ant-|proj-)?[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{20,})\b`)
)

// RedactText scrubs common credential patterns (Bearer tokens, API keys,
// auth headers, env assignments, and JSON secret fields) from s.
func RedactText(s string) string {
	if s == "" {
		return ""
	}
	out := reBearerHeader.ReplaceAllString(s, "$1 "+RedactedPlaceholder)
	out = reAuthHeader.ReplaceAllString(out, "$1: "+RedactedPlaceholder)
	out = reJSONSecret.ReplaceAllString(out, `$1"`+RedactedPlaceholder+`"`)
	out = reEnvSecret.ReplaceAllString(out, "$1="+RedactedPlaceholder)
	out = reKnownTokens.ReplaceAllString(out, RedactedPlaceholder)
	return out
}

// RedactBytes applies RedactText to a byte slice and returns a redacted copy.
func RedactBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return []byte(RedactText(string(b)))
}

// RedactPayloadSummary replaces payload body content with a length-only marker.
func RedactPayloadSummary(byteLen int) string {
	return fmt.Sprintf("[redacted payload: %d bytes]", byteLen)
}

// RedactPreview redacts secrets from s and truncates to maxRunes with an ellipsis.
func RedactPreview(s string, maxRunes int) string {
	redacted := RedactText(s)
	if maxRunes <= 0 {
		return redacted
	}
	runes := []rune(redacted)
	if len(runes) <= maxRunes {
		return redacted
	}
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-3]) + "..."
}

// IsSensitiveKey reports whether a key/header/env var name likely holds a secret.
func IsSensitiveKey(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	if k == "" {
		return false
	}
	for _, needle := range []string{
		"api_key",
		"apikey",
		"api-key",
		"token",
		"secret",
		"password",
		"passwd",
		"authorization",
		"credential",
		"private_key",
		"cookie",
	} {
		if strings.Contains(k, needle) {
			return true
		}
	}
	return false
}

// RedactKeyValue redacts value unconditionally if key is sensitive, otherwise
// scrubs credential patterns inside value.
func RedactKeyValue(key, value string) string {
	if IsSensitiveKey(key) {
		return RedactedPlaceholder
	}
	return RedactText(value)
}
