// Package ryntest provides a deterministic Scripted Fake Runtime and a
// Flight Recorder Replay Harness for offline, zero-LLM-cost testing.
package ryntest

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abcdlsj/ryn"
)

// DefaultFakeCapabilities returns a full-featured Capabilities set for tests.
func DefaultFakeCapabilities() ryn.Capabilities {
	return ryn.Capabilities{
		SystemPromptMode: ryn.SystemPromptReplace,
		Resume:           true,
		Steer:            true,
		Abort:            true,
		Compact:          true,
		TokenUsage:       true,
		ModelStrictCheck: true,
		Effort:           true,
		Isolation:        true,
	}
}

// ScriptedTurn defines the deterministic behavior of one RunTurn call on FakeSession.
type ScriptedTurn struct {
	// Events to emit in order. Missing metadata (Seq, Timestamp, SessionID, TurnID, Provider, Model)
	// is automatically filled by FakeSession.
	Events []ryn.Event
	// RawFrames to emit via RawFrameSink and Recorder before/during the turn.
	RawFrames []ryn.RawFrame
	// Text is emitted as a single EventTextDelta if Events does not contain any EventTextDelta.
	Text string
	// Reasoning is emitted as a single EventReasoningDelta if Events does not contain any EventReasoningDelta.
	Reasoning string
	// Usage is emitted as EventUsage if non-zero and not already emitted in Events.
	Usage ryn.Usage
	// StopReason overrides the default StopReasonEndTurn.
	StopReason ryn.StopReason
	// Delay sleeps before completing each step (respects ctx cancellation / Abort).
	Delay time.Duration
	// WaitForAbort blocks until Abort or ctx cancellation occurs (useful for testing Steer/Abort).
	WaitForAbort bool
	// Err optionally causes RunTurn to fail with this error after emitting scripted events.
	Err error
	// OnSteer optionally produces extra events when Steer is called during this turn.
	OnSteer func(text string) []ryn.Event
}

// FakeConfig configures a FakeAdapter or FakeSession.
type FakeConfig struct {
	Provider     ryn.Provider
	Capabilities *ryn.Capabilities
	Model        string
	SessionID    string
	Turns        []ScriptedTurn
	ProbeResult  *ryn.ProbeResult
}

// FakeAdapter implements ryn.AdapterFactory for scripted offline testing.
type FakeAdapter struct {
	mu       sync.Mutex
	cfg      FakeConfig
	sessions []*FakeSession
}

// NewFakeAdapter constructs a FakeAdapter with cfg.
func NewFakeAdapter(cfg FakeConfig) *FakeAdapter {
	if cfg.Provider == "" {
		cfg.Provider = ryn.ProviderCodex
	}
	return &FakeAdapter{cfg: cfg}
}

func (a *FakeAdapter) Provider() ryn.Provider {
	return a.cfg.Provider
}

func (a *FakeAdapter) Capabilities() ryn.Capabilities {
	if a.cfg.Capabilities != nil {
		return *a.cfg.Capabilities
	}
	return DefaultFakeCapabilities()
}

func (a *FakeAdapter) Probe(_ context.Context, _ ...string) ryn.ProbeResult {
	if a.cfg.ProbeResult != nil {
		res := *a.cfg.ProbeResult
		if res.Provider == "" {
			res.Provider = a.Provider()
		}
		return res
	}
	return ryn.ProbeResult{
		Provider:     a.Provider(),
		Installed:    true,
		ResolvedPath: "/fake/bin/" + string(a.Provider()),
		Version:      "fake-0.0.1",
		Capabilities: a.Capabilities(),
	}
}

func (a *FakeAdapter) Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	sess := NewFakeSession(ctx, a.cfg, cfg)
	a.mu.Lock()
	a.sessions = append(a.sessions, sess)
	a.mu.Unlock()
	return sess, nil
}

// Sessions returns all FakeSessions opened through this adapter.
func (a *FakeAdapter) Sessions() []*FakeSession {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]*FakeSession, len(a.sessions))
	copy(out, a.sessions)
	return out
}

var fakeSessionCounter atomic.Uint64

// FakeSession implements ryn.Session with deterministic scripted responses,
// guardrail enforcement, observability hooks, Flight Recorder support, and metrics.
type FakeSession struct {
	mu sync.Mutex

	id           string
	provider     ryn.Provider
	model        string
	workDir      string
	caps         ryn.Capabilities
	turns        []ScriptedTurn
	turnIndex    int
	seq          uint64
	observer     ryn.Observer
	recorder     ryn.Recorder
	rawSink      func(ryn.RawFrame)
	metrics      *ryn.MetricsCollector
	guardrails   *ryn.GuardrailTracker
	closed       bool
	resetCount   int
	compactCnt   int
	received     []ryn.Turn
	steers       []string
	delivered    []string
	activeTurn   bool
	activeID     string
	activeCancel context.CancelFunc
	steerCh      chan string
}

// NewFakeSession creates a standalone FakeSession without going through ryn.Open.
func NewFakeSession(ctx context.Context, fakeCfg FakeConfig, cfg ryn.Config) *FakeSession {
	provider := fakeCfg.Provider
	if provider == "" {
		provider = cfg.Provider
	}
	if provider == "" {
		provider = ryn.ProviderCodex
	}
	caps := DefaultFakeCapabilities()
	if fakeCfg.Capabilities != nil {
		caps = *fakeCfg.Capabilities
	}
	id := fakeCfg.SessionID
	if id == "" {
		id = fmt.Sprintf("fake-sess-%d", fakeSessionCounter.Add(1))
	}
	model := cfg.Model
	if model == "" {
		model = fakeCfg.Model
	}
	if model == "" {
		model = "fake-model"
	}

	turnsCopy := make([]ScriptedTurn, len(fakeCfg.Turns))
	copy(turnsCopy, fakeCfg.Turns)

	s := &FakeSession{
		id:         id,
		provider:   provider,
		model:      model,
		workDir:    cfg.WorkDir,
		caps:       caps,
		turns:      turnsCopy,
		observer:   cfg.Observer,
		recorder:   cfg.Recorder,
		rawSink:    cfg.RawFrameSink,
		metrics:    ryn.NewMetricsCollector(id, provider),
		guardrails: ryn.NewGuardrailTracker(cfg.Guardrails),
	}

	if s.observer != nil {
		s.observer.OnSessionOpen(ctx, s.sessionInfo())
	}
	return s
}

func (s *FakeSession) sessionInfo() ryn.SessionInfo {
	return ryn.SessionInfo{
		SessionID:    s.id,
		Provider:     s.provider,
		Model:        s.model,
		WorkDir:      s.workDir,
		Capabilities: s.caps,
	}
}

func (s *FakeSession) ID() string                     { return s.id }
func (s *FakeSession) Provider() ryn.Provider         { return s.provider }
func (s *FakeSession) Capabilities() ryn.Capabilities { return s.caps }
func (s *FakeSession) Metrics() ryn.SessionMetrics    { return s.metrics.Snapshot() }

// TurnsReceived returns a copy of all Turn inputs passed to RunTurn.
func (s *FakeSession) TurnsReceived() []ryn.Turn {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ryn.Turn, len(s.received))
	copy(out, s.received)
	return out
}

// SteersReceived returns a copy of all Steer texts received.
func (s *FakeSession) SteersReceived() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.steers))
	copy(out, s.steers)
	return out
}

// DeliveredQueue returns queued texts accepted via Deliver when Steer was unavailable.
func (s *FakeSession) DeliveredQueue() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.delivered))
	copy(out, s.delivered)
	return out
}

// ResetCount returns the number of Reset calls.
func (s *FakeSession) ResetCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resetCount
}

// CompactCount returns the number of accepted Compact calls.
func (s *FakeSession) CompactCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compactCnt
}

// Closed reports whether Close or GracefulClose has been called.
func (s *FakeSession) Closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// RunTurn executes the next scripted turn deterministically.
func (s *FakeSession) RunTurn(ctx context.Context, turn ryn.Turn) (*ryn.TurnResult, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ryn.NewError(ryn.ErrProcessExited, s.provider, "run_turn", "session is closed")
	}
	if s.activeTurn {
		s.mu.Unlock()
		return nil, ryn.NewError(ryn.ErrTurnActive, s.provider, "run_turn", "another turn is already active")
	}

	turnIdx := s.turnIndex
	s.turnIndex++
	var script ScriptedTurn
	if turnIdx < len(s.turns) {
		script = s.turns[turnIdx]
	}

	turnID := fmt.Sprintf("turn-%d", turnIdx+1)
	turnCtx, cancel := context.WithCancel(ctx)
	steerCh := make(chan string, 16)
	s.activeTurn = true
	s.activeID = turnID
	s.activeCancel = cancel
	s.steerCh = steerCh
	s.received = append(s.received, turn)
	s.mu.Unlock()

	defer func() {
		cancel()
		s.mu.Lock()
		s.activeTurn = false
		s.activeID = ""
		s.activeCancel = nil
		s.steerCh = nil
		s.mu.Unlock()
	}()

	startTime := time.Now().UTC()
	s.guardrails.ResetTurn()
	s.metrics.StartTurn(turnID, startTime)

	if s.observer != nil {
		s.observer.OnTurnStart(turnCtx, ryn.TurnInfo{
			SessionID: s.id,
			TurnID:    turnID,
			Provider:  s.provider,
			Model:     s.model,
		})
	}

	var textBuf strings.Builder
	var reasoningBuf strings.Builder
	var turnUsage ryn.Usage

	emit := func(ev ryn.Event) {
		s.mu.Lock()
		s.seq++
		seq := s.seq
		s.mu.Unlock()

		ev.Seq = seq
		if ev.Timestamp.IsZero() {
			ev.Timestamp = time.Now().UTC()
		}
		if ev.SessionID == "" {
			ev.SessionID = s.id
		}
		if ev.TurnID == "" {
			ev.TurnID = turnID
		}
		if ev.Provider == "" {
			ev.Provider = s.provider
		}
		if ev.Model == "" {
			ev.Model = s.model
		}

		if ev.Type == ryn.EventTextDelta {
			textBuf.WriteString(ev.Text)
		}
		if ev.Type == ryn.EventReasoningDelta {
			reasoningBuf.WriteString(ev.Text)
		}
		if ev.Usage != nil {
			turnUsage = *ev.Usage
		}

		s.metrics.ObserveEvent(ev)
		if s.recorder != nil {
			_ = s.recorder.RecordEvent(ev)
		}
		if s.observer != nil {
			s.observer.OnEvent(turnCtx, ev)
		}
		if turn.OnEvent != nil {
			turn.OnEvent(ev)
		}
	}

	emitFrame := func(frame ryn.RawFrame) {
		if frame.Timestamp.IsZero() {
			frame.Timestamp = time.Now().UTC()
		}
		if frame.SessionID == "" {
			frame.SessionID = s.id
		}
		if frame.TurnID == "" {
			frame.TurnID = turnID
		}
		if frame.Provider == "" {
			frame.Provider = s.provider
		}
		if frame.ByteLen == 0 {
			frame.ByteLen = len(frame.Payload)
		}
		if s.recorder != nil {
			_ = s.recorder.RecordFrame(frame)
		}
		if s.rawSink != nil {
			s.rawSink(frame)
		}
	}

	// Emit turn_started.
	emit(ryn.Event{
		Timestamp: startTime,
		Type:      ryn.EventTurnStarted,
	})

	// Emit scripted raw frames.
	for _, f := range script.RawFrames {
		emitFrame(f)
	}

	// Build event sequence from script.
	events := make([]ryn.Event, 0, len(script.Events)+3)
	hasText := false
	hasReasoning := false
	hasUsage := false
	for _, ev := range script.Events {
		if ev.Type == ryn.EventTurnStarted || ev.Type == ryn.EventTurnCompleted {
			continue
		}
		if ev.Type == ryn.EventTextDelta {
			hasText = true
		}
		if ev.Type == ryn.EventReasoningDelta {
			hasReasoning = true
		}
		if ev.Type == ryn.EventUsage {
			hasUsage = true
		}
		events = append(events, ev)
	}
	if !hasReasoning && script.Reasoning != "" {
		events = append(events, ryn.Event{Type: ryn.EventReasoningDelta, Text: script.Reasoning})
	}
	if !hasText && script.Text != "" {
		events = append(events, ryn.Event{Type: ryn.EventTextDelta, Text: script.Text})
	}
	if !hasUsage && (script.Usage.InputTokens > 0 || script.Usage.OutputTokens > 0 || script.Usage.ContextRatio > 0) {
		u := script.Usage
		events = append(events, ryn.Event{Type: ryn.EventUsage, Usage: &u})
	}

	var stopReason ryn.StopReason
	var runErr error

	drainSteers := func() {
		for {
			select {
			case msg := <-steerCh:
				if script.OnSteer != nil {
					for _, sev := range script.OnSteer(msg) {
						emit(sev)
					}
				} else {
					emit(ryn.Event{Type: ryn.EventTextDelta, Text: "[steer:" + msg + "]"})
				}
			default:
				return
			}
		}
	}

	// Process events with optional delay, cancellation, steers, and guardrails.
	for _, ev := range events {
		if script.Delay > 0 {
			timer := time.NewTimer(script.Delay)
			select {
			case <-turnCtx.Done():
				timer.Stop()
				if ctx.Err() != nil {
					if ctx.Err() == context.DeadlineExceeded {
						stopReason = ryn.StopReasonTimeout
						runErr = ryn.WrapError(ryn.ErrTimeout, s.provider, "run_turn", "turn timed out", ctx.Err())
					} else {
						stopReason = ryn.StopReasonAborted
						runErr = ryn.WrapError(ryn.ErrAborted, s.provider, "run_turn", "turn canceled", ctx.Err())
					}
				} else {
					stopReason = ryn.StopReasonAborted
					runErr = ryn.NewError(ryn.ErrAborted, s.provider, "run_turn", "turn aborted")
				}
				goto finish
			case <-timer.C:
			}
		}

		drainSteers()

		// Enforce tool call budget guardrail before emitting tool_started.
		if ev.Type == ryn.EventToolStarted {
			if sig := s.guardrails.OnToolCall(); sig != nil && sig.Abort {
				emit(ryn.Event{
					Type:      ryn.EventGuardrail,
					ErrorCode: sig.Code,
					Message:   sig.Message,
				})
				stopReason = ryn.StopReasonBudgetExceeded
				runErr = ryn.NewError(sig.Code, s.provider, "run_turn", sig.Message)
				goto finish
			}
		}

		emit(ev)

		// Evaluate context usage guardrails.
		if ev.Type == ryn.EventUsage && ev.Usage != nil {
			for _, sig := range s.guardrails.OnUsage(*ev.Usage) {
				emit(ryn.Event{
					Type:      ryn.EventGuardrail,
					ErrorCode: sig.Code,
					Message:   sig.Message,
				})
			}
		}
	}

	if script.WaitForAbort {
		for {
			select {
			case msg := <-steerCh:
				if script.OnSteer != nil {
					for _, sev := range script.OnSteer(msg) {
						emit(sev)
					}
				} else {
					emit(ryn.Event{Type: ryn.EventTextDelta, Text: "[steer:" + msg + "]"})
				}
			case <-turnCtx.Done():
				if ctx.Err() == context.DeadlineExceeded {
					stopReason = ryn.StopReasonTimeout
					runErr = ryn.WrapError(ryn.ErrTimeout, s.provider, "run_turn", "turn timed out", ctx.Err())
				} else {
					stopReason = ryn.StopReasonAborted
					runErr = ryn.NewError(ryn.ErrAborted, s.provider, "run_turn", "turn aborted")
				}
				goto finish
			}
		}
	}

	drainSteers()

	if script.Err != nil {
		runErr = script.Err
		stopReason = script.StopReason
		if stopReason == "" {
			stopReason = ryn.StopReasonError
		}
		emit(ryn.Event{
			Type:      ryn.EventError,
			ErrorCode: ryn.CodeOf(script.Err),
			Message:   ryn.RedactText(script.Err.Error()),
		})
	} else {
		stopReason = script.StopReason
		if stopReason == "" {
			stopReason = ryn.StopReasonEndTurn
		}
	}

finish:
	endTime := time.Now().UTC()
	var errCode ryn.ErrorCode
	if runErr != nil {
		errCode = ryn.CodeOf(runErr)
	}

	emit(ryn.Event{
		Timestamp:  endTime,
		Type:       ryn.EventTurnCompleted,
		StopReason: stopReason,
		ErrorCode:  errCode,
		Usage:      &turnUsage,
	})

	tm := s.metrics.EndTurn(endTime, stopReason, errCode)
	result := &ryn.TurnResult{
		SessionID:  s.id,
		TurnID:     turnID,
		Provider:   s.provider,
		Model:      s.model,
		Text:       textBuf.String(),
		Reasoning:  reasoningBuf.String(),
		StopReason: stopReason,
		Usage:      turnUsage,
		Metrics:    tm,
	}

	if s.observer != nil {
		s.observer.OnTurnEnd(ctx, result, runErr)
	}
	return result, runErr
}

// Steer injects an in-flight message into the active turn if supported.
func (s *FakeSession) Steer(_ context.Context, text string) (ryn.ControlResult, error) {
	if !s.caps.Steer {
		return ryn.ControlResult{
			Status: ryn.ControlRejected,
			Reason: "provider does not support steer",
		}, ryn.NewError(ryn.ErrUnsupportedCapability, s.provider, "steer", "provider does not support steer")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, s.provider, "steer", "session is closed")
	}
	if !s.activeTurn || s.steerCh == nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, s.provider, "steer", "no active turn to steer")
	}
	s.steers = append(s.steers, text)
	s.metrics.RecordSteer()
	select {
	case s.steerCh <- text:
	default:
	}
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Deliver steers if supported and a turn is active, otherwise queues the message.
func (s *FakeSession) Deliver(ctx context.Context, text string) (ryn.ControlResult, error) {
	s.mu.Lock()
	closed := s.closed
	canSteer := s.caps.Steer && s.activeTurn
	s.mu.Unlock()

	if closed {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, s.provider, "deliver", "session is closed")
	}
	if canSteer {
		return s.Steer(ctx, text)
	}
	s.mu.Lock()
	s.delivered = append(s.delivered, text)
	s.mu.Unlock()
	return ryn.ControlResult{Status: ryn.ControlQueued, Reason: "queued for next turn"}, nil
}

// Abort cancels the active turn if supported.
func (s *FakeSession) Abort(_ context.Context) (ryn.ControlResult, error) {
	if !s.caps.Abort {
		return ryn.ControlResult{
			Status: ryn.ControlRejected,
			Reason: "provider does not support abort",
		}, ryn.NewError(ryn.ErrUnsupportedCapability, s.provider, "abort", "provider does not support abort")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.activeTurn || s.activeCancel == nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, s.provider, "abort", "no active turn to abort")
	}
	s.metrics.RecordAbort()
	s.activeCancel()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Compact triggers context compaction if supported.
func (s *FakeSession) Compact(_ context.Context) (ryn.ControlResult, error) {
	if !s.caps.Compact {
		return ryn.ControlResult{
			Status: ryn.ControlRejected,
			Reason: "provider does not support compact",
		}, ryn.NewError(ryn.ErrUnsupportedCapability, s.provider, "compact", "provider does not support compact")
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, s.provider, "compact", "session is closed")
	}
	s.compactCnt++
	s.mu.Unlock()

	s.guardrails.ResetContext()
	s.metrics.RecordCompact()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Reset resets session turn index and guardrail context latches.
func (s *FakeSession) Reset(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ryn.NewError(ryn.ErrProcessExited, s.provider, "reset", "session is closed")
	}
	s.resetCount++
	s.guardrails.ResetContext()
	return nil
}

// GracefulClose closes the session cleanly and notifies Observer.
func (s *FakeSession) GracefulClose(ctx context.Context) error {
	return s.closeWithContext(ctx)
}

// Close closes the session immediately and notifies Observer.
func (s *FakeSession) Close() error {
	return s.closeWithContext(context.Background())
}

func (s *FakeSession) closeWithContext(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	cancel := s.activeCancel
	obs := s.observer
	info := s.sessionInfo()
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if obs != nil {
		obs.OnSessionClose(ctx, info, s.metrics.Snapshot())
	}
	return nil
}
