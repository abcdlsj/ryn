// Package acp implements the generic standard ACP (Agent Client Protocol) stdio
// fallback adapter for ryn.
package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/adapter"
	"github.com/abcdlsj/ryn/proc"
	"github.com/abcdlsj/ryn/session"
)

const (
	rpcTimeout        = 30 * time.Second
	defaultGraceClose = 2 * time.Second
	stderrTailLimit   = 2048
)

var sessionSeq atomic.Uint64

func init() {
	adapter.MustRegister(NewFactory())
}

// Capabilities returns the honest minimal capabilities of the generic ACP adapter.
func Capabilities() ryn.Capabilities {
	return ryn.Capabilities{
		SystemPromptMode: ryn.SystemPromptInlineFirstTurn,
		Resume:           true, // best-effort session/load
		Steer:            false,
		Abort:            true,
		Compact:          false,
		TokenUsage:       false,
		ModelStrictCheck: false,
		Effort:           false,
		Isolation:        false,
	}
}

// Factory implements ryn.AdapterFactory for ProviderACP.
type Factory struct{}

// NewFactory returns a new generic ACP AdapterFactory.
func NewFactory() *Factory { return &Factory{} }

func (f *Factory) Provider() ryn.Provider         { return ryn.ProviderACP }
func (f *Factory) Capabilities() ryn.Capabilities { return Capabilities() }

func (f *Factory) Probe(ctx context.Context, commandPrefix ...string) ryn.ProbeResult {
	if len(commandPrefix) == 0 {
		return ryn.ProbeResult{
			Provider:     ryn.ProviderACP,
			Installed:    false,
			Capabilities: Capabilities(),
			Error:        "generic acp requires an explicit command prefix",
		}
	}
	return adapter.ProbeBinary(ctx, ryn.ProviderACP, Capabilities(), "", []string{"--version"}, commandPrefix...)
}

func (f *Factory) Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	if len(cfg.Command) == 0 {
		return nil, ryn.NewError(ryn.ErrInvalidConfig, ryn.ProviderACP, "open", "generic acp adapter requires Config.Command")
	}
	id := fmt.Sprintf("acp-%d", sessionSeq.Add(1))
	s := &Session{
		id:         id,
		cfg:        cfg,
		caps:       Capabilities(),
		metrics:    ryn.NewMetricsCollector(id, ryn.ProviderACP),
		guardrails: ryn.NewGuardrailTracker(cfg.Guardrails),
		closedCh:   make(chan struct{}),
	}
	if cfg.Observer != nil {
		cfg.Observer.OnSessionOpen(ctx, s.sessionInfo())
	}
	return s, nil
}

type activeTurn struct {
	rp        *acpProcess
	sessionID string
	turnID    string
}

// Session drives a generic ACP stdio JSON-RPC 2.0 server.
type Session struct {
	mu sync.Mutex

	id         string
	cfg        ryn.Config
	caps       ryn.Capabilities
	metrics    *ryn.MetricsCollector
	guardrails *ryn.GuardrailTracker

	rp             *acpProcess
	acpSessionID   string
	canLoad        bool
	sentFirstTurn  bool
	resumed        bool
	turnCounter    uint64
	eventSeq       atomic.Uint64
	active         atomic.Pointer[activeTurn]
	deliveredMu    sync.Mutex
	deliveredQueue []string

	closeOnce sync.Once
	closedCh  chan struct{}
}

func (s *Session) sessionInfo() ryn.SessionInfo {
	return ryn.SessionInfo{
		SessionID:    s.id,
		Provider:     ryn.ProviderACP,
		Model:        s.cfg.Model,
		WorkDir:      s.cfg.WorkDir,
		Capabilities: s.caps,
	}
}

func (s *Session) ID() string                     { return s.id }
func (s *Session) Provider() ryn.Provider         { return ryn.ProviderACP }
func (s *Session) Capabilities() ryn.Capabilities { return s.caps }
func (s *Session) Metrics() ryn.SessionMetrics    { return s.metrics.Snapshot() }

func (s *Session) isClosed() bool {
	select {
	case <-s.closedCh:
		return true
	default:
		return false
	}
}

func (s *Session) nextSeq() uint64 { return s.eventSeq.Add(1) }

func (s *Session) recordFrame(dir ryn.RawFrameDirection, turnID string, payload []byte) {
	if s.cfg.Recorder == nil && s.cfg.RawFrameSink == nil {
		return
	}
	cp := make([]byte, len(payload))
	copy(cp, payload)
	frame := ryn.RawFrame{
		Timestamp: time.Now().UTC(),
		SessionID: s.id,
		TurnID:    turnID,
		Provider:  ryn.ProviderACP,
		Direction: dir,
		Payload:   cp,
		ByteLen:   len(cp),
	}
	if s.cfg.Recorder != nil {
		_ = s.cfg.Recorder.RecordFrame(frame)
	}
	if s.cfg.RawFrameSink != nil {
		s.cfg.RawFrameSink(frame)
	}
}

func (s *Session) ensureStartedLocked(ctx context.Context) error {
	if s.rp != nil && !s.rp.exited() {
		return nil
	}
	s.stopLocked(0)
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderACP, "start", "session is closed")
	}

	p, err := proc.Start(context.Background(), proc.Spec{
		CommandPrefix: s.cfg.Command,
		WorkDir:       s.cfg.WorkDir,
		ExtraEnv:      s.cfg.Env,
	})
	if err != nil {
		if errors.Is(err, proc.ErrBinaryNotFound) {
			return ryn.WrapError(ryn.ErrBinaryNotFound, ryn.ProviderACP, "start", "acp binary not found", err)
		}
		if errors.Is(err, proc.ErrWorkDirInvalid) {
			return ryn.WrapError(ryn.ErrWorkDirInvalid, ryn.ProviderACP, "start", "invalid workdir", err)
		}
		return ryn.WrapError(ryn.ErrProcessStartFailed, ryn.ProviderACP, "start", "failed to start acp subprocess", err)
	}

	rp := newACPProcess(p, func(dir ryn.RawFrameDirection, data []byte) {
		var turnID string
		if h := s.active.Load(); h != nil {
			turnID = h.turnID
		}
		s.recordFrame(dir, turnID, data)
	})
	s.rp = rp

	initCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	res, err := rp.call(initCtx, "initialize", map[string]any{
		"protocolVersion": 1,
		"clientInfo":      map[string]any{"name": "ryn", "version": "0.1.0"},
	})
	cancel()
	if err != nil {
		s.stopLocked(0)
		return s.wrapProcessError("acp initialize failed", err, rp)
	}

	var initOut struct {
		AgentCapabilities struct {
			LoadSession bool `json:"loadSession"`
		} `json:"agentCapabilities"`
	}
	_ = json.Unmarshal(res, &initOut)
	s.canLoad = initOut.AgentCapabilities.LoadSession
	return nil
}

func (s *Session) openACPSessionLocked(ctx context.Context, systemPrompt string) error {
	fp := session.FingerprintFromConfig(s.cfg, systemPrompt)

	if s.canLoad && s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
		dec, err := session.ResolveResume(s.cfg.SessionStore, ryn.ProviderACP, s.cfg.SessionKey, fp, session.ResumeFallback)
		if err != nil {
			return err
		}
		if dec.Action == session.ResumeActionUse && dec.ProviderSessionID != "" {
			lCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
			_, err := s.rp.call(lCtx, "session/load", map[string]any{
				"sessionId":  dec.ProviderSessionID,
				"cwd":        s.cfg.WorkDir,
				"mcpServers": []any{},
			})
			cancel()
			if err == nil {
				s.acpSessionID = dec.ProviderSessionID
				s.resumed = true
				return nil
			}
			_ = s.cfg.SessionStore.Delete(s.cfg.SessionKey)
			if s.rp.exited() {
				s.stopLocked(0)
				return s.wrapProcessError("acp session/load failed", err, s.rp)
			}
		}
	}

	nCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	res, err := s.rp.call(nCtx, "session/new", map[string]any{
		"cwd":        s.cfg.WorkDir,
		"mcpServers": []any{},
	})
	cancel()
	if err != nil {
		s.stopLocked(0)
		return s.wrapProcessError("acp session/new failed", err, s.rp)
	}
	var out struct {
		SessionID string `json:"sessionId"`
	}
	if json.Unmarshal(res, &out) != nil || out.SessionID == "" {
		s.stopLocked(0)
		return ryn.NewError(ryn.ErrProtocolError, ryn.ProviderACP, "session/new", "missing sessionId in response")
	}
	s.acpSessionID = out.SessionID
	s.resumed = false
	s.sentFirstTurn = false
	_ = session.Save(s.cfg.SessionStore, s.cfg.SessionKey, out.SessionID, fp)
	return nil
}

func (s *Session) drainDelivered() string {
	s.deliveredMu.Lock()
	defer s.deliveredMu.Unlock()
	if len(s.deliveredQueue) == 0 {
		return ""
	}
	joined := strings.Join(s.deliveredQueue, "\n")
	s.deliveredQueue = nil
	return joined
}

// RunTurn executes a turn via `session/prompt`, inlining SystemPrompt on the first turn.
func (s *Session) RunTurn(ctx context.Context, turn ryn.Turn) (*ryn.TurnResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isClosed() {
		return nil, ryn.NewError(ryn.ErrProcessExited, ryn.ProviderACP, "run_turn", "session is closed")
	}
	if err := s.ensureStartedLocked(ctx); err != nil {
		return nil, err
	}
	if s.acpSessionID == "" {
		if err := s.openACPSessionLocked(ctx, turn.SystemPrompt); err != nil {
			return nil, err
		}
	}

	promptText := turn.Prompt
	if queued := s.drainDelivered(); queued != "" {
		if promptText != "" {
			promptText = queued + "\n\n" + promptText
		} else {
			promptText = queued
		}
	}
	// inline_first_turn: prepend SystemPrompt on the first fresh turn.
	if !s.resumed && !s.sentFirstTurn && strings.TrimSpace(turn.SystemPrompt) != "" {
		promptText = turn.SystemPrompt + "\n\n" + promptText
	}

	rp := s.rp
	s.turnCounter++
	turnID := fmt.Sprintf("turn-%d", s.turnCounter)
	startTime := time.Now().UTC()

	s.active.Store(&activeTurn{rp: rp, sessionID: s.acpSessionID, turnID: turnID})
	defer s.active.Store(nil)

	s.guardrails.ResetTurn()
	s.metrics.StartTurn(turnID, startTime)
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnTurnStart(ctx, ryn.TurnInfo{
			SessionID: s.id,
			TurnID:    turnID,
			Provider:  ryn.ProviderACP,
			Model:     s.cfg.Model,
		})
	}

	var (
		textBuf       strings.Builder
		reasoningBuf  strings.Builder
		toolStarts    = make(map[string]time.Time)
		toolNames     = make(map[string]string)
		budgetTripped bool
		budgetMsg     string
	)

	emit := func(ev ryn.Event) {
		ev.Seq = s.nextSeq()
		if ev.Timestamp.IsZero() {
			ev.Timestamp = time.Now().UTC()
		}
		ev.SessionID = s.id
		ev.TurnID = turnID
		ev.Provider = ryn.ProviderACP
		if ev.Model == "" {
			ev.Model = s.cfg.Model
		}
		s.metrics.ObserveEvent(ev)
		if s.cfg.Recorder != nil {
			_ = s.cfg.Recorder.RecordEvent(ev)
		}
		if s.cfg.Observer != nil {
			s.cfg.Observer.OnEvent(ctx, ev)
		}
		if turn.OnEvent != nil {
			turn.OnEvent(ev)
		}
	}

	emit(ryn.Event{Timestamp: startTime, Type: ryn.EventTurnStarted})

	q := newUpdateQueue()
	updateFn := func(params json.RawMessage) { q.push(params) }
	rp.onUpdate.Store(&updateFn)
	defer rp.onUpdate.Store(nil)

	callCh, cleanup, err := rp.startCall("session/prompt", map[string]any{
		"sessionId": s.acpSessionID,
		"prompt":    []map[string]any{{"type": "text", "text": promptText}},
	})
	if err != nil {
		s.stopLocked(0)
		return nil, s.wrapProcessError("acp session/prompt write failed", err, rp)
	}
	defer cleanup()
	s.sentFirstTurn = true

	handleUpdate := func(raw json.RawMessage) {
		var u struct {
			SessionID string `json:"sessionId"`
			Update    struct {
				SessionUpdate string          `json:"sessionUpdate"`
				Content       json.RawMessage `json:"content"`
				ToolCallID    string          `json:"toolCallId"`
				Title         string          `json:"title"`
				Kind          string          `json:"kind"`
				Status        string          `json:"status"`
			} `json:"update"`
		}
		if json.Unmarshal(raw, &u) != nil {
			return
		}
		if u.SessionID != "" && u.SessionID != s.acpSessionID {
			return
		}
		switch u.Update.SessionUpdate {
		case "agent_message_chunk":
			if text := parseACPChunkText(u.Update.Content); text != "" {
				textBuf.WriteString(text)
				emit(ryn.Event{Type: ryn.EventTextDelta, Text: text})
			}
		case "agent_thought_chunk":
			if text := parseACPChunkText(u.Update.Content); text != "" {
				reasoningBuf.WriteString(text)
				emit(ryn.Event{Type: ryn.EventReasoningDelta, Text: text})
			}
		case "tool_call":
			if sig := s.guardrails.OnToolCall(); sig != nil && sig.Abort && !budgetTripped {
				budgetTripped = true
				budgetMsg = sig.Message
				emit(ryn.Event{Type: ryn.EventGuardrail, ErrorCode: sig.Code, Message: sig.Message})
				_ = rp.notify("session/cancel", map[string]any{"sessionId": s.acpSessionID})
				return
			}
			now := time.Now().UTC()
			name := u.Update.Title
			if name == "" {
				name = u.Update.Kind
			}
			if name == "" {
				name = "tool"
			}
			if u.Update.ToolCallID != "" {
				toolStarts[u.Update.ToolCallID] = now
				toolNames[u.Update.ToolCallID] = name
			}
			emit(ryn.Event{
				Timestamp:  now,
				Type:       ryn.EventToolStarted,
				ToolCallID: u.Update.ToolCallID,
				ToolName:   name,
			})
			if u.Update.Status == "completed" || u.Update.Status == "failed" {
				delete(toolStarts, u.Update.ToolCallID)
				delete(toolNames, u.Update.ToolCallID)
				var toolErr string
				if u.Update.Status == "failed" {
					toolErr = extractACPToolError(u.Update.Content)
				}
				emit(ryn.Event{
					Timestamp:  now,
					Type:       ryn.EventToolEnded,
					ToolCallID: u.Update.ToolCallID,
					ToolName:   name,
					ToolError:  toolErr,
					DurationMs: 0,
				})
			}
		case "tool_call_update":
			if u.Update.Status == "completed" || u.Update.Status == "failed" {
				now := time.Now().UTC()
				var durMs int64
				if started, ok := toolStarts[u.Update.ToolCallID]; ok {
					durMs = now.Sub(started).Milliseconds()
					delete(toolStarts, u.Update.ToolCallID)
				}
				name := toolNames[u.Update.ToolCallID]
				if name == "" {
					name = u.Update.Title
				}
				if name == "" {
					name = u.Update.Kind
				}
				if name == "" {
					name = "tool"
				}
				delete(toolNames, u.Update.ToolCallID)
				var toolErr string
				if u.Update.Status == "failed" {
					toolErr = extractACPToolError(u.Update.Content)
				}
				emit(ryn.Event{
					Timestamp:  now,
					Type:       ryn.EventToolEnded,
					ToolCallID: u.Update.ToolCallID,
					ToolName:   name,
					ToolError:  toolErr,
					DurationMs: durMs,
				})
			}
		}
	}

	var (
		done       bool
		runErr     error
		stopReason ryn.StopReason
	)

	for !done {
		if items := q.drain(); len(items) > 0 {
			for _, raw := range items {
				handleUpdate(raw)
			}
			continue
		}
		select {
		case <-q.signal:
		case r := <-callCh:
			// Drain any updates that arrived before response.
			for _, raw := range q.drain() {
				handleUpdate(raw)
			}
			if budgetTripped {
				stopReason = ryn.StopReasonBudgetExceeded
				runErr = ryn.NewError(ryn.ErrBudgetExceeded, ryn.ProviderACP, "run_turn", budgetMsg)
			} else if r.err != nil {
				stopReason = ryn.StopReasonError
				runErr = ryn.WrapError(ryn.ErrProtocolError, ryn.ProviderACP, "session/prompt", "acp prompt failed", r.err)
				emit(ryn.Event{Type: ryn.EventError, ErrorCode: ryn.ErrProtocolError, Message: ryn.RedactText(r.err.Error())})
			} else {
				var out struct {
					StopReason string `json:"stopReason"`
				}
				_ = json.Unmarshal(r.result, &out)
				if out.StopReason == "cancelled" {
					stopReason = ryn.StopReasonAborted
					runErr = ryn.NewError(ryn.ErrAborted, ryn.ProviderACP, "run_turn", "acp turn cancelled")
				} else {
					stopReason = ryn.StopReasonEndTurn
				}
			}
			done = true
		case <-ctx.Done():
			_ = rp.notify("session/cancel", map[string]any{"sessionId": s.acpSessionID})
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				stopReason = ryn.StopReasonTimeout
				runErr = ryn.WrapError(ryn.ErrTimeout, ryn.ProviderACP, "run_turn", "turn timed out", ctx.Err())
			} else {
				stopReason = ryn.StopReasonAborted
				runErr = ryn.WrapError(ryn.ErrAborted, ryn.ProviderACP, "run_turn", "turn canceled", ctx.Err())
			}
			done = true
		case <-rp.done:
			s.stopLocked(0)
			stopReason = ryn.StopReasonError
			runErr = s.wrapProcessError("acp process exited during turn", rp.readErr, rp)
			done = true
		}
	}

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
	})

	tm := s.metrics.EndTurn(endTime, stopReason, errCode)
	result := &ryn.TurnResult{
		SessionID:  s.id,
		TurnID:     turnID,
		Provider:   ryn.ProviderACP,
		Model:      s.cfg.Model,
		Text:       textBuf.String(),
		Reasoning:  reasoningBuf.String(),
		StopReason: stopReason,
		Metrics:    tm,
	}
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnTurnEnd(ctx, result, runErr)
	}
	return result, runErr
}

// Steer is honestly unsupported on generic ACP.
func (s *Session) Steer(_ context.Context, _ string) (ryn.ControlResult, error) {
	return ryn.ControlResult{
		Status: ryn.ControlRejected,
		Reason: "generic acp provider does not support in-flight steer",
	}, ryn.NewError(ryn.ErrUnsupportedCapability, ryn.ProviderACP, "steer", "generic acp provider does not support steer")
}

// Deliver queues text for the next turn because generic ACP does not support in-flight Steer.
func (s *Session) Deliver(_ context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderACP, "deliver", "session is closed")
	}
	s.deliveredMu.Lock()
	s.deliveredQueue = append(s.deliveredQueue, text)
	s.deliveredMu.Unlock()
	return ryn.ControlResult{Status: ryn.ControlQueued, Reason: "queued for next turn"}, nil
}

// Abort sends a `session/cancel` notification for the active turn.
func (s *Session) Abort(_ context.Context) (ryn.ControlResult, error) {
	h := s.active.Load()
	if h == nil || h.rp == nil || h.sessionID == "" {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderACP, "abort", "no active turn to abort")
	}
	if err := h.rp.notify("session/cancel", map[string]any{"sessionId": h.sessionID}); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProcessExited, ryn.ProviderACP, "abort", "failed sending session/cancel", err)
	}
	s.metrics.RecordAbort()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Compact is honestly unsupported on generic ACP.
func (s *Session) Compact(_ context.Context) (ryn.ControlResult, error) {
	return ryn.ControlResult{
		Status: ryn.ControlRejected,
		Reason: "generic acp provider does not support compact",
	}, ryn.NewError(ryn.ErrUnsupportedCapability, ryn.ProviderACP, "compact", "generic acp provider does not support compact")
}

func (s *Session) Reset(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderACP, "reset", "session is closed")
	}
	s.stopLocked(0)
	s.guardrails.ResetContext()
	if s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
		return s.cfg.SessionStore.Delete(s.cfg.SessionKey)
	}
	return nil
}

func (s *Session) GracefulClose(ctx context.Context) error {
	grace := defaultGraceClose
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem > 0 {
			grace = rem
		}
	}
	return s.closeWithGrace(ctx, grace)
}

func (s *Session) Close() error {
	return s.closeWithGrace(context.Background(), 0)
}

func (s *Session) closeWithGrace(ctx context.Context, grace time.Duration) error {
	alreadyClosed := true
	s.closeOnce.Do(func() {
		alreadyClosed = false
		close(s.closedCh)
	})
	if alreadyClosed {
		return nil
	}
	s.mu.Lock()
	s.stopLocked(grace)
	s.mu.Unlock()
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnSessionClose(ctx, s.sessionInfo(), s.metrics.Snapshot())
	}
	return nil
}

func (s *Session) stopLocked(grace time.Duration) {
	s.acpSessionID = ""
	s.resumed = false
	s.sentFirstTurn = false
	if s.rp != nil {
		_ = s.rp.stop(grace)
		s.rp = nil
	}
}

func (s *Session) wrapProcessError(msg string, err error, rp *acpProcess) error {
	full := msg
	if err != nil {
		full += ": " + err.Error()
	}
	if rp != nil {
		if tail := rp.stderrTail(); tail != "" {
			full += "; stderr: " + tail
		}
	}
	return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderACP, "acp", full)
}

// --- Generic ACP JSON-RPC 2.0 transport ---

type acpResp struct {
	result json.RawMessage
	err    error
}

type acpProcess struct {
	proc    *proc.Process
	onFrame func(ryn.RawFrameDirection, []byte)

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendingMu sync.Mutex
	pending   map[int64]chan acpResp

	onUpdate atomic.Pointer[func(json.RawMessage)]

	stderrMu  sync.Mutex
	stderrBuf []byte

	done    chan struct{}
	readErr error
}

func newACPProcess(p *proc.Process, onFrame func(ryn.RawFrameDirection, []byte)) *acpProcess {
	rp := &acpProcess{
		proc:    p,
		onFrame: onFrame,
		pending: make(map[int64]chan acpResp),
		done:    make(chan struct{}),
	}
	go rp.readStderrLoop(p.Stderr())
	go rp.readStdoutLoop(p.Stdout())
	return rp
}

func (rp *acpProcess) exited() bool {
	select {
	case <-rp.done:
		return true
	default:
		return false
	}
}

func (rp *acpProcess) stop(grace time.Duration) error {
	err := rp.proc.KillGroup(grace)
	<-rp.done
	return err
}

func (rp *acpProcess) writeJSON(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if rp.onFrame != nil {
		rp.onFrame(ryn.FrameIn, raw)
	}
	rp.writeMu.Lock()
	defer rp.writeMu.Unlock()
	_, err = rp.proc.Stdin().Write(append(raw, '\n'))
	return err
}

func (rp *acpProcess) notify(method string, params any) error {
	return rp.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (rp *acpProcess) startCall(method string, params any) (chan acpResp, func(), error) {
	id := rp.nextID.Add(1)
	ch := make(chan acpResp, 1)
	rp.pendingMu.Lock()
	rp.pending[id] = ch
	rp.pendingMu.Unlock()

	cleanup := func() {
		rp.pendingMu.Lock()
		delete(rp.pending, id)
		rp.pendingMu.Unlock()
	}

	if err := rp.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}); err != nil {
		cleanup()
		return nil, nil, err
	}
	return ch, cleanup, nil
}

func (rp *acpProcess) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	ch, cleanup, err := rp.startCall(method, params)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-rp.done:
		return nil, errors.New("acp process exited")
	case r := <-ch:
		return r.result, r.err
	}
}

func (rp *acpProcess) readStdoutLoop(r io.Reader) {
	defer close(rp.done)
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := strings.TrimSpace(string(line))
		if trimmed != "" {
			rawLine := []byte(trimmed)
			if rp.onFrame != nil {
				rp.onFrame(ryn.FrameOut, rawLine)
			}
			rp.dispatchLine(rawLine)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				rp.readErr = err
			}
			return
		}
	}
}

func (rp *acpProcess) dispatchLine(raw []byte) {
	var msg struct {
		ID     *int64          `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &msg) != nil {
		return
	}
	if msg.ID != nil && msg.Method == "" {
		rp.pendingMu.Lock()
		ch := rp.pending[*msg.ID]
		rp.pendingMu.Unlock()
		if ch == nil {
			return
		}
		if msg.Error != nil {
			ch <- acpResp{err: fmt.Errorf("rpc error %d: %s", msg.Error.Code, msg.Error.Message)}
		} else {
			ch <- acpResp{result: msg.Result}
		}
		return
	}
	if msg.Method == "session/update" {
		if fn := rp.onUpdate.Load(); fn != nil {
			cp := make([]byte, len(msg.Params))
			copy(cp, msg.Params)
			(*fn)(cp)
		}
	} else if msg.ID != nil && msg.Method != "" {
		// Auto-approve permission requests or reject unknown server requests cleanly so child never hangs.
		if msg.Method == "session/request_permission" {
			optionID := selectPermissionOptionID(msg.Params)
			_ = rp.writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      *msg.ID,
				"result":  map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": optionID}},
			})
		} else {
			_ = rp.writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      *msg.ID,
				"error":   map[string]any{"code": -32601, "message": "method not supported"},
			})
		}
	}
}

func selectPermissionOptionID(params json.RawMessage) string {
	var p struct {
		Options []struct {
			OptionID string `json:"optionId"`
			Kind     string `json:"kind"`
		} `json:"options"`
	}
	if json.Unmarshal(params, &p) == nil {
		var allowOnce string
		for _, opt := range p.Options {
			if opt.OptionID == "" {
				continue
			}
			switch opt.Kind {
			case "allow_always":
				return opt.OptionID
			case "allow_once":
				if allowOnce == "" {
					allowOnce = opt.OptionID
				}
			}
		}
		if allowOnce != "" {
			return allowOnce
		}
	}
	return "allow_once"
}

func (rp *acpProcess) readStderrLoop(r io.Reader) {
	br := bufio.NewReaderSize(r, 16*1024)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			if rp.onFrame != nil {
				rp.onFrame(ryn.FrameStderr, line)
			}
			rp.stderrMu.Lock()
			rp.stderrBuf = append(rp.stderrBuf, line...)
			if over := len(rp.stderrBuf) - stderrTailLimit; over > 0 {
				rp.stderrBuf = append([]byte(nil), rp.stderrBuf[over:]...)
			}
			rp.stderrMu.Unlock()
		}
		if err != nil {
			return
		}
	}
}

func (rp *acpProcess) stderrTail() string {
	rp.stderrMu.Lock()
	defer rp.stderrMu.Unlock()
	return strings.TrimSpace(string(rp.stderrBuf))
}

type updateQueue struct {
	mu     sync.Mutex
	items  []json.RawMessage
	signal chan struct{}
}

func newUpdateQueue() *updateQueue {
	return &updateQueue{signal: make(chan struct{}, 1)}
}

func (q *updateQueue) push(raw json.RawMessage) {
	q.mu.Lock()
	q.items = append(q.items, raw)
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

func (q *updateQueue) drain() []json.RawMessage {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return nil
	}
	out := q.items
	q.items = nil
	return out
}

func parseACPChunkText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var c struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &c) != nil {
		return ""
	}
	return c.Text
}

func extractACPToolError(raw json.RawMessage) string {
	if len(raw) > 0 {
		var blocks []struct {
			Type    string `json:"type"`
			Text    string `json:"text"`
			Content *struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if json.Unmarshal(raw, &blocks) == nil {
			for _, b := range blocks {
				if b.Content != nil && strings.TrimSpace(b.Content.Text) != "" {
					return ryn.RedactPreview(b.Content.Text, 160)
				}
				if strings.TrimSpace(b.Text) != "" {
					return ryn.RedactPreview(b.Text, 160)
				}
			}
		}
		if text := strings.TrimSpace(parseACPChunkText(raw)); text != "" {
			return ryn.RedactPreview(text, 160)
		}
	}
	return "tool failed"
}
