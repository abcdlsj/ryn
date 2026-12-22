// Package pi implements the native ryn adapter for Pi Coding Agent CLI
// via `pi --mode rpc` (custom JSONL RPC).
package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/adapter"
	"github.com/abcdlsj/ryn/isolation"
	"github.com/abcdlsj/ryn/proc"
	"github.com/abcdlsj/ryn/session"
)

const (
	defaultBin          = "pi"
	maxSessionFileBytes = 30 * 1024 * 1024 // 30 MiB rotation threshold
	rpcTimeout          = 30 * time.Second
	steerTimeout        = 15 * time.Second
	abortTimeout        = 5 * time.Second
	abortEndTimeout     = 3 * time.Second
	settleTimeout       = 3 * time.Second
	compactTimeout      = 60 * time.Second
	defaultGraceClose   = 2 * time.Second
	stderrTailLimit     = 2048
)

var sessionSeq atomic.Uint64

func init() {
	adapter.MustRegister(NewFactory())
}

// Capabilities returns the exact capabilities of the pi RPC adapter.
func Capabilities() ryn.Capabilities {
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
		MCPTransports:    []ryn.MCPTransport{ryn.MCPTransportStdio, ryn.MCPTransportHTTP},
		Skills:           true,
	}
}

// Factory implements ryn.AdapterFactory for ProviderPi.
type Factory struct{}

// NewFactory returns a new pi AdapterFactory.
func NewFactory() *Factory { return &Factory{} }

func (f *Factory) Provider() ryn.Provider         { return ryn.ProviderPi }
func (f *Factory) Capabilities() ryn.Capabilities { return Capabilities() }

func (f *Factory) Probe(ctx context.Context, commandPrefix ...string) ryn.ProbeResult {
	return adapter.ProbeBinary(ctx, ryn.ProviderPi, Capabilities(), defaultBin, []string{"--version"}, commandPrefix...)
}

func (f *Factory) Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	prep, err := isolation.Prepare(ryn.ProviderPi, cfg.Isolation, isolation.Options{
		MCPServers: cfg.MCPServers,
		SkillDirs:  cfg.SkillDirs,
	})
	if err != nil {
		return nil, err
	}

	id := fmt.Sprintf("pi-%d", sessionSeq.Add(1))
	s := &Session{
		id:         id,
		cfg:        cfg,
		caps:       Capabilities(),
		iso:        prep,
		metrics:    ryn.NewMetricsCollector(id, ryn.ProviderPi),
		guardrails: ryn.NewGuardrailTracker(cfg.Guardrails),
		closedCh:   make(chan struct{}),
	}
	if cfg.Observer != nil {
		cfg.Observer.OnSessionOpen(ctx, s.sessionInfo())
	}
	return s, nil
}

type activeTurn struct {
	rp     *piProcess
	turnID string
}

// Session drives a persistent `pi --mode rpc` subprocess.
type Session struct {
	mu sync.Mutex

	id         string
	cfg        ryn.Config
	caps       ryn.Capabilities
	iso        *isolation.PreparedIsolation
	metrics    *ryn.MetricsCollector
	guardrails *ryn.GuardrailTracker

	rp             *piProcess
	sessionFile    string
	resolvedModel  string
	sysPromptHash  string
	sysPromptFile  string
	prevInput      int64
	prevCached     int64
	prevOutput     int64
	turnCounter    uint64
	eventSeq       atomic.Uint64
	active         atomic.Pointer[activeTurn]
	deliveredMu    sync.Mutex
	deliveredQueue []string

	closeOnce sync.Once
	closedCh  chan struct{}
}

func (s *Session) activeModel() string {
	if s.resolvedModel != "" {
		return s.resolvedModel
	}
	return s.cfg.Model
}

func (s *Session) sessionInfo() ryn.SessionInfo {
	return ryn.SessionInfo{
		SessionID:    s.id,
		Provider:     ryn.ProviderPi,
		Model:        s.activeModel(),
		WorkDir:      s.cfg.WorkDir,
		Capabilities: s.caps,
	}
}

func (s *Session) ID() string                     { return s.id }
func (s *Session) Provider() ryn.Provider         { return ryn.ProviderPi }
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
		Provider:  ryn.ProviderPi,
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

func (s *Session) writeSystemPromptFileLocked(prompt string) (string, error) {
	s.removeSystemPromptFileLocked()
	if strings.TrimSpace(prompt) == "" {
		return "", nil
	}
	f, err := os.CreateTemp("", "ryn-pi-sysprompt-*.txt")
	if err != nil {
		return "", err
	}
	path := f.Name()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", err
	}
	if _, err := f.WriteString(prompt); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	s.sysPromptFile = path
	return path, nil
}

func (s *Session) removeSystemPromptFileLocked() {
	if s.sysPromptFile != "" {
		_ = os.Remove(s.sysPromptFile)
		s.sysPromptFile = ""
	}
}

func (s *Session) resolveResumeFileLocked(fp string) string {
	candidate := s.sessionFile
	if candidate == "" && s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
		dec, err := session.ResolveResume(s.cfg.SessionStore, ryn.ProviderPi, s.cfg.SessionKey, fp, session.ResumeFallback)
		if err == nil && dec.Action == session.ResumeActionUse {
			candidate = dec.ProviderSessionID
		}
	}
	if candidate == "" {
		return ""
	}
	// Check file existence and 30MB rotation limit.
	info, err := os.Stat(candidate)
	if err != nil || info.IsDir() || info.Size() > maxSessionFileBytes {
		s.sessionFile = ""
		if s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
			_ = s.cfg.SessionStore.Delete(s.cfg.SessionKey)
		}
		return ""
	}
	return candidate
}

func (s *Session) ensureStartedLocked(ctx context.Context, systemPrompt string) error {
	wantHash := session.HashSystemPrompt(systemPrompt)
	if s.rp != nil && !s.rp.exited() && s.sysPromptHash == wantHash {
		return nil
	}
	s.stopProcessLocked(0)
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderPi, "start", "session is closed")
	}

	sysFile, err := s.writeSystemPromptFileLocked(systemPrompt)
	if err != nil {
		return ryn.WrapError(ryn.ErrProcessStartFailed, ryn.ProviderPi, "start", "write system prompt file", err)
	}

	fp := session.FingerprintFromConfig(s.cfg, systemPrompt)
	resumeFile := s.resolveResumeFileLocked(fp)

	args := []string{"--mode", "rpc"}
	args = append(args, s.iso.ExtraArgs...)
	if strings.TrimSpace(s.cfg.Model) != "" {
		args = append(args, "--model", s.cfg.Model)
	}
	if strings.TrimSpace(s.cfg.Effort) != "" {
		args = append(args, "--thinking", s.cfg.Effort)
	}
	if sysFile != "" {
		args = append(args, "--system-prompt", sysFile)
	}
	if resumeFile != "" {
		args = append(args, "--session", resumeFile)
	}

	env := make(map[string]string, len(s.iso.Env)+len(s.cfg.Env))
	maps.Copy(env, s.iso.Env)
	maps.Copy(env, s.cfg.Env)

	p, err := proc.Start(context.Background(), proc.Spec{
		CommandPrefix: s.cfg.Command,
		DefaultBin:    defaultBin,
		Args:          args,
		WorkDir:       s.cfg.WorkDir,
		ExtraEnv:      env,
		EnvOptions: proc.EnvOptions{
			StripKeys: s.iso.StripEnvKeys,
		},
	})
	if err != nil {
		s.removeSystemPromptFileLocked()
		if errors.Is(err, proc.ErrBinaryNotFound) {
			return ryn.WrapError(ryn.ErrBinaryNotFound, ryn.ProviderPi, "start", "pi binary not found", err)
		}
		if errors.Is(err, proc.ErrWorkDirInvalid) {
			return ryn.WrapError(ryn.ErrWorkDirInvalid, ryn.ProviderPi, "start", "invalid workdir", err)
		}
		return ryn.WrapError(ryn.ErrProcessStartFailed, ryn.ProviderPi, "start", "failed to start pi rpc", err)
	}

	rp := newPiProcess(p, func(dir ryn.RawFrameDirection, data []byte) {
		var turnID string
		if h := s.active.Load(); h != nil {
			turnID = h.turnID
		}
		s.recordFrame(dir, turnID, data)
	})
	s.rp = rp

	// Strict model check & session file discovery via get_state.
	stateCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	data, err := rp.call(stateCtx, "get_state", nil)
	cancel()
	if err != nil {
		s.stopProcessLocked(0)
		return s.wrapProcessError("pi get_state failed", err, rp)
	}

	var st struct {
		SessionFile string `json:"sessionFile"`
		Model       *struct {
			Provider string `json:"provider"`
			ID       string `json:"id"`
		} `json:"model"`
	}
	_ = json.Unmarshal(data, &st)

	if err := s.checkModelStrict(st.Model); err != nil {
		s.stopProcessLocked(0)
		return err
	}
	if st.Model != nil && strings.TrimSpace(st.Model.ID) != "" {
		s.resolvedModel = strings.TrimSpace(st.Model.ID)
	}

	// Disable pi's internal auto-retry so retry policy stays solely with the ryn caller.
	// Older pi builds that do not implement set_auto_retry return an RPC error, which is
	// ignored as long as the subprocess remains alive and ctx is not canceled.
	retryCtx, cancelRetry := context.WithTimeout(ctx, rpcTimeout)
	_, retryErr := rp.call(retryCtx, "set_auto_retry", map[string]any{"enabled": false})
	cancelRetry()
	if retryErr != nil && (ctx.Err() != nil || rp.exited()) {
		s.stopProcessLocked(0)
		return s.wrapProcessError("pi set_auto_retry failed", retryErr, rp)
	}

	if st.SessionFile != "" {
		s.sessionFile = st.SessionFile
	} else if resumeFile != "" {
		s.sessionFile = resumeFile
	}
	s.sysPromptHash = wantHash
	if s.sessionFile != "" {
		_ = session.Save(s.cfg.SessionStore, s.cfg.SessionKey, s.sessionFile, fp)
	}
	return nil
}

func (s *Session) checkModelStrict(m *struct {
	Provider string `json:"provider"`
	ID       string `json:"id"`
}) error {
	want := strings.TrimSpace(s.cfg.Model)
	if want == "" {
		return nil
	}
	if m == nil || strings.TrimSpace(m.ID) == "" {
		return ryn.NewError(ryn.ErrModelMismatch, ryn.ProviderPi, "get_state",
			fmt.Sprintf("requested model %q but pi resolved no model", want))
	}
	gotID := strings.TrimSpace(m.ID)
	gotFull := strings.Trim(strings.TrimSpace(m.Provider)+"/"+gotID, "/")
	if strings.EqualFold(want, gotID) || strings.EqualFold(want, gotFull) {
		return nil
	}
	return ryn.NewError(ryn.ErrModelMismatch, ryn.ProviderPi, "get_state",
		fmt.Sprintf("requested model %q but pi resolved %q", want, gotFull))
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

// RunTurn executes a prompt turn on `pi --mode rpc`.
func (s *Session) RunTurn(ctx context.Context, turn ryn.Turn) (*ryn.TurnResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isClosed() {
		return nil, ryn.NewError(ryn.ErrProcessExited, ryn.ProviderPi, "run_turn", "session is closed")
	}
	if err := s.ensureStartedLocked(ctx, turn.SystemPrompt); err != nil {
		return nil, err
	}

	promptText := turn.Prompt
	if queued := s.drainDelivered(); queued != "" {
		if promptText != "" {
			promptText = queued + "\n\n" + promptText
		} else {
			promptText = queued
		}
	}

	rp := s.rp
	s.turnCounter++
	turnID := fmt.Sprintf("turn-%d", s.turnCounter)
	startTime := time.Now().UTC()

	q := newEventQueue()
	evFn := func(ev piEvent) { q.push(ev) }
	rp.onEvent.Store(&evFn)
	defer rp.onEvent.Store(nil)

	s.active.Store(&activeTurn{rp: rp, turnID: turnID})
	defer s.active.Store(nil)

	promptCtx, cancelPrompt := context.WithTimeout(ctx, rpcTimeout)
	promptData, err := rp.call(promptCtx, "prompt", map[string]any{"message": promptText})
	cancelPrompt()
	if err != nil {
		if ctx.Err() != nil {
			s.stopProcessLocked(0)
			code := ryn.ErrAborted
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				code = ryn.ErrTimeout
			}
			return nil, ryn.WrapError(code, ryn.ProviderPi, "prompt", "pi prompt canceled", ctx.Err())
		}
		if rp.exited() {
			s.stopProcessLocked(0)
			return nil, s.wrapProcessError("pi exited during prompt", err, rp)
		}
		// Recycle the subprocess on prompt RPC errors (e.g. "Agent is already processing")
		// or RPC timeouts so subsequent retries resume cleanly instead of looping on a stuck process.
		s.stopProcessLocked(0)
		return nil, ryn.WrapError(ryn.ErrProtocolError, ryn.ProviderPi, "prompt", "pi prompt failed", err)
	}

	var promptResp struct {
		Disposition string `json:"disposition"`
	}
	_ = json.Unmarshal(promptData, &promptResp)

	s.guardrails.ResetTurn()
	s.metrics.StartTurn(turnID, startTime)
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnTurnStart(ctx, ryn.TurnInfo{
			SessionID: s.id,
			TurnID:    turnID,
			Provider:  ryn.ProviderPi,
			Model:     s.activeModel(),
		})
	}

	var (
		textBuf       strings.Builder
		reasoningBuf  strings.Builder
		turnUsage     ryn.Usage
		toolStarts    = make(map[string]time.Time)
		budgetTripped bool
		budgetMsg     string
		aborted       bool
		agentErrMsg   string
		willRetry     bool
		settled       bool
		done          bool
	)

	if promptResp.Disposition == "handled" {
		settled = true
		done = true
	}

	emit := func(ev ryn.Event) {
		ev.Seq = s.nextSeq()
		if ev.Timestamp.IsZero() {
			ev.Timestamp = time.Now().UTC()
		}
		ev.SessionID = s.id
		ev.TurnID = turnID
		ev.Provider = ryn.ProviderPi
		if ev.Model == "" {
			ev.Model = s.activeModel()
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

	handleEvent := func(pe piEvent) {
		switch pe.Type {
		case "message_start", "message_end":
			var m struct {
				Message *struct {
					Model string `json:"model"`
				} `json:"message"`
			}
			if json.Unmarshal(pe.Raw, &m) == nil && m.Message != nil && strings.TrimSpace(m.Message.Model) != "" {
				s.resolvedModel = strings.TrimSpace(m.Message.Model)
			}

		case "message_update":
			var m struct {
				AssistantMessageEvent *struct {
					Type  string `json:"type"`
					Delta string `json:"delta"`
				} `json:"assistantMessageEvent"`
			}
			if json.Unmarshal(pe.Raw, &m) != nil || m.AssistantMessageEvent == nil {
				return
			}
			switch m.AssistantMessageEvent.Type {
			case "text_delta":
				if d := m.AssistantMessageEvent.Delta; d != "" {
					textBuf.WriteString(d)
					emit(ryn.Event{Type: ryn.EventTextDelta, Text: d})
				}
			case "thinking_delta":
				if d := m.AssistantMessageEvent.Delta; d != "" {
					reasoningBuf.WriteString(d)
					emit(ryn.Event{Type: ryn.EventReasoningDelta, Text: d})
				}
			}

		case "tool_execution_start":
			var m struct {
				ToolCallID string          `json:"toolCallId"`
				ToolName   string          `json:"toolName"`
				Args       json.RawMessage `json:"args"`
			}
			if json.Unmarshal(pe.Raw, &m) != nil {
				return
			}
			if sig := s.guardrails.OnToolCall(); sig != nil && sig.Abort && !budgetTripped {
				budgetTripped = true
				budgetMsg = sig.Message
				emit(ryn.Event{Type: ryn.EventGuardrail, ErrorCode: sig.Code, Message: sig.Message})
				go func() {
					aCtx, cancel := context.WithTimeout(context.Background(), abortTimeout)
					defer cancel()
					_, _ = rp.call(aCtx, "abort", nil)
				}()
				return
			}
			now := time.Now().UTC()
			if m.ToolCallID != "" {
				toolStarts[m.ToolCallID] = now
			}
			name := m.ToolName
			if name == "" {
				name = "tool"
			}
			emit(ryn.Event{
				Timestamp:  now,
				Type:       ryn.EventToolStarted,
				ToolCallID: m.ToolCallID,
				ToolName:   name,
				ToolInput:  ryn.RedactPreview(string(m.Args), 160),
			})

		case "tool_execution_end":
			var m struct {
				ToolCallID string          `json:"toolCallId"`
				ToolName   string          `json:"toolName"`
				IsError    bool            `json:"isError"`
				Result     json.RawMessage `json:"result"`
			}
			if json.Unmarshal(pe.Raw, &m) != nil {
				return
			}
			now := time.Now().UTC()
			var durMs int64
			if started, ok := toolStarts[m.ToolCallID]; ok {
				durMs = now.Sub(started).Milliseconds()
				delete(toolStarts, m.ToolCallID)
			}
			name := m.ToolName
			if name == "" {
				name = "tool"
			}
			var toolErr string
			if m.IsError {
				toolErr = ryn.RedactPreview(string(m.Result), 160)
				if toolErr == "" {
					toolErr = "tool error"
				}
			}
			emit(ryn.Event{
				Timestamp:  now,
				Type:       ryn.EventToolEnded,
				ToolCallID: m.ToolCallID,
				ToolName:   name,
				ToolError:  toolErr,
				DurationMs: durMs,
			})

		case "agent_end":
			var m struct {
				Aborted   bool   `json:"aborted"`
				Error     string `json:"error"`
				WillRetry bool   `json:"willRetry"`
				Messages  []struct {
					Role         string `json:"role"`
					StopReason   string `json:"stopReason"`
					ErrorMessage string `json:"errorMessage"`
				} `json:"messages"`
			}
			_ = json.Unmarshal(pe.Raw, &m)
			aborted = m.Aborted
			agentErrMsg = m.Error
			willRetry = m.WillRetry
			for i := len(m.Messages) - 1; i >= 0; i-- {
				msg := m.Messages[i]
				if msg.Role != "assistant" {
					continue
				}
				switch msg.StopReason {
				case "aborted":
					aborted = true
				case "error":
					if agentErrMsg == "" {
						agentErrMsg = strings.TrimSpace(msg.ErrorMessage)
						if agentErrMsg == "" {
							agentErrMsg = "pi agent ended with error"
						}
					}
				}
				break
			}
			done = true

		case "agent_settled":
			var m struct {
				Aborted bool `json:"aborted"`
			}
			if json.Unmarshal(pe.Raw, &m) == nil && m.Aborted {
				aborted = true
			}
			settled = true
			done = true
		}
	}

	var runErr error
	var stopReason ryn.StopReason

	for !done {
		if evs := q.drain(); len(evs) > 0 {
			for idx, ev := range evs {
				handleEvent(ev)
				if done {
					for _, rem := range evs[idx+1:] {
						if rem.Type == "agent_settled" {
							settled = true
						}
					}
					break
				}
			}
			continue
		}
		select {
		case <-q.signal:
		case <-ctx.Done():
			aCtx, cancel := context.WithTimeout(context.Background(), abortTimeout)
			_, abortErr := rp.call(aCtx, "abort", nil)
			cancel()
			if abortErr != nil || !waitTurnIdle(rp, q, abortEndTimeout) {
				s.stopProcessLocked(0)
			}
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				stopReason = ryn.StopReasonTimeout
				runErr = ryn.WrapError(ryn.ErrTimeout, ryn.ProviderPi, "run_turn", "turn timed out", ctx.Err())
			} else {
				stopReason = ryn.StopReasonAborted
				runErr = ryn.WrapError(ryn.ErrAborted, ryn.ProviderPi, "run_turn", "turn canceled", ctx.Err())
			}
			done = true
		case <-rp.done:
			s.stopProcessLocked(0)
			stopReason = ryn.StopReasonError
			runErr = s.wrapProcessError("pi process exited during turn", rp.readErr, rp)
			done = true
		}
	}

	// Ensure pi has finished post-run lifecycle (auto-retry / auto-compaction / settle)
	// before keeping the warm subprocess for the next turn; otherwise recycle it so
	// subsequent turns never collide with "Agent is already processing".
	if !rp.exited() && runErr == nil {
		if willRetry || (!settled && !waitProcessIdle(rp, q, settleTimeout)) {
			s.stopProcessLocked(0)
		}
	}

	// Query get_session_stats best-effort when alive.
	if !rp.exited() && runErr == nil {
		if u, ok := s.querySessionStats(ctx, rp); ok {
			turnUsage = u
			uCopy := u
			emit(ryn.Event{Type: ryn.EventUsage, Usage: &uCopy})
			for _, sig := range s.guardrails.OnUsage(u) {
				emit(ryn.Event{Type: ryn.EventGuardrail, ErrorCode: sig.Code, Message: sig.Message})
			}
		}
	}

	if runErr == nil {
		switch {
		case budgetTripped:
			stopReason = ryn.StopReasonBudgetExceeded
			runErr = ryn.NewError(ryn.ErrBudgetExceeded, ryn.ProviderPi, "run_turn", budgetMsg)
		case aborted:
			stopReason = ryn.StopReasonAborted
			runErr = ryn.NewError(ryn.ErrAborted, ryn.ProviderPi, "run_turn", "pi turn aborted")
		case agentErrMsg != "":
			stopReason = ryn.StopReasonError
			errCode := adapter.ClassifyUpstreamError(agentErrMsg)
			runErr = ryn.NewError(errCode, ryn.ProviderPi, "run_turn", agentErrMsg)
			emit(ryn.Event{Type: ryn.EventError, ErrorCode: errCode, Message: ryn.RedactText(agentErrMsg)})
		default:
			stopReason = ryn.StopReasonEndTurn
		}
	}

	endTime := time.Now().UTC()
	var errCode ryn.ErrorCode
	if runErr != nil {
		errCode = ryn.CodeOf(runErr)
	}
	uCopy := turnUsage
	emit(ryn.Event{
		Timestamp:  endTime,
		Type:       ryn.EventTurnCompleted,
		StopReason: stopReason,
		ErrorCode:  errCode,
		Usage:      &uCopy,
	})

	tm := s.metrics.EndTurn(endTime, stopReason, errCode)
	result := &ryn.TurnResult{
		SessionID:  s.id,
		TurnID:     turnID,
		Provider:   ryn.ProviderPi,
		Model:      s.activeModel(),
		Text:       textBuf.String(),
		Reasoning:  reasoningBuf.String(),
		StopReason: stopReason,
		Usage:      turnUsage,
		Metrics:    tm,
	}
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnTurnEnd(ctx, result, runErr)
	}
	return result, runErr
}

func (s *Session) querySessionStats(ctx context.Context, rp *piProcess) (ryn.Usage, bool) {
	sCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	raw, err := rp.call(sCtx, "get_session_stats", nil)
	if err != nil {
		return ryn.Usage{}, false
	}
	var st struct {
		ContextWindow int64 `json:"contextWindow"`
		ContextUsage  *struct {
			Tokens        int64 `json:"tokens"`
			ContextWindow int64 `json:"contextWindow"`
		} `json:"contextUsage"`
		Tokens struct {
			Input     int64 `json:"input"`
			CacheRead int64 `json:"cacheRead"`
			Output    int64 `json:"output"`
			Total     int64 `json:"total"`
		} `json:"tokens"`
	}
	if json.Unmarshal(raw, &st) != nil {
		return ryn.Usage{}, false
	}

	delta := func(cur int64, prev *int64) int64 {
		var d int64
		if cur >= *prev {
			d = cur - *prev
		} else {
			d = cur
		}
		*prev = cur
		return d
	}

	ctxWindow := st.ContextWindow
	ctxTokens := st.Tokens.Total
	if st.ContextUsage != nil {
		if st.ContextUsage.ContextWindow > 0 {
			ctxWindow = st.ContextUsage.ContextWindow
		}
		if st.ContextUsage.Tokens > 0 {
			ctxTokens = st.ContextUsage.Tokens
		}
	}

	u := ryn.Usage{
		InputTokens:         delta(st.Tokens.Input, &s.prevInput),
		CachedInputTokens:   delta(st.Tokens.CacheRead, &s.prevCached),
		OutputTokens:        delta(st.Tokens.Output, &s.prevOutput),
		ContextWindowTokens: ctxWindow,
	}
	if u.ContextWindowTokens > 0 && ctxTokens > 0 {
		u.ContextRatio = float64(ctxTokens) / float64(u.ContextWindowTokens)
	}
	if u.InputTokens == 0 && u.CachedInputTokens == 0 && u.OutputTokens == 0 && u.ContextWindowTokens == 0 {
		return ryn.Usage{}, false
	}
	return u, true
}

// Steer sends a `steer` RPC command to the active turn.
func (s *Session) Steer(ctx context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderPi, "steer", "session is closed")
	}
	h := s.active.Load()
	if h == nil || h.rp == nil || h.rp.exited() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderPi, "steer", "no active turn to steer")
	}
	sCtx, cancel := context.WithTimeout(ctx, steerTimeout)
	defer cancel()
	if _, err := h.rp.call(sCtx, "steer", map[string]any{"message": text}); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProtocolError, ryn.ProviderPi, "steer", "pi steer failed", err)
	}
	s.metrics.RecordSteer()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Deliver steers if active, otherwise queues text for the next turn.
func (s *Session) Deliver(ctx context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderPi, "deliver", "session is closed")
	}
	if s.active.Load() != nil {
		return s.Steer(ctx, text)
	}
	s.deliveredMu.Lock()
	s.deliveredQueue = append(s.deliveredQueue, text)
	s.deliveredMu.Unlock()
	return ryn.ControlResult{Status: ryn.ControlQueued, Reason: "queued for next turn"}, nil
}

// Abort sends an `abort` RPC command to cancel the active turn.
func (s *Session) Abort(ctx context.Context) (ryn.ControlResult, error) {
	h := s.active.Load()
	if h == nil || h.rp == nil || h.rp.exited() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderPi, "abort", "no active turn to abort")
	}
	aCtx, cancel := context.WithTimeout(ctx, abortTimeout)
	defer cancel()
	if _, err := h.rp.call(aCtx, "abort", nil); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProtocolError, ryn.ProviderPi, "abort", "pi abort failed", err)
	}
	s.metrics.RecordAbort()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Compact sends a `compact` RPC command when idle.
func (s *Session) Compact(ctx context.Context) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderPi, "compact", "session is closed")
	}
	if s.active.Load() != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "turn active"},
			ryn.NewError(ryn.ErrTurnActive, ryn.ProviderPi, "compact", "cannot compact while a turn is active")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rp == nil || s.rp.exited() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active process"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderPi, "compact", "no active pi process to compact")
	}

	cCtx, cancel := adapter.CompactContext(ctx, compactTimeout)
	defer cancel()
	if _, err := s.rp.call(cCtx, "compact", nil); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProtocolError, ryn.ProviderPi, "compact", "pi compact failed", err)
	}
	s.guardrails.ResetContext()
	s.metrics.RecordCompact()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Reset stops the subprocess, clears session state, and deletes persisted record.
func (s *Session) Reset(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderPi, "reset", "session is closed")
	}
	s.stopProcessLocked(0)
	s.removeSystemPromptFileLocked()
	s.sessionFile = ""
	s.sysPromptHash = ""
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
	s.stopProcessLocked(grace)
	s.removeSystemPromptFileLocked()
	s.mu.Unlock()
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnSessionClose(ctx, s.sessionInfo(), s.metrics.Snapshot())
	}
	return nil
}

func (s *Session) stopProcessLocked(grace time.Duration) {
	s.resolvedModel = ""
	s.prevInput = 0
	s.prevCached = 0
	s.prevOutput = 0
	if s.rp != nil {
		_ = s.rp.stop(grace)
		s.rp = nil
	}
}

// waitTurnIdle waits up to timeout after `abort` for the pi run to finish and settle.
// Returning false signals that the subprocess may still be processing and must be recycled.
func waitTurnIdle(rp *piProcess, q *eventQueue, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		evs := q.drain()
		for idx, ev := range evs {
			switch ev.Type {
			case "agent_settled":
				return true
			case "agent_end":
				var m struct {
					WillRetry bool `json:"willRetry"`
				}
				if json.Unmarshal(ev.Raw, &m) == nil && m.WillRetry {
					return false
				}
				for _, rem := range evs[idx+1:] {
					if rem.Type == "agent_settled" {
						return true
					}
				}
				remTimeout := time.Until(deadline)
				if remTimeout <= 0 {
					return false
				}
				return waitProcessIdle(rp, q, remTimeout)
			}
		}
		select {
		case <-q.signal:
		case <-rp.done:
			return false
		case <-timer.C:
			return false
		}
	}
}

// waitProcessIdle verifies that pi is no longer running a post-run loop (auto-retry,
// auto-compaction, or settle hooks) before returning the warm subprocess to idle.
// It supports both modern pi (`agent_settled` + `get_state.isStreaming`) and older
// pi builds that only emit `agent_end` (where `get_state` immediately reports idle).
func waitProcessIdle(rp *piProcess, q *eventQueue, timeout time.Duration) bool {
	if rp.exited() {
		return false
	}
	for _, ev := range q.drain() {
		if ev.Type == "agent_settled" {
			return true
		}
	}
	deadline := time.Now().Add(timeout)
	stateCtx, cancel := context.WithTimeout(context.Background(), timeout)
	raw, err := rp.call(stateCtx, "get_state", nil)
	cancel()
	if err != nil {
		return false
	}
	var st struct {
		IsStreaming  bool `json:"isStreaming"`
		IsCompacting bool `json:"isCompacting"`
	}
	if json.Unmarshal(raw, &st) != nil {
		return false
	}
	if !st.IsStreaming && !st.IsCompacting {
		return true
	}

	rem := time.Until(deadline)
	if rem <= 0 {
		return false
	}
	timer := time.NewTimer(rem)
	defer timer.Stop()
	for {
		for _, ev := range q.drain() {
			if ev.Type == "agent_settled" {
				return true
			}
		}
		select {
		case <-q.signal:
		case <-rp.done:
			return false
		case <-timer.C:
			return false
		}
	}
}

func (s *Session) wrapProcessError(msg string, err error, rp *piProcess) error {
	full := msg
	if err != nil {
		full += ": " + err.Error()
	}
	if rp != nil {
		if tail := rp.stderrTail(); tail != "" {
			full += "; stderr: " + tail
		}
	}
	return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderPi, "pi", full)
}

// --- Pi JSONL RPC process ---

type piResp struct {
	data json.RawMessage
	err  error
}

type piEvent struct {
	Type string
	Raw  json.RawMessage
}

type piProcess struct {
	proc    *proc.Process
	onFrame func(ryn.RawFrameDirection, []byte)

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendingMu sync.Mutex
	pending   map[string]chan piResp

	onEvent atomic.Pointer[func(piEvent)]

	stderrMu  sync.Mutex
	stderrBuf []byte

	done    chan struct{}
	readErr error
}

func newPiProcess(p *proc.Process, onFrame func(ryn.RawFrameDirection, []byte)) *piProcess {
	rp := &piProcess{
		proc:    p,
		onFrame: onFrame,
		pending: make(map[string]chan piResp),
		done:    make(chan struct{}),
	}
	go rp.readStderrLoop(p.Stderr())
	go rp.readStdoutLoop(p.Stdout())
	return rp
}

func (rp *piProcess) exited() bool {
	select {
	case <-rp.done:
		return true
	default:
		return false
	}
}

func (rp *piProcess) stop(grace time.Duration) error {
	err := rp.proc.KillGroup(grace)
	<-rp.done
	return err
}

func (rp *piProcess) call(ctx context.Context, cmdType string, fields map[string]any) (json.RawMessage, error) {
	id := "ryn-" + strconv.FormatInt(rp.nextID.Add(1), 10)
	ch := make(chan piResp, 1)
	rp.pendingMu.Lock()
	rp.pending[id] = ch
	rp.pendingMu.Unlock()
	defer func() {
		rp.pendingMu.Lock()
		delete(rp.pending, id)
		rp.pendingMu.Unlock()
	}()

	payload := map[string]any{
		"id":   id,
		"type": cmdType,
	}
	for k, v := range fields {
		payload[k] = v
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if rp.onFrame != nil {
		rp.onFrame(ryn.FrameIn, raw)
	}
	rp.writeMu.Lock()
	_, err = rp.proc.Stdin().Write(append(raw, '\n'))
	rp.writeMu.Unlock()
	if err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-rp.done:
		return nil, errors.New("pi rpc process exited")
	case r := <-ch:
		return r.data, r.err
	}
}

func (rp *piProcess) readStdoutLoop(r io.Reader) {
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

func (rp *piProcess) dispatchLine(raw []byte) {
	var env struct {
		Type    string          `json:"type"`
		ID      string          `json:"id"`
		Success bool            `json:"success"`
		Data    json.RawMessage `json:"data"`
		Error   string          `json:"error"`
	}
	if json.Unmarshal(raw, &env) != nil {
		return
	}
	if env.Type == "response" && env.ID != "" {
		rp.pendingMu.Lock()
		ch := rp.pending[env.ID]
		rp.pendingMu.Unlock()
		if ch == nil {
			return
		}
		if !env.Success {
			msg := env.Error
			if msg == "" {
				msg = "pi rpc command failed"
			}
			ch <- piResp{err: errors.New(msg)}
		} else {
			ch <- piResp{data: env.Data}
		}
		return
	}
	if env.Type != "" {
		if fn := rp.onEvent.Load(); fn != nil {
			cp := make([]byte, len(raw))
			copy(cp, raw)
			(*fn)(piEvent{Type: env.Type, Raw: cp})
		}
	}
}

func (rp *piProcess) readStderrLoop(r io.Reader) {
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

func (rp *piProcess) stderrTail() string {
	rp.stderrMu.Lock()
	defer rp.stderrMu.Unlock()
	return strings.TrimSpace(string(rp.stderrBuf))
}

type eventQueue struct {
	mu     sync.Mutex
	events []piEvent
	signal chan struct{}
}

func newEventQueue() *eventQueue {
	return &eventQueue{signal: make(chan struct{}, 1)}
}

func (q *eventQueue) push(ev piEvent) {
	q.mu.Lock()
	q.events = append(q.events, ev)
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

func (q *eventQueue) drain() []piEvent {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.events) == 0 {
		return nil
	}
	out := q.events
	q.events = nil
	return out
}
