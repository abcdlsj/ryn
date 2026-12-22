// Package claude implements the native ryn adapter for Anthropic Claude Code CLI
// via `claude -p --input-format stream-json --output-format stream-json --verbose`.
package claude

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
	defaultBin        = "claude"
	controlTimeout    = 15 * time.Second
	interruptTimeout  = 5 * time.Second
	compactTimeout    = 60 * time.Second
	defaultGraceClose = 2 * time.Second
	stderrTailLimit   = 2048
)

// Claude Code keeps running after a `result` frame when background tasks (Bash with
// run_in_background, Monitor, async subagents) are still pending: on completion it emits
// `task_notification` and starts a follow-up run on its own. RunTurn keeps the turn open
// across those follow-up runs so their output is not dropped.
var (
	// backgroundWaitLimit caps how long one turn waits for pending background tasks after a
	// result, so long-lived processes (dev servers, open-ended monitors) cannot pin the turn.
	backgroundWaitLimit = 30 * time.Minute
	// followUpGrace is how long to wait for a follow-up run after a result when a task
	// notification arrived during the run and may not have been consumed by it.
	followUpGrace = 2 * time.Second
)

var sessionSeq atomic.Uint64

func init() {
	adapter.MustRegister(NewFactory())
}

// Capabilities returns the exact capabilities of the claude stream-json adapter.
// ModelStrictCheck is honestly declared false because claude relies on CLI flags/env.
func Capabilities() ryn.Capabilities {
	return ryn.Capabilities{
		SystemPromptMode: ryn.SystemPromptReplace,
		Resume:           true,
		Steer:            true,
		Abort:            true,
		Compact:          true,
		TokenUsage:       true,
		ModelStrictCheck: false,
		Effort:           true,
		Isolation:        true,
		MCPTransports:    []ryn.MCPTransport{ryn.MCPTransportStdio, ryn.MCPTransportHTTP},
		Skills:           true,
		DisallowedTools:  true,
	}
}

// Factory implements ryn.AdapterFactory for ProviderClaude.
type Factory struct{}

// NewFactory returns a new claude AdapterFactory.
func NewFactory() *Factory { return &Factory{} }

func (f *Factory) Provider() ryn.Provider         { return ryn.ProviderClaude }
func (f *Factory) Capabilities() ryn.Capabilities { return Capabilities() }

func (f *Factory) Probe(ctx context.Context, commandPrefix ...string) ryn.ProbeResult {
	return adapter.ProbeBinary(ctx, ryn.ProviderClaude, Capabilities(), defaultBin, []string{"--version"}, commandPrefix...)
}

func (f *Factory) Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	prep, err := isolation.Prepare(ryn.ProviderClaude, cfg.Isolation, isolation.Options{
		MCPServers: cfg.MCPServers,
		SkillDirs:  cfg.SkillDirs,
	})
	if err != nil {
		return nil, err
	}

	id := fmt.Sprintf("claude-%d", sessionSeq.Add(1))
	s := &Session{
		id:         id,
		cfg:        cfg,
		caps:       Capabilities(),
		iso:        prep,
		metrics:    ryn.NewMetricsCollector(id, ryn.ProviderClaude),
		guardrails: ryn.NewGuardrailTracker(cfg.Guardrails),
		closedCh:   make(chan struct{}),
	}

	if cfg.Observer != nil {
		cfg.Observer.OnSessionOpen(ctx, s.sessionInfo())
	}
	return s, nil
}

type activeTurn struct {
	sp     *streamProcess
	turnID string

	abortOnce sync.Once
	aborted   chan struct{}
}

func (h *activeTurn) markAborted() { h.abortOnce.Do(func() { close(h.aborted) }) }

// Session drives a persistent `claude -p --input-format stream-json --output-format stream-json` subprocess.
type Session struct {
	mu sync.Mutex

	id         string
	cfg        ryn.Config
	caps       ryn.Capabilities
	iso        *isolation.PreparedIsolation
	metrics    *ryn.MetricsCollector
	guardrails *ryn.GuardrailTracker

	sp                *streamProcess
	providerSessionID string
	resolvedModel     string
	resumed           bool
	sysPromptHash     string
	sysPromptFile     string
	turnCounter       uint64
	eventSeq          atomic.Uint64
	active            atomic.Pointer[activeTurn]
	deliveredMu       sync.Mutex
	deliveredQueue    []string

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
		Provider:     ryn.ProviderClaude,
		Model:        s.activeModel(),
		WorkDir:      s.cfg.WorkDir,
		Capabilities: s.caps,
	}
}

func (s *Session) ID() string                     { return s.id }
func (s *Session) Provider() ryn.Provider         { return ryn.ProviderClaude }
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
		Provider:  ryn.ProviderClaude,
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
	f, err := os.CreateTemp("", "ryn-claude-sysprompt-*.txt")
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

func (s *Session) ensureStartedLocked(systemPrompt string) error {
	wantHash := session.HashSystemPrompt(systemPrompt)
	if s.sp != nil && !s.sp.exited() && s.sysPromptHash == wantHash {
		return nil
	}

	// Restart child cleanly if exited or system prompt changed.
	s.stopProcessLocked(0)
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderClaude, "start", "session is closed")
	}

	sysFile, err := s.writeSystemPromptFileLocked(systemPrompt)
	if err != nil {
		return ryn.WrapError(ryn.ErrProcessStartFailed, ryn.ProviderClaude, "start", "write system prompt file", err)
	}

	fp := session.FingerprintFromConfig(s.cfg, systemPrompt)
	resumeID := ""
	if s.providerSessionID != "" {
		resumeID = s.providerSessionID
	} else if s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
		dec, err := session.ResolveResume(s.cfg.SessionStore, ryn.ProviderClaude, s.cfg.SessionKey, fp, session.ResumeFallback)
		if err != nil {
			return err
		}
		if dec.Action == session.ResumeActionUse {
			resumeID = dec.ProviderSessionID
		}
	}

	args := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--permission-mode", "bypassPermissions",
	}
	args = append(args, s.iso.ExtraArgs...)
	if tools := nonEmpty(s.cfg.DisallowedTools); len(tools) > 0 {
		args = append(args, "--disallowedTools", strings.Join(tools, ","))
	}
	if strings.TrimSpace(s.cfg.Model) != "" {
		args = append(args, "--model", s.cfg.Model)
	}
	if strings.TrimSpace(s.cfg.Effort) != "" {
		args = append(args, "--effort", s.cfg.Effort)
	}
	if sysFile != "" {
		args = append(args, "--system-prompt-file", sysFile, "--system-prompt-snapshot", "off")
	}
	if resumeID != "" {
		args = append(args, "--resume", resumeID)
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
			return ryn.WrapError(ryn.ErrBinaryNotFound, ryn.ProviderClaude, "start", "claude binary not found", err)
		}
		if errors.Is(err, proc.ErrWorkDirInvalid) {
			return ryn.WrapError(ryn.ErrWorkDirInvalid, ryn.ProviderClaude, "start", "invalid workdir", err)
		}
		return ryn.WrapError(ryn.ErrProcessStartFailed, ryn.ProviderClaude, "start", "failed to start claude", err)
	}

	s.sp = newStreamProcess(p, func(dir ryn.RawFrameDirection, data []byte) {
		var turnID string
		if h := s.active.Load(); h != nil {
			turnID = h.turnID
		}
		s.recordFrame(dir, turnID, data)
	})
	s.sysPromptHash = wantHash
	s.resumed = resumeID != ""
	if resumeID != "" {
		s.providerSessionID = resumeID
	}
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

// RunTurn executes one turn over claude stream-json, retrying once cleanly if a
// resumed session turns out to be stale before the model produces output.
func (s *Session) RunTurn(ctx context.Context, turn ryn.Turn) (*ryn.TurnResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	res, err, staleResume := s.runTurnLocked(ctx, turn)
	if staleResume {
		s.metrics.RecordRetry()
		s.stopProcessLocked(0)
		s.providerSessionID = ""
		s.resumed = false
		if s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
			_ = s.cfg.SessionStore.Delete(s.cfg.SessionKey)
		}
		res, err, _ = s.runTurnLocked(ctx, turn)
	}
	return res, err
}

func (s *Session) runTurnLocked(ctx context.Context, turn ryn.Turn) (*ryn.TurnResult, error, bool) {
	if s.isClosed() {
		return nil, ryn.NewError(ryn.ErrProcessExited, ryn.ProviderClaude, "run_turn", "session is closed"), false
	}
	if err := s.ensureStartedLocked(turn.SystemPrompt); err != nil {
		return nil, err, false
	}

	promptText := turn.Prompt
	if queued := s.drainDelivered(); queued != "" {
		if promptText != "" {
			promptText = queued + "\n\n" + promptText
		} else {
			promptText = queued
		}
	}

	sp := s.sp
	s.turnCounter++
	turnID := fmt.Sprintf("turn-%d", s.turnCounter)
	startTime := time.Now().UTC()

	turnHandle := &activeTurn{sp: sp, turnID: turnID, aborted: make(chan struct{})}
	s.active.Store(turnHandle)
	defer s.active.Store(nil)

	q := newMsgQueue()
	msgFn := func(m streamMsg) {
		q.push(m)
	}
	sp.onMsg.Store(&msgFn)
	defer sp.onMsg.Store(nil)

	if err := sp.write(userMessage(promptText)); err != nil {
		s.stopProcessLocked(0)
		return nil, ryn.WrapError(ryn.ErrProcessExited, ryn.ProviderClaude, "run_turn", "write prompt failed", err), false
	}

	s.guardrails.ResetTurn()
	s.metrics.StartTurn(turnID, startTime)
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnTurnStart(ctx, ryn.TurnInfo{
			SessionID: s.id,
			TurnID:    turnID,
			Provider:  ryn.ProviderClaude,
			Model:     s.activeModel(),
		})
	}

	var (
		textBuf       strings.Builder
		reasoningBuf  strings.Builder
		sawModel      bool
		turnUsage     ryn.Usage
		toolStarts    = make(map[string]time.Time)
		toolNames     = make(map[string]string)
		budgetTripped bool
		budgetMsg     string
		done          bool
		finalResult   streamMsg

		// Background follow-up tracking (see backgroundWaitLimit).
		awaitingRun     bool      // a result arrived; waiting for a follow-up run
		notifiedThisRun bool      // task_notification seen since the current run started
		bgDeadline      time.Time // set on the first wait for background tasks
		graceC          <-chan time.Time
		bgTimer         *time.Timer
		abortC          = turnHandle.aborted
	)
	defer func() {
		if bgTimer != nil {
			bgTimer.Stop()
		}
	}()

	emit := func(ev ryn.Event) {
		ev.Seq = s.nextSeq()
		if ev.Timestamp.IsZero() {
			ev.Timestamp = time.Now().UTC()
		}
		ev.SessionID = s.id
		ev.TurnID = turnID
		ev.Provider = ryn.ProviderClaude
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

	emit(ryn.Event{
		Timestamp: startTime,
		Type:      ryn.EventTurnStarted,
	})

	handleMsg := func(m streamMsg) {
		switch m.Type {
		case "system":
			if m.Subtype == "init" && strings.TrimSpace(m.Model) != "" {
				s.resolvedModel = strings.TrimSpace(m.Model)
			}
			if m.Subtype == "api_retry" {
				s.metrics.RecordRetry()
			}
			switch m.Subtype {
			case "init":
				// A new run consumes every notification queued before it.
				if awaitingRun && textBuf.Len() > 0 {
					textBuf.WriteString("\n\n")
				}
				awaitingRun = false
				notifiedThisRun = false
				graceC = nil
			case "task_notification":
				notifiedThisRun = true
			}

		case "assistant":
			sawModel = true
			var msg struct {
				Model   string `json:"model"`
				Content []struct {
					Type     string          `json:"type"`
					Text     string          `json:"text"`
					Thinking string          `json:"thinking"`
					ID       string          `json:"id"`
					Name     string          `json:"name"`
					Input    json.RawMessage `json:"input"`
				} `json:"content"`
			}
			if json.Unmarshal(m.Message, &msg) != nil {
				return
			}
			if strings.TrimSpace(msg.Model) != "" {
				s.resolvedModel = strings.TrimSpace(msg.Model)
			}
			for _, block := range msg.Content {
				switch block.Type {
				case "text":
					if block.Text != "" {
						textBuf.WriteString(block.Text)
						emit(ryn.Event{Type: ryn.EventTextDelta, Text: block.Text})
					}
				case "thinking":
					if block.Thinking != "" {
						reasoningBuf.WriteString(block.Thinking)
						emit(ryn.Event{Type: ryn.EventReasoningDelta, Text: block.Thinking})
					}
				case "tool_use":
					if sig := s.guardrails.OnToolCall(); sig != nil && sig.Abort && !budgetTripped {
						budgetTripped = true
						budgetMsg = sig.Message
						emit(ryn.Event{
							Type:      ryn.EventGuardrail,
							ErrorCode: sig.Code,
							Message:   sig.Message,
						})
						go func() {
							iCtx, cancel := context.WithTimeout(context.Background(), interruptTimeout)
							defer cancel()
							_, _ = sp.control(iCtx, "interrupt", nil)
						}()
						return
					}
					name := block.Name
					if name == "" {
						name = "tool"
					}
					now := time.Now().UTC()
					if block.ID != "" {
						toolStarts[block.ID] = now
						toolNames[block.ID] = name
					}
					emit(ryn.Event{
						Timestamp:  now,
						Type:       ryn.EventToolStarted,
						ToolCallID: block.ID,
						ToolName:   name,
						ToolInput:  ryn.RedactPreview(string(block.Input), 160),
					})
				}
			}

		case "user":
			var msg struct {
				Content json.RawMessage `json:"content"`
			}
			if json.Unmarshal(m.Message, &msg) != nil {
				return
			}
			var blocks []struct {
				Type      string          `json:"type"`
				ToolUseID string          `json:"tool_use_id"`
				IsError   bool            `json:"is_error"`
				Content   json.RawMessage `json:"content"`
			}
			if json.Unmarshal(msg.Content, &blocks) != nil {
				return
			}
			for _, b := range blocks {
				if b.Type != "tool_result" || b.ToolUseID == "" {
					continue
				}
				now := time.Now().UTC()
				var durMs int64
				if started, ok := toolStarts[b.ToolUseID]; ok {
					durMs = now.Sub(started).Milliseconds()
					delete(toolStarts, b.ToolUseID)
				}
				name := toolNames[b.ToolUseID]
				if name == "" {
					name = "tool"
				}
				delete(toolNames, b.ToolUseID)
				var toolErr string
				if b.IsError {
					toolErr = ryn.RedactPreview(string(b.Content), 160)
					if toolErr == "" {
						toolErr = "tool error"
					}
				}
				emit(ryn.Event{
					Timestamp:  now,
					Type:       ryn.EventToolEnded,
					ToolCallID: b.ToolUseID,
					ToolName:   name,
					ToolError:  toolErr,
					DurationMs: durMs,
				})
			}

		case "result":
			finalResult = m
			addResultUsage(&turnUsage, m.Usage)
			notified := notifiedThisRun
			notifiedThisRun = false
			if m.IsError || budgetTripped {
				done = true
				return
			}
			now := time.Now()
			if sp.backgroundTasks() > 0 {
				if bgDeadline.IsZero() {
					bgDeadline = now.Add(backgroundWaitLimit)
				}
				if remaining := bgDeadline.Sub(now); remaining > 0 {
					awaitingRun = true
					if bgTimer == nil {
						bgTimer = time.NewTimer(remaining)
					}
					return
				}
			}
			if notified {
				awaitingRun = true
				graceC = time.After(followUpGrace)
				return
			}
			done = true
		}
	}

	var runErr error
	var stopReason ryn.StopReason

	for !done {
		if msgs := q.drain(); len(msgs) > 0 {
			for _, m := range msgs {
				handleMsg(m)
				if done {
					break
				}
			}
			continue
		}
		var bgC <-chan time.Time
		if bgTimer != nil && awaitingRun {
			bgC = bgTimer.C
		}
		select {
		case <-q.signal:
		case <-graceC:
			if awaitingRun {
				done = true
			}
			graceC = nil
		case <-bgC:
			// Wait limit reached with background tasks still pending; end the turn normally.
			done = true
		case <-abortC:
			if awaitingRun {
				// No run in progress, so interrupt yields no result frame; end here.
				stopReason = ryn.StopReasonAborted
				runErr = ryn.NewError(ryn.ErrAborted, ryn.ProviderClaude, "run_turn", "turn aborted while waiting for background tasks")
				done = true
			}
			abortC = nil
		case <-ctx.Done():
			iCtx, cancel := context.WithTimeout(context.Background(), interruptTimeout)
			_, _ = sp.control(iCtx, "interrupt", nil)
			cancel()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				stopReason = ryn.StopReasonTimeout
				runErr = ryn.WrapError(ryn.ErrTimeout, ryn.ProviderClaude, "run_turn", "turn timed out", ctx.Err())
			} else {
				stopReason = ryn.StopReasonAborted
				runErr = ryn.WrapError(ryn.ErrAborted, ryn.ProviderClaude, "run_turn", "turn canceled", ctx.Err())
			}
			done = true
		case <-sp.done:
			if s.resumed && !sawModel {
				return nil, nil, true
			}
			s.stopProcessLocked(0)
			stopReason = ryn.StopReasonError
			runErr = s.wrapProcessError("claude exited during turn", sp.readErr, sp)
			done = true
		}
	}

	// Handle stale resume reported via result frame before model ran.
	if runErr == nil && !budgetTripped && finalResult.IsError && s.resumed && !sawModel &&
		strings.Contains(strings.ToLower(finalResult.errorText()), "no conversation found") {
		return nil, nil, true
	}

	if finalResult.SessionID != "" {
		s.providerSessionID = finalResult.SessionID
		fp := session.FingerprintFromConfig(s.cfg, turn.SystemPrompt)
		_ = session.Save(s.cfg.SessionStore, s.cfg.SessionKey, finalResult.SessionID, fp)
	}

	// Best-effort query get_context_usage when alive to populate context window ratio.
	if !sp.exited() && runErr == nil {
		if cu, ok := s.queryContextUsage(ctx, sp); ok {
			if cu.MaxTokens > 0 {
				turnUsage.ContextWindowTokens = cu.MaxTokens
				if cu.TotalTokens > 0 {
					turnUsage.ContextRatio = float64(cu.TotalTokens) / float64(cu.MaxTokens)
				}
			}
		}
	}

	if turnUsage.InputTokens > 0 || turnUsage.OutputTokens > 0 || turnUsage.ContextWindowTokens > 0 {
		uCopy := turnUsage
		emit(ryn.Event{Type: ryn.EventUsage, Usage: &uCopy})
		for _, sig := range s.guardrails.OnUsage(turnUsage) {
			emit(ryn.Event{
				Type:      ryn.EventGuardrail,
				ErrorCode: sig.Code,
				Message:   sig.Message,
			})
		}
	}

	// Fallback text if result carries Result text and no assistant text blocks were emitted.
	if textBuf.Len() == 0 && !finalResult.IsError && finalResult.Result != "" {
		textBuf.WriteString(finalResult.Result)
		emit(ryn.Event{Type: ryn.EventTextDelta, Text: finalResult.Result})
	}

	if runErr == nil {
		switch {
		case budgetTripped:
			stopReason = ryn.StopReasonBudgetExceeded
			runErr = ryn.NewError(ryn.ErrBudgetExceeded, ryn.ProviderClaude, "run_turn", budgetMsg)
		case finalResult.IsError:
			msg := finalResult.errorText()
			if strings.Contains(strings.ToLower(msg), "interrupt") || strings.Contains(strings.ToLower(msg), "abort") {
				stopReason = ryn.StopReasonAborted
				runErr = ryn.NewError(ryn.ErrAborted, ryn.ProviderClaude, "run_turn", msg)
			} else {
				stopReason = ryn.StopReasonError
				code := adapter.ClassifyUpstreamError(msg)
				runErr = ryn.NewError(code, ryn.ProviderClaude, "run_turn", msg)
				emit(ryn.Event{Type: ryn.EventError, ErrorCode: code, Message: ryn.RedactText(msg)})
			}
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
		Provider:   ryn.ProviderClaude,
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
	return result, runErr, false
}

type contextUsageResp struct {
	TotalTokens int64 `json:"totalTokens"`
	MaxTokens   int64 `json:"maxTokens"`
}

func (s *Session) queryContextUsage(ctx context.Context, sp *streamProcess) (contextUsageResp, bool) {
	cCtx, cancel := context.WithTimeout(ctx, controlTimeout)
	defer cancel()
	raw, err := sp.control(cCtx, "get_context_usage", nil)
	if err != nil {
		return contextUsageResp{}, false
	}
	var out contextUsageResp
	if json.Unmarshal(raw, &out) != nil || out.MaxTokens <= 0 {
		return contextUsageResp{}, false
	}
	return out, true
}

// Steer writes a user frame onto stdin during an active turn.
func (s *Session) Steer(_ context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderClaude, "steer", "session is closed")
	}
	h := s.active.Load()
	if h == nil || h.sp == nil || h.sp.exited() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderClaude, "steer", "no active turn to steer")
	}
	if err := h.sp.write(userMessage(text)); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProcessExited, ryn.ProviderClaude, "steer", "failed writing steer frame", err)
	}
	s.metrics.RecordSteer()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Deliver steers if a turn is active, otherwise queues text for the next RunTurn.
func (s *Session) Deliver(ctx context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderClaude, "deliver", "session is closed")
	}
	if s.active.Load() != nil {
		return s.Steer(ctx, text)
	}
	s.deliveredMu.Lock()
	s.deliveredQueue = append(s.deliveredQueue, text)
	s.deliveredMu.Unlock()
	return ryn.ControlResult{Status: ryn.ControlQueued, Reason: "queued for next turn"}, nil
}

// Abort sends a `control_request` with subtype `interrupt` to stop the active turn.
func (s *Session) Abort(ctx context.Context) (ryn.ControlResult, error) {
	h := s.active.Load()
	if h == nil || h.sp == nil || h.sp.exited() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderClaude, "abort", "no active turn to abort")
	}
	// Mark first: a turn waiting for background tasks has no run to interrupt, and claude may
	// reject the interrupt in that state.
	h.markAborted()
	aCtx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	if _, err := h.sp.control(aCtx, "interrupt", nil); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProtocolError, ryn.ProviderClaude, "abort", "claude interrupt failed", err)
	}
	s.metrics.RecordAbort()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Compact runs `/compact` over stdin when the session is idle.
func (s *Session) Compact(ctx context.Context) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderClaude, "compact", "session is closed")
	}
	if s.active.Load() != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "turn active"},
			ryn.NewError(ryn.ErrTurnActive, ryn.ProviderClaude, "compact", "cannot compact while a turn is active")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sp == nil || s.sp.exited() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active session"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderClaude, "compact", "no active claude process to compact")
	}

	sp := s.sp
	q := newMsgQueue()
	fn := func(m streamMsg) { q.push(m) }
	sp.onMsg.Store(&fn)
	defer sp.onMsg.Store(nil)

	if err := sp.write(userMessage("/compact")); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProcessExited, ryn.ProviderClaude, "compact", "write /compact failed", err)
	}

	cCtx, cancel := adapter.CompactContext(ctx, compactTimeout)
	defer cancel()

	sawCompact := false
	for {
		if msgs := q.drain(); len(msgs) > 0 {
			for _, m := range msgs {
				if m.Type == "system" && m.Subtype == "compact_boundary" {
					sawCompact = true
				}
				if m.Type == "result" {
					if m.IsError && !sawCompact {
						return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(m.errorText())},
							ryn.NewError(ryn.ErrProtocolError, ryn.ProviderClaude, "compact", m.errorText())
					}
					s.guardrails.ResetContext()
					s.metrics.RecordCompact()
					return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
				}
			}
			continue
		}
		select {
		case <-q.signal:
		case <-cCtx.Done():
			return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "compact timed out"},
				ryn.WrapError(ryn.ErrTimeout, ryn.ProviderClaude, "compact", "claude compact timed out", cCtx.Err())
		case <-sp.done:
			return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "process exited"},
				ryn.NewError(ryn.ErrProcessExited, ryn.ProviderClaude, "compact", "claude process exited during compact")
		}
	}
}

// Reset stops the subprocess, removes temp prompt files, and deletes stored session state.
func (s *Session) Reset(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderClaude, "reset", "session is closed")
	}
	s.stopProcessLocked(0)
	s.removeSystemPromptFileLocked()
	s.providerSessionID = ""
	s.resumed = false
	s.sysPromptHash = ""
	s.guardrails.ResetContext()
	if s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
		return s.cfg.SessionStore.Delete(s.cfg.SessionKey)
	}
	return nil
}

// GracefulClose terminates the subprocess group gracefully and cleans up temp files.
func (s *Session) GracefulClose(ctx context.Context) error {
	grace := defaultGraceClose
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem > 0 {
			grace = rem
		}
	}
	return s.closeWithGrace(ctx, grace)
}

// Close terminates the subprocess group immediately and cleans up temp files.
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
	if s.sp != nil {
		_ = s.sp.stop(grace)
		s.sp = nil
	}
}

func (s *Session) wrapProcessError(msg string, err error, sp *streamProcess) error {
	full := msg
	if err != nil {
		full += ": " + err.Error()
	}
	if sp != nil {
		if tail := sp.stderrTail(); tail != "" {
			full += "; stderr: " + tail
		}
	}
	return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderClaude, "claude", full)
}

// --- Stream-JSON protocol helpers ---

func userMessage(text string) map[string]any {
	return map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": []map[string]any{{"type": "text", "text": text}},
		},
	}
}

// addResultUsage accumulates one result frame's usage; a turn spanning follow-up runs
// reports the sum.
func addResultUsage(u *ryn.Usage, su *streamUsage) {
	if su == nil {
		return
	}
	u.InputTokens += su.InputTokens
	u.CachedInputTokens += su.CacheReadInputTokens + su.CacheCreationInputTokens
	u.CacheWriteInputTokens += su.CacheCreationInputTokens
	u.OutputTokens += su.OutputTokens
}

type streamUsage struct {
	InputTokens              int64 `json:"input_tokens"`
	OutputTokens             int64 `json:"output_tokens"`
	CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
}

type streamMsg struct {
	Type            string            `json:"type"`
	Subtype         string            `json:"subtype"`
	SessionID       string            `json:"session_id"`
	Model           string            `json:"model"`
	ParentToolUseID *string           `json:"parent_tool_use_id"`
	Message         json.RawMessage   `json:"message"`
	IsError         bool              `json:"is_error"`
	Result          string            `json:"result"`
	Errors          []string          `json:"errors"`
	Usage           *streamUsage      `json:"usage"`
	Tasks           []json.RawMessage `json:"tasks"`
	RequestID       string            `json:"request_id"`
	Response        *struct {
		Subtype   string          `json:"subtype"`
		RequestID string          `json:"request_id"`
		Response  json.RawMessage `json:"response"`
		Error     string          `json:"error"`
	} `json:"response"`
}

func (m streamMsg) errorText() string {
	if len(m.Errors) > 0 {
		return strings.Join(m.Errors, "; ")
	}
	if m.Result != "" {
		return m.Result
	}
	if m.Subtype != "" {
		return "claude result " + m.Subtype
	}
	return "claude turn failed"
}

type controlResp struct {
	data json.RawMessage
	err  error
}

type streamProcess struct {
	proc    *proc.Process
	onFrame func(ryn.RawFrameDirection, []byte)

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendingMu sync.Mutex
	pending   map[string]chan controlResp

	onMsg atomic.Pointer[func(streamMsg)]

	// bgTasks mirrors the latest `background_tasks_changed` list length. It is tracked for the
	// process lifetime, including between turns.
	bgTasks atomic.Int32

	stderrMu  sync.Mutex
	stderrBuf []byte

	done    chan struct{}
	readErr error
}

func newStreamProcess(p *proc.Process, onFrame func(ryn.RawFrameDirection, []byte)) *streamProcess {
	sp := &streamProcess{
		proc:    p,
		onFrame: onFrame,
		pending: make(map[string]chan controlResp),
		done:    make(chan struct{}),
	}
	go sp.readStderrLoop(p.Stderr())
	go sp.readStdoutLoop(p.Stdout())
	return sp
}

func (sp *streamProcess) backgroundTasks() int { return int(sp.bgTasks.Load()) }

func (sp *streamProcess) exited() bool {
	select {
	case <-sp.done:
		return true
	default:
		return false
	}
}

func (sp *streamProcess) stop(grace time.Duration) error {
	err := sp.proc.KillGroup(grace)
	<-sp.done
	return err
}

func (sp *streamProcess) write(msg any) error {
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if sp.onFrame != nil {
		sp.onFrame(ryn.FrameIn, raw)
	}
	sp.writeMu.Lock()
	defer sp.writeMu.Unlock()
	_, err = sp.proc.Stdin().Write(append(raw, '\n'))
	return err
}

func (sp *streamProcess) control(ctx context.Context, subtype string, fields map[string]any) (json.RawMessage, error) {
	id := "ryn-" + strconv.FormatInt(sp.nextID.Add(1), 10)
	ch := make(chan controlResp, 1)
	sp.pendingMu.Lock()
	sp.pending[id] = ch
	sp.pendingMu.Unlock()
	defer func() {
		sp.pendingMu.Lock()
		delete(sp.pending, id)
		sp.pendingMu.Unlock()
	}()

	req := map[string]any{"subtype": subtype}
	for k, v := range fields {
		req[k] = v
	}
	if err := sp.write(map[string]any{
		"type":       "control_request",
		"request_id": id,
		"request":    req,
	}); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-sp.done:
		return nil, errors.New("claude process exited")
	case r := <-ch:
		return r.data, r.err
	}
}

func (sp *streamProcess) readStdoutLoop(r io.Reader) {
	defer close(sp.done)
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := strings.TrimSpace(string(line))
		if trimmed != "" {
			rawLine := []byte(trimmed)
			if sp.onFrame != nil {
				sp.onFrame(ryn.FrameOut, rawLine)
			}
			sp.dispatchLine(rawLine)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				sp.readErr = err
			}
			return
		}
	}
}

func (sp *streamProcess) dispatchLine(raw []byte) {
	var m streamMsg
	if json.Unmarshal(raw, &m) != nil {
		return
	}
	switch m.Type {
	case "control_response":
		if m.Response == nil {
			return
		}
		sp.pendingMu.Lock()
		ch := sp.pending[m.Response.RequestID]
		sp.pendingMu.Unlock()
		if ch == nil {
			return
		}
		if m.Response.Subtype == "error" {
			msg := m.Response.Error
			if msg == "" {
				msg = "control request failed"
			}
			ch <- controlResp{err: errors.New(msg)}
		} else {
			ch <- controlResp{data: m.Response.Response}
		}
	case "control_request":
		// Reject unsolicited inbound control requests so claude never blocks waiting on hooks.
		_ = sp.write(map[string]any{
			"type": "control_response",
			"response": map[string]any{
				"subtype":    "error",
				"request_id": m.RequestID,
				"error":      "not supported by ryn",
			},
		})
	default:
		if m.Type == "system" && m.Subtype == "background_tasks_changed" {
			sp.bgTasks.Store(int32(len(m.Tasks)))
		}
		if fn := sp.onMsg.Load(); fn != nil {
			(*fn)(m)
		}
	}
}

func (sp *streamProcess) readStderrLoop(r io.Reader) {
	br := bufio.NewReaderSize(r, 16*1024)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			if sp.onFrame != nil {
				sp.onFrame(ryn.FrameStderr, line)
			}
			sp.stderrMu.Lock()
			sp.stderrBuf = append(sp.stderrBuf, line...)
			if over := len(sp.stderrBuf) - stderrTailLimit; over > 0 {
				sp.stderrBuf = append([]byte(nil), sp.stderrBuf[over:]...)
			}
			sp.stderrMu.Unlock()
		}
		if err != nil {
			return
		}
	}
}

func (sp *streamProcess) stderrTail() string {
	sp.stderrMu.Lock()
	defer sp.stderrMu.Unlock()
	return strings.TrimSpace(string(sp.stderrBuf))
}

type msgQueue struct {
	mu     sync.Mutex
	msgs   []streamMsg
	signal chan struct{}
}

func newMsgQueue() *msgQueue {
	return &msgQueue{signal: make(chan struct{}, 1)}
}

func (q *msgQueue) push(m streamMsg) {
	q.mu.Lock()
	q.msgs = append(q.msgs, m)
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

func (q *msgQueue) drain() []streamMsg {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.msgs) == 0 {
		return nil
	}
	out := q.msgs
	q.msgs = nil
	return out
}

func nonEmpty(items []string) []string {
	out := make([]string, 0, len(items))
	for _, it := range items {
		if it = strings.TrimSpace(it); it != "" {
			out = append(out, it)
		}
	}
	return out
}
