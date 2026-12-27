// Package codex implements the native ryn adapter for OpenAI Codex CLI
// via `codex app-server --stdio` (JSON-RPC 2.0).
package codex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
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
	defaultBin        = "codex"
	rpcTimeout        = 30 * time.Second
	steerTimeout      = 15 * time.Second
	compactTimeout    = 60 * time.Second
	defaultGraceClose = 2 * time.Second
	stderrTailLimit   = 2048
)

var (
	// interruptTimeout bounds how long turn/interrupt waits for a turn to
	// settle before tearing down the subprocess. Overridable in tests.
	interruptTimeout = 5 * time.Second

	// retryWaitTimeout bounds how long RunTurn/Compact waits after a retryable
	// `error` notification (willRetry=true) without any further turn progress
	// before interrupting the turn and surfacing the error (e.g. a multi-hour
	// Retry-After on 429/503). Overridable in tests.
	retryWaitTimeout = 2 * time.Minute
)

var sessionSeq atomic.Uint64

func init() {
	adapter.MustRegister(NewFactory())
}

// Capabilities returns the exact capabilities of the codex app-server adapter.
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

// Factory implements ryn.AdapterFactory for ProviderCodex.
type Factory struct{}

// NewFactory returns a new codex AdapterFactory.
func NewFactory() *Factory { return &Factory{} }

func (f *Factory) Provider() ryn.Provider         { return ryn.ProviderCodex }
func (f *Factory) Capabilities() ryn.Capabilities { return Capabilities() }

func (f *Factory) Probe(ctx context.Context, commandPrefix ...string) ryn.ProbeResult {
	return adapter.ProbeBinary(ctx, ryn.ProviderCodex, Capabilities(), defaultBin, []string{"--version"}, commandPrefix...)
}

func (f *Factory) Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	prep, err := isolation.Prepare(ryn.ProviderCodex, cfg.Isolation, isolation.Options{
		MCPServers: cfg.MCPServers,
		SkillDirs:  cfg.SkillDirs,
	})
	if err != nil {
		return nil, err
	}

	id := fmt.Sprintf("codex-%d", sessionSeq.Add(1))
	s := &Session{
		id:         id,
		cfg:        cfg,
		caps:       Capabilities(),
		iso:        prep,
		metrics:    ryn.NewMetricsCollector(id, ryn.ProviderCodex),
		guardrails: ryn.NewGuardrailTracker(cfg.Guardrails),
		closedCh:   make(chan struct{}),
	}

	if cfg.Observer != nil {
		cfg.Observer.OnSessionOpen(ctx, s.sessionInfo())
	}
	return s, nil
}

type codexTurnError struct {
	Message           string          `json:"message"`
	AdditionalDetails string          `json:"additionalDetails"`
	CodexErrorInfo    json.RawMessage `json:"codexErrorInfo"`
}

type codexErrorNotification struct {
	ThreadID  string         `json:"threadId"`
	TurnID    string         `json:"turnId"`
	WillRetry bool           `json:"willRetry"`
	Error     codexTurnError `json:"error"`
}

type codexRetryState struct {
	code ryn.ErrorCode
	msg  string
}

type turnNotification struct {
	ThreadID string `json:"threadId"`
	Turn     struct {
		ID     string          `json:"id"`
		Status string          `json:"status"`
		Error  *codexTurnError `json:"error"`
	} `json:"turn"`
}

type activeTurn struct {
	rpc      *rpcProcess
	threadID string
	turnID   string
}

// Session drives a persistent `codex app-server --stdio` subprocess.
type Session struct {
	mu sync.Mutex

	id         string
	cfg        ryn.Config
	caps       ryn.Capabilities
	iso        *isolation.PreparedIsolation
	metrics    *ryn.MetricsCollector
	guardrails *ryn.GuardrailTracker

	rpc            *rpcProcess
	threadID       string
	resolvedModel  string
	sysPromptHash  string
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
		Provider:     ryn.ProviderCodex,
		Model:        s.activeModel(),
		WorkDir:      s.cfg.WorkDir,
		Capabilities: s.caps,
	}
}

func (s *Session) ID() string                     { return s.id }
func (s *Session) Provider() ryn.Provider         { return ryn.ProviderCodex }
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
		Provider:  ryn.ProviderCodex,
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
	if s.rpc != nil && !s.rpc.exited() {
		return nil
	}
	s.stopLocked(0)
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderCodex, "start", "session is closed")
	}

	env := make(map[string]string, len(s.iso.Env)+len(s.cfg.Env))
	maps.Copy(env, s.iso.Env)
	maps.Copy(env, s.cfg.Env)

	args := make([]string, 0, len(s.iso.ExtraArgs)+2)
	args = append(args, s.iso.ExtraArgs...)
	args = append(args, "app-server", "--stdio")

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
		if errors.Is(err, proc.ErrBinaryNotFound) {
			return ryn.WrapError(ryn.ErrBinaryNotFound, ryn.ProviderCodex, "start", "codex binary not found", err)
		}
		if errors.Is(err, proc.ErrWorkDirInvalid) {
			return ryn.WrapError(ryn.ErrWorkDirInvalid, ryn.ProviderCodex, "start", "invalid workdir", err)
		}
		return ryn.WrapError(ryn.ErrProcessStartFailed, ryn.ProviderCodex, "start", "failed to start codex app-server", err)
	}

	rp := newRPCProcess(p, func(dir ryn.RawFrameDirection, data []byte) {
		var turnID string
		if h := s.active.Load(); h != nil {
			turnID = h.turnID
		}
		s.recordFrame(dir, turnID, data)
	})
	s.rpc = rp

	initCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if _, err := rp.call(initCtx, "initialize", map[string]any{
		"clientInfo": map[string]any{
			"name":    "ryn",
			"version": "0.1.0",
		},
	}); err != nil {
		s.stopLocked(0)
		return s.wrapStartError("codex initialize failed", err, rp)
	}
	_ = rp.notify("initialized", map[string]any{})
	return nil
}

func (s *Session) openThreadLocked(ctx context.Context, systemPrompt string) error {
	fp := session.FingerprintFromConfig(s.cfg, systemPrompt)

	if s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
		dec, err := session.ResolveResume(s.cfg.SessionStore, ryn.ProviderCodex, s.cfg.SessionKey, fp, session.ResumeFallback)
		if err != nil {
			return err
		}
		if dec.Action == session.ResumeActionUse && dec.ProviderSessionID != "" {
			params := s.threadParams(systemPrompt)
			params["threadId"] = dec.ProviderSessionID
			rCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
			res, err := s.rpc.call(rCtx, "thread/resume", params)
			cancel()
			if err == nil {
				tid, reportedModel := parseThreadResponse(res)
				if tid == "" {
					tid = dec.ProviderSessionID
				}
				if err := s.checkModelStrict(reportedModel); err != nil {
					s.stopLocked(0)
					return err
				}
				s.threadID = tid
				if reportedModel != "" {
					s.resolvedModel = reportedModel
				}
				s.sysPromptHash = session.HashSystemPrompt(systemPrompt)
				return nil
			}
			// Resume failed (e.g. thread pruned); invalidate and fall back to thread/start.
			_ = s.cfg.SessionStore.Delete(s.cfg.SessionKey)
			if s.rpc.exited() {
				s.stopLocked(0)
				return s.wrapStartError("codex thread/resume failed", err, s.rpc)
			}
		}
	}

	startCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	res, err := s.rpc.call(startCtx, "thread/start", s.threadParams(systemPrompt))
	cancel()
	if err != nil {
		s.stopLocked(0)
		return s.wrapStartError("codex thread/start failed", err, s.rpc)
	}

	tid, reportedModel := parseThreadResponse(res)
	if tid == "" {
		s.stopLocked(0)
		return ryn.NewError(ryn.ErrProtocolError, ryn.ProviderCodex, "thread/start", "missing thread.id in response")
	}
	if err := s.checkModelStrict(reportedModel); err != nil {
		s.stopLocked(0)
		return err
	}

	s.threadID = tid
	if reportedModel != "" {
		s.resolvedModel = reportedModel
	}
	s.sysPromptHash = session.HashSystemPrompt(systemPrompt)
	_ = session.Save(s.cfg.SessionStore, s.cfg.SessionKey, tid, fp)
	return nil
}

func (s *Session) threadParams(systemPrompt string) map[string]any {
	params := map[string]any{
		"cwd":            s.cfg.WorkDir,
		"approvalPolicy": "never",
		"sandbox":        "danger-full-access",
	}
	if strings.TrimSpace(systemPrompt) != "" {
		params["developerInstructions"] = systemPrompt
	}
	if strings.TrimSpace(s.cfg.Model) != "" {
		params["model"] = s.cfg.Model
	}
	if strings.TrimSpace(s.cfg.Effort) != "" {
		params["effort"] = s.cfg.Effort
	}
	if mcpCfg := buildCodexMCPServers(s.cfg.MCPServers); len(mcpCfg) > 0 {
		params["config"] = map[string]any{
			"mcp_servers": mcpCfg,
		}
	}
	return params
}

func buildCodexMCPServers(servers []ryn.MCPServer) map[string]any {
	enabled := ryn.EnabledMCPServers(servers)
	if len(enabled) == 0 {
		return nil
	}
	out := make(map[string]any, len(enabled))
	for _, srv := range enabled {
		name := strings.TrimSpace(srv.Name)
		if name == "" {
			continue
		}
		entry := make(map[string]any)
		switch srv.EffectiveTransport() {
		case ryn.MCPTransportHTTP:
			entry["url"] = strings.TrimSpace(srv.URL)
			if len(srv.Headers) > 0 {
				entry["http_headers"] = srv.Headers
			}
		default:
			entry["command"] = strings.TrimSpace(srv.Command)
			if len(srv.Args) > 0 {
				entry["args"] = srv.Args
			}
			if len(srv.Env) > 0 {
				entry["env"] = srv.Env
			}
			if strings.TrimSpace(srv.Cwd) != "" {
				entry["cwd"] = strings.TrimSpace(srv.Cwd)
			}
		}
		out[name] = entry
	}
	return out
}

func (s *Session) checkModelStrict(reportedModel string) error {
	want := strings.TrimSpace(s.cfg.Model)
	got := strings.TrimSpace(reportedModel)
	if want == "" || got == "" {
		return nil
	}
	if !strings.EqualFold(want, got) {
		return ryn.NewError(ryn.ErrModelMismatch, ryn.ProviderCodex, "open_thread",
			fmt.Sprintf("requested model %q but server reported %q", want, got))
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

// RunTurn executes a single prompt/response turn on the codex app-server thread.
func (s *Session) RunTurn(ctx context.Context, turn ryn.Turn) (*ryn.TurnResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isClosed() {
		return nil, ryn.NewError(ryn.ErrProcessExited, ryn.ProviderCodex, "run_turn", "session is closed")
	}

	// The caller may have canceled while waiting for compaction to finish.
	if err := ctx.Err(); err != nil {
		return nil, classifyRPCError(err, "run_turn")
	}

	// Reload developerInstructions if system prompt changed.
	wantHash := session.HashSystemPrompt(turn.SystemPrompt)
	if s.threadID != "" && s.sysPromptHash != wantHash {
		s.stopLocked(0)
	}

	if err := s.ensureStartedLocked(ctx); err != nil {
		return nil, err
	}
	if s.threadID == "" {
		if err := s.openThreadLocked(ctx, turn.SystemPrompt); err != nil {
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

	rp := s.rpc
	q := rp.subscribe()
	defer rp.onNotif.Store(nil)

	startParams := map[string]any{
		"threadId": s.threadID,
		"input": []map[string]any{
			{"type": "text", "text": promptText},
		},
	}
	if strings.TrimSpace(s.cfg.Model) != "" {
		startParams["model"] = s.cfg.Model
	}
	if strings.TrimSpace(s.cfg.Effort) != "" {
		startParams["effort"] = s.cfg.Effort
	}

	startTime := time.Now().UTC()
	callCtx, cancelStart := context.WithTimeout(ctx, rpcTimeout)
	res, err := rp.call(callCtx, "turn/start", startParams)
	cancelStart()
	if err != nil {
		if ctx.Err() != nil {
			code := ryn.ErrAborted
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				code = ryn.ErrTimeout
			}
			return nil, ryn.WrapError(code, ryn.ProviderCodex, "turn/start", "turn start canceled", ctx.Err())
		}
		if rp.exited() {
			s.stopLocked(0)
			return nil, s.wrapStartError("codex exited during turn/start", err, rp)
		}
		return nil, classifyRPCError(err, "turn/start")
	}

	s.turnCounter++
	turnID := parseTurnID(res)
	if turnID == "" {
		turnID = fmt.Sprintf("turn-%d", s.turnCounter)
	}

	s.active.Store(&activeTurn{rpc: rp, threadID: s.threadID, turnID: turnID})
	defer s.active.Store(nil)

	s.guardrails.ResetTurn()
	s.metrics.StartTurn(turnID, startTime)
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnTurnStart(ctx, ryn.TurnInfo{
			SessionID: s.id,
			TurnID:    turnID,
			Provider:  ryn.ProviderCodex,
			Model:     s.activeModel(),
		})
	}

	var (
		textBuf        strings.Builder
		reasoningBuf   strings.Builder
		sawTextDelta   bool
		turnUsage      ryn.Usage
		toolStarts     = make(map[string]time.Time)
		toolNames      = make(map[string]string)
		budgetTripped  bool
		budgetMsg      string
		lastErrMsg     string
		lastErrCode    ryn.ErrorCode
		done           bool
		turnStatus     string
		turnErrMsg     string
		turnErrCode    ryn.ErrorCode
		pendingRetry   *codexRetryState
		retryTimer     *time.Timer
		retryTimeoutCh <-chan time.Time
		abortErr       error
		abortTimer     *time.Timer
		abortTimeoutCh <-chan time.Time
	)
	clearPendingRetry := func() {
		pendingRetry = nil
		if retryTimer != nil {
			retryTimer.Stop()
			retryTimer = nil
		}
		retryTimeoutCh = nil
	}
	defer func() {
		clearPendingRetry()
		if abortTimer != nil {
			abortTimer.Stop()
		}
	}()

	emit := func(ev ryn.Event) {
		ev.Seq = s.nextSeq()
		if ev.Timestamp.IsZero() {
			ev.Timestamp = time.Now().UTC()
		}
		ev.SessionID = s.id
		ev.TurnID = turnID
		ev.Provider = ryn.ProviderCodex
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

	abortRetryTurn := func(code ryn.ErrorCode, msg string) {
		if abortErr != nil {
			return
		}
		clearPendingRetry()
		if msg == "" {
			msg = "codex upstream retry aborted"
		}
		redacted := ryn.RedactText(msg)
		abortErr = ryn.NewError(code, ryn.ProviderCodex, "run_turn", redacted)
		emit(ryn.Event{
			Type:      ryn.EventError,
			ErrorCode: code,
			Message:   redacted,
		})
		abortTimer = time.NewTimer(interruptTimeout)
		abortTimeoutCh = abortTimer.C
		go func(tid, tuid string) {
			iCtx, cancel := context.WithTimeout(context.Background(), interruptTimeout)
			defer cancel()
			_, _ = rp.call(iCtx, "turn/interrupt", map[string]any{
				"threadId": tid,
				"turnId":   tuid,
			})
		}(s.threadID, turnID)
	}

	handleNotif := func(ne notifEvent) {
		switch ne.method {
		case "item/agentMessage/delta":
			var n struct {
				ThreadID string `json:"threadId"`
				Delta    string `json:"delta"`
			}
			if json.Unmarshal(ne.params, &n) != nil || (n.ThreadID != "" && n.ThreadID != s.threadID) {
				return
			}
			clearPendingRetry()
			if n.Delta != "" {
				sawTextDelta = true
				textBuf.WriteString(n.Delta)
				emit(ryn.Event{Type: ryn.EventTextDelta, Text: n.Delta})
			}

		case "item/reasoning/delta":
			var n struct {
				ThreadID string `json:"threadId"`
				Delta    string `json:"delta"`
			}
			if json.Unmarshal(ne.params, &n) != nil || (n.ThreadID != "" && n.ThreadID != s.threadID) {
				return
			}
			clearPendingRetry()
			if n.Delta != "" {
				reasoningBuf.WriteString(n.Delta)
				emit(ryn.Event{Type: ryn.EventReasoningDelta, Text: n.Delta})
			}

		case "item/started", "item/completed":
			var n struct {
				ThreadID string `json:"threadId"`
				TurnID   string `json:"turnId"`
				Item     struct {
					ID      string `json:"id"`
					Type    string `json:"type"`
					Text    string `json:"text"`
					Command string `json:"command"`
					Error   string `json:"error"`
				} `json:"item"`
			}
			if json.Unmarshal(ne.params, &n) != nil || (n.ThreadID != "" && n.ThreadID != s.threadID) {
				return
			}
			clearPendingRetry()
			if toolName, ok := mapToolItem(n.Item.Type); ok {
				if ne.method == "item/started" {
					if sig := s.guardrails.OnToolCall(); sig != nil && sig.Abort && !budgetTripped {
						budgetTripped = true
						budgetMsg = sig.Message
						emit(ryn.Event{
							Type:      ryn.EventGuardrail,
							ErrorCode: sig.Code,
							Message:   sig.Message,
						})
						go func(tid, tuid string) {
							iCtx, cancel := context.WithTimeout(context.Background(), interruptTimeout)
							defer cancel()
							_, _ = rp.call(iCtx, "turn/interrupt", map[string]any{
								"threadId": tid,
								"turnId":   tuid,
							})
						}(s.threadID, turnID)
						return
					}
					now := time.Now().UTC()
					toolStarts[n.Item.ID] = now
					toolNames[n.Item.ID] = toolName
					emit(ryn.Event{
						Timestamp:  now,
						Type:       ryn.EventToolStarted,
						ToolCallID: n.Item.ID,
						ToolName:   toolName,
						ToolInput:  ryn.RedactPreview(n.Item.Command, 160),
					})
				} else {
					now := time.Now().UTC()
					var durMs int64
					if started, ok := toolStarts[n.Item.ID]; ok {
						durMs = now.Sub(started).Milliseconds()
						delete(toolStarts, n.Item.ID)
					}
					if name, ok := toolNames[n.Item.ID]; ok {
						toolName = name
						delete(toolNames, n.Item.ID)
					}
					emit(ryn.Event{
						Timestamp:  now,
						Type:       ryn.EventToolEnded,
						ToolCallID: n.Item.ID,
						ToolName:   toolName,
						ToolError:  ryn.RedactText(n.Item.Error),
						DurationMs: durMs,
					})
				}
			} else if ne.method == "item/completed" && n.Item.Type == "agentMessage" && !sawTextDelta && n.Item.Text != "" {
				textBuf.WriteString(n.Item.Text)
				emit(ryn.Event{Type: ryn.EventTextDelta, Text: n.Item.Text})
			}

		case "thread/tokenUsage/updated":
			var n struct {
				ThreadID   string `json:"threadId"`
				TokenUsage struct {
					ModelContextWindow int64 `json:"modelContextWindow"`
					Last               struct {
						InputTokens       int64 `json:"inputTokens"`
						CachedInputTokens int64 `json:"cachedInputTokens"`
						OutputTokens      int64 `json:"outputTokens"`
						ReasoningTokens   int64 `json:"reasoningTokens"`
						TotalTokens       int64 `json:"totalTokens"`
					} `json:"last"`
				} `json:"tokenUsage"`
			}
			if json.Unmarshal(ne.params, &n) != nil || (n.ThreadID != "" && n.ThreadID != s.threadID) {
				return
			}
			clearPendingRetry()
			u := ryn.Usage{
				InputTokens:         n.TokenUsage.Last.InputTokens,
				CachedInputTokens:   n.TokenUsage.Last.CachedInputTokens,
				OutputTokens:        n.TokenUsage.Last.OutputTokens,
				ReasoningTokens:     n.TokenUsage.Last.ReasoningTokens,
				ContextWindowTokens: n.TokenUsage.ModelContextWindow,
			}
			if u.ContextWindowTokens > 0 && n.TokenUsage.Last.TotalTokens > 0 {
				u.ContextRatio = float64(n.TokenUsage.Last.TotalTokens) / float64(u.ContextWindowTokens)
			}
			turnUsage = u
			emit(ryn.Event{Type: ryn.EventUsage, Usage: &u})
			for _, sig := range s.guardrails.OnUsage(u) {
				emit(ryn.Event{
					Type:      ryn.EventGuardrail,
					ErrorCode: sig.Code,
					Message:   sig.Message,
				})
			}

		case "error":
			var n codexErrorNotification
			if json.Unmarshal(ne.params, &n) != nil || (n.ThreadID != "" && n.ThreadID != s.threadID) {
				return
			}
			if n.TurnID != "" && n.TurnID != turnID {
				return
			}
			msg := formatTurnError(n.Error)
			kind, httpStatus := parseCodexErrorInfo(n.Error.CodexErrorInfo)
			errCode := classifyCodexError(kind, httpStatus, msg)
			if n.WillRetry {
				s.metrics.RecordRetry()
				if isNonRetryableCodexError(kind, httpStatus, msg) {
					abortRetryTurn(errCode, msg)
					return
				}
				if abortErr != nil {
					return
				}
				pendingRetry = &codexRetryState{code: errCode, msg: msg}
				if retryWaitTimeout > 0 {
					if retryTimer != nil {
						retryTimer.Stop()
					}
					retryTimer = time.NewTimer(retryWaitTimeout)
					retryTimeoutCh = retryTimer.C
				}
			} else {
				clearPendingRetry()
				if msg != "" {
					lastErrMsg = msg
					lastErrCode = errCode
					emit(ryn.Event{
						Type:      ryn.EventError,
						ErrorCode: errCode,
						Message:   ryn.RedactText(msg),
					})
				}
			}

		case "turn/completed":
			var n turnNotification
			if json.Unmarshal(ne.params, &n) != nil || (n.ThreadID != "" && n.ThreadID != s.threadID) {
				return
			}
			if n.Turn.ID != "" && n.Turn.ID != turnID {
				return
			}
			clearPendingRetry()
			done = true
			turnStatus = n.Turn.Status
			if n.Turn.Error != nil {
				if msg := formatTurnError(*n.Turn.Error); msg != "" {
					turnErrMsg = msg
					kind, httpStatus := parseCodexErrorInfo(n.Turn.Error.CodexErrorInfo)
					turnErrCode = classifyCodexError(kind, httpStatus, msg)
				}
			}
		}
	}

	var runErr error
	var stopReason ryn.StopReason

	for !done {
		if events := q.drain(); len(events) > 0 {
			for _, ev := range events {
				handleNotif(ev)
				if done {
					break
				}
			}
			continue
		}
		select {
		case <-q.signal:
		case <-retryTimeoutCh:
			if pendingRetry != nil {
				abortRetryTurn(pendingRetry.code, pendingRetry.msg)
			}
		case <-abortTimeoutCh:
			s.stopLocked(0)
			stopReason = ryn.StopReasonError
			runErr = abortErr
			done = true
		case <-ctx.Done():
			iCtx, cancel := context.WithTimeout(context.Background(), interruptTimeout)
			_, _ = rp.call(iCtx, "turn/interrupt", map[string]any{
				"threadId": s.threadID,
				"turnId":   turnID,
			})
			cancel()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				stopReason = ryn.StopReasonTimeout
				runErr = ryn.WrapError(ryn.ErrTimeout, ryn.ProviderCodex, "run_turn", "turn timed out", ctx.Err())
			} else {
				stopReason = ryn.StopReasonAborted
				runErr = ryn.WrapError(ryn.ErrAborted, ryn.ProviderCodex, "run_turn", "turn canceled", ctx.Err())
			}
			done = true
		case <-rp.done:
			s.stopLocked(0)
			stopReason = ryn.StopReasonError
			if abortErr != nil {
				runErr = abortErr
			} else {
				runErr = s.wrapStartError("codex process exited during turn", rp.readErr, rp)
			}
			done = true
		}
	}

	if runErr == nil {
		switch {
		case abortErr != nil:
			stopReason = ryn.StopReasonError
			runErr = abortErr
		case budgetTripped:
			stopReason = ryn.StopReasonBudgetExceeded
			runErr = ryn.NewError(ryn.ErrBudgetExceeded, ryn.ProviderCodex, "run_turn", budgetMsg)
		case turnStatus == "" || turnStatus == "completed":
			stopReason = ryn.StopReasonEndTurn
		case turnStatus == "interrupted":
			stopReason = ryn.StopReasonAborted
			runErr = ryn.NewError(ryn.ErrAborted, ryn.ProviderCodex, "run_turn", "codex turn interrupted")
		default:
			stopReason = ryn.StopReasonError
			msg := turnErrMsg
			code := turnErrCode
			if msg == "" {
				msg = lastErrMsg
				code = lastErrCode
			}
			if msg == "" {
				msg = "codex turn failed with status " + turnStatus
			}
			if code == "" {
				code = classifyErrorMessage(msg)
			}
			runErr = ryn.NewError(code, ryn.ProviderCodex, "run_turn", ryn.RedactText(msg))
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
		Provider:   ryn.ProviderCodex,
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

// Steer injects in-flight guidance into the active turn via `turn/steer`.
func (s *Session) Steer(ctx context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderCodex, "steer", "session is closed")
	}
	h := s.active.Load()
	if h == nil || h.rpc == nil || h.threadID == "" || h.turnID == "" {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderCodex, "steer", "no active turn to steer")
	}

	sCtx, cancel := context.WithTimeout(ctx, steerTimeout)
	defer cancel()
	_, err := h.rpc.call(sCtx, "turn/steer", map[string]any{
		"threadId":       h.threadID,
		"expectedTurnId": h.turnID,
		"input": []map[string]any{
			{"type": "text", "text": text},
		},
	})
	if err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			classifyRPCError(err, "turn/steer")
	}
	s.metrics.RecordSteer()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Deliver steers an active turn, or queues text for the next RunTurn if idle.
func (s *Session) Deliver(ctx context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderCodex, "deliver", "session is closed")
	}
	if s.active.Load() != nil {
		return s.Steer(ctx, text)
	}
	s.deliveredMu.Lock()
	s.deliveredQueue = append(s.deliveredQueue, text)
	s.deliveredMu.Unlock()
	return ryn.ControlResult{Status: ryn.ControlQueued, Reason: "queued for next turn"}, nil
}

// Abort interrupts the currently active turn via `turn/interrupt`.
func (s *Session) Abort(ctx context.Context) (ryn.ControlResult, error) {
	h := s.active.Load()
	if h == nil || h.rpc == nil || h.threadID == "" || h.turnID == "" {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderCodex, "abort", "no active turn to abort")
	}
	aCtx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	_, err := h.rpc.call(aCtx, "turn/interrupt", map[string]any{
		"threadId": h.threadID,
		"turnId":   h.turnID,
	})
	if err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			classifyRPCError(err, "turn/interrupt")
	}
	s.metrics.RecordAbort()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Compact holds the same lock as RunTurn until the standalone compaction turn
// ends. The start response is only an acknowledgement, and the compaction item
// itself can complete before the thread accepts input again.
func (s *Session) Compact(ctx context.Context) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderCodex, "compact", "session is closed")
	}
	if s.active.Load() != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "turn active"},
			ryn.NewError(ryn.ErrTurnActive, ryn.ProviderCodex, "compact", "cannot compact while a turn is active")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rpc == nil || s.rpc.exited() || s.threadID == "" {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active thread"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderCodex, "compact", "no active thread to compact")
	}

	if err := ctx.Err(); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: err.Error()}, classifyRPCError(err, "compact")
	}
	cCtx, cancel := adapter.CompactContext(ctx, compactTimeout)
	defer cancel()
	// Close must also unblock an app-server that never acknowledges the RPC.
	go func() {
		select {
		case <-s.closedCh:
			cancel()
		case <-cCtx.Done():
		}
	}()

	rp := s.rpc
	q := rp.subscribe()
	defer rp.onNotif.Store(nil)
	var needStop bool
	_, err := rp.call(cCtx, "thread/compact/start", map[string]any{"threadId": s.threadID})
	if err != nil {
		err = classifyRPCError(err, "thread/compact/start")
	} else {
		err, needStop = waitCompactTurn(cCtx, rp, q, s.threadID)
	}
	if err != nil {
		// If the result is unknown, do not let the next input race a still
		// active compact. Keep the persisted thread for resume.
		if needStop || cCtx.Err() != nil || rp.exited() {
			s.stopLocked(0)
		}
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())}, err
	}
	s.guardrails.ResetContext()
	s.metrics.RecordCompact()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

func waitCompactTurn(ctx context.Context, rp *rpcProcess, q *notifQueue, threadID string) (error, bool) {
	// The start response is empty. Bind to this thread's new turn and ignore
	// late completions from an earlier turn and events on other threads.
	var (
		turnID         string
		pendingRetry   *codexRetryState
		retryTimer     *time.Timer
		retryTimeoutCh <-chan time.Time
		abortErr       error
		abortTimer     *time.Timer
		abortTimeoutCh <-chan time.Time
	)
	clearPendingRetry := func() {
		pendingRetry = nil
		if retryTimer != nil {
			retryTimer.Stop()
			retryTimer = nil
		}
		retryTimeoutCh = nil
	}
	defer func() {
		clearPendingRetry()
		if abortTimer != nil {
			abortTimer.Stop()
		}
	}()
	abortCompact := func(code ryn.ErrorCode, msg string) bool {
		if abortErr != nil {
			return false
		}
		clearPendingRetry()
		if msg == "" {
			msg = "codex compaction retry aborted"
		}
		abortErr = ryn.NewError(code, ryn.ProviderCodex, "compact", ryn.RedactText(msg))
		if turnID == "" {
			return true
		}
		abortTimer = time.NewTimer(interruptTimeout)
		abortTimeoutCh = abortTimer.C
		go func(tid, tuid string) {
			iCtx, cancel := context.WithTimeout(context.Background(), interruptTimeout)
			defer cancel()
			_, _ = rp.call(iCtx, "turn/interrupt", map[string]any{
				"threadId": tid,
				"turnId":   tuid,
			})
		}(threadID, turnID)
		return false
	}
	for {
		for _, ev := range q.drain() {
			if ev.method == "error" {
				var n codexErrorNotification
				if json.Unmarshal(ev.params, &n) != nil || n.ThreadID != threadID {
					continue
				}
				if turnID == "" && n.TurnID != "" {
					turnID = n.TurnID
				}
				if turnID != "" && n.TurnID != "" && n.TurnID != turnID {
					continue
				}
				msg := formatTurnError(n.Error)
				kind, httpStatus := parseCodexErrorInfo(n.Error.CodexErrorInfo)
				code := classifyCodexError(kind, httpStatus, msg)
				if n.WillRetry {
					if isNonRetryableCodexError(kind, httpStatus, msg) {
						if abortCompact(code, msg) {
							return abortErr, true
						}
						continue
					}
					if abortErr != nil {
						continue
					}
					pendingRetry = &codexRetryState{code: code, msg: msg}
					if retryWaitTimeout > 0 {
						if retryTimer != nil {
							retryTimer.Stop()
						}
						retryTimer = time.NewTimer(retryWaitTimeout)
						retryTimeoutCh = retryTimer.C
					}
				} else {
					clearPendingRetry()
				}
				continue
			}
			if ev.method == "item/started" || ev.method == "item/completed" {
				var n struct {
					ThreadID string `json:"threadId"`
					TurnID   string `json:"turnId"`
				}
				if json.Unmarshal(ev.params, &n) == nil && n.ThreadID == threadID && (turnID == "" || n.TurnID == "" || n.TurnID == turnID) {
					clearPendingRetry()
				}
				continue
			}
			if ev.method != "turn/started" && ev.method != "turn/completed" {
				continue
			}
			var n turnNotification
			if json.Unmarshal(ev.params, &n) != nil || n.ThreadID != threadID {
				continue
			}
			if turnID == "" && ev.method == "turn/started" {
				turnID = n.Turn.ID
			}
			if ev.method == "turn/completed" && turnID != "" && n.Turn.ID == turnID {
				clearPendingRetry()
				if abortErr != nil {
					return abortErr, false
				}
				switch n.Turn.Status {
				case "completed":
					return nil, false
				case "interrupted":
					return ryn.NewError(ryn.ErrAborted, ryn.ProviderCodex, "compact", "compaction interrupted"), false
				default:
					msg := "codex compaction failed"
					code := ryn.ErrorCode("")
					if n.Turn.Error != nil {
						if formatted := formatTurnError(*n.Turn.Error); formatted != "" {
							msg = formatted
							kind, httpStatus := parseCodexErrorInfo(n.Turn.Error.CodexErrorInfo)
							code = classifyCodexError(kind, httpStatus, msg)
						}
					}
					if code == "" {
						code = classifyErrorMessage(msg)
					}
					return ryn.NewError(code, ryn.ProviderCodex, "compact", ryn.RedactText(msg)), false
				}
			}
		}
		select {
		case <-q.signal:
		case <-retryTimeoutCh:
			if pendingRetry != nil {
				if abortCompact(pendingRetry.code, pendingRetry.msg) {
					return abortErr, true
				}
			}
		case <-abortTimeoutCh:
			return abortErr, true
		case <-ctx.Done():
			return classifyRPCError(ctx.Err(), "compact"), true
		case <-rp.done:
			if abortErr != nil {
				return abortErr, true
			}
			return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderCodex, "compact", "codex exited during compaction"), true
		}
	}
}

// Reset tears down the current thread/process and deletes any persisted session record.
func (s *Session) Reset(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderCodex, "reset", "session is closed")
	}
	s.stopLocked(0)
	s.guardrails.ResetContext()
	if s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
		return s.cfg.SessionStore.Delete(s.cfg.SessionKey)
	}
	return nil
}

// GracefulClose stops the subprocess group gracefully within ctx's deadline.
func (s *Session) GracefulClose(ctx context.Context) error {
	grace := defaultGraceClose
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem > 0 {
			grace = rem
		}
	}
	return s.closeWithGrace(ctx, grace)
}

// Close terminates the subprocess group immediately.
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
	s.threadID = ""
	s.resolvedModel = ""
	s.sysPromptHash = ""
	if s.rpc != nil {
		_ = s.rpc.stop(grace)
		s.rpc = nil
	}
}

func (s *Session) wrapStartError(msg string, err error, rp *rpcProcess) error {
	full := msg
	if err != nil {
		full += ": " + err.Error()
	}
	if rp != nil {
		if tail := rp.stderrTail(); tail != "" {
			full += "; stderr: " + tail
		}
	}
	return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderCodex, "codex", full)
}

// --- Wire helpers ---

func parseThreadResponse(raw json.RawMessage) (string, string) {
	var out struct {
		Model  string `json:"model"`
		Thread struct {
			ID    string `json:"id"`
			Model string `json:"model"`
		} `json:"thread"`
	}
	if json.Unmarshal(raw, &out) != nil {
		return "", ""
	}
	model := strings.TrimSpace(out.Model)
	if model == "" {
		model = strings.TrimSpace(out.Thread.Model)
	}
	return out.Thread.ID, model
}

func parseTurnID(raw json.RawMessage) string {
	var out struct {
		Turn struct {
			ID string `json:"id"`
		} `json:"turn"`
	}
	if json.Unmarshal(raw, &out) != nil {
		return ""
	}
	return out.Turn.ID
}

func mapToolItem(itemType string) (string, bool) {
	switch itemType {
	case "commandExecution":
		return "bash", true
	case "fileChange":
		return "edit", true
	case "mcpToolCall", "dynamicToolCall", "collabAgentToolCall":
		return "tool", true
	case "webSearch":
		return "search", true
	case "imageView":
		return "read", true
	case "imageGeneration":
		return "image", true
	default:
		return "", false
	}
}

func classifyRPCError(err error, op string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return ryn.WrapError(ryn.ErrTimeout, ryn.ProviderCodex, op, "rpc timed out", err)
	}
	if errors.Is(err, context.Canceled) {
		return ryn.WrapError(ryn.ErrAborted, ryn.ProviderCodex, op, "rpc canceled", err)
	}
	return ryn.WrapError(classifyErrorMessage(err.Error()), ryn.ProviderCodex, op, "codex rpc error", err)
}

func classifyErrorMessage(msg string) ryn.ErrorCode {
	return adapter.ClassifyUpstreamError(msg)
}

// parseCodexErrorInfo extracts the Codex error kind (e.g. "unauthorized",
// "usageLimitExceeded", "responseStreamDisconnected") and optional HTTP status.
func parseCodexErrorInfo(raw json.RawMessage) (kind string, httpStatus int) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", 0
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		return s, 0
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(trimmed, &obj) == nil {
		for k, v := range obj {
			kind = k
			var status struct {
				HTTPStatusCode *int `json:"httpStatusCode"`
			}
			if json.Unmarshal(v, &status) == nil && status.HTTPStatusCode != nil {
				httpStatus = *status.HTTPStatusCode
			}
			break
		}
	}
	return kind, httpStatus
}

// formatTurnError combines message and additionalDetails, preferring
// additionalDetails when message is only a generic "Reconnecting..." notice.
func formatTurnError(e codexTurnError) string {
	msg := strings.TrimSpace(e.Message)
	details := strings.TrimSpace(e.AdditionalDetails)
	if details == "" {
		return msg
	}
	if msg == "" || strings.HasPrefix(strings.ToLower(msg), "reconnecting") {
		return details
	}
	if strings.Contains(msg, details) {
		return msg
	}
	return msg + ": " + details
}

func classifyCodexError(kind string, httpStatus int, msg string) ryn.ErrorCode {
	if httpStatus > 0 {
		if httpStatus == 401 || httpStatus == 402 || httpStatus == 403 || httpStatus == 429 || httpStatus >= 500 {
			return ryn.ErrAuthOrUpstream
		}
		if httpStatus >= 400 && httpStatus < 500 {
			return classifyErrorMessage(msg)
		}
	}
	switch kind {
	case "unauthorized",
		"usageLimitExceeded",
		"apiKeySpendLimitExceeded",
		"projectSpendLimitExceeded",
		"organizationSpendLimitExceeded",
		"gatewaySpendLimitExceeded",
		"rateLimitExceeded",
		"flexUnavailable",
		"serverOverloaded",
		"internalServerError",
		"httpConnectionFailed",
		"responseStreamConnectionFailed",
		"responseStreamDisconnected",
		"responseTooManyFailedAttempts":
		return ryn.ErrAuthOrUpstream
	case "sessionBudgetExceeded":
		return ryn.ErrBudgetExceeded
	}
	return classifyErrorMessage(msg)
}

// isNonRetryableCodexError reports whether a Codex error with willRetry=true
// indicates a terminal auth, quota, billing, or client-request failure that
// should fail the turn immediately rather than waiting on Codex's retry backoff
// (which can sleep for hours on a long Retry-After header).
func isNonRetryableCodexError(kind string, httpStatus int, msg string) bool {
	switch httpStatus {
	case 400, 401, 402, 403, 404, 422:
		return true
	}
	switch kind {
	case "unauthorized",
		"usageLimitExceeded",
		"apiKeySpendLimitExceeded",
		"projectSpendLimitExceeded",
		"organizationSpendLimitExceeded",
		"gatewaySpendLimitExceeded",
		"sessionBudgetExceeded",
		"modelNotFound",
		"badRequest",
		"contextWindowExceeded",
		"cyberPolicy",
		"bioPolicy",
		"misalignmentPolicyViolation",
		"inferenceHookDenied":
		return true
	}
	lower := strings.ToLower(msg)
	for _, needle := range []string{
		"quota",
		"额度",
		"insufficient balance",
		"insufficient_balance",
		"spend limit",
		"usage limit",
		"invalid api key",
		"unauthorized",
		"forbidden",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

type rpcResult struct {
	result json.RawMessage
	err    error
}

type rpcProcess struct {
	proc    *proc.Process
	onFrame func(ryn.RawFrameDirection, []byte)

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendingMu sync.Mutex
	pending   map[int64]chan rpcResult

	onNotif atomic.Pointer[func(method string, params json.RawMessage)]

	stderrMu  sync.Mutex
	stderrBuf []byte

	done    chan struct{}
	readErr error
}

func newRPCProcess(p *proc.Process, onFrame func(ryn.RawFrameDirection, []byte)) *rpcProcess {
	rp := &rpcProcess{
		proc:    p,
		onFrame: onFrame,
		pending: make(map[int64]chan rpcResult),
		done:    make(chan struct{}),
	}
	go rp.readStderrLoop(p.Stderr())
	go rp.readStdoutLoop(p.Stdout())
	return rp
}

// subscribe installs the notification sink before an RPC can emit events. The
// caller holds Session.mu for the operation and clears onNotif on return.
func (rp *rpcProcess) subscribe() *notifQueue {
	q := newNotifQueue()
	notifFn := func(method string, params json.RawMessage) {
		q.push(notifEvent{method: method, params: params})
	}
	rp.onNotif.Store(&notifFn)
	return q
}

func (rp *rpcProcess) exited() bool {
	select {
	case <-rp.done:
		return true
	default:
		return false
	}
}

func (rp *rpcProcess) stop(grace time.Duration) error {
	err := rp.proc.KillGroup(grace)
	<-rp.done
	return err
}

func (rp *rpcProcess) writeJSON(v any) error {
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

func (rp *rpcProcess) notify(method string, params any) error {
	return rp.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (rp *rpcProcess) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := rp.nextID.Add(1)
	ch := make(chan rpcResult, 1)
	rp.pendingMu.Lock()
	rp.pending[id] = ch
	rp.pendingMu.Unlock()
	defer func() {
		rp.pendingMu.Lock()
		delete(rp.pending, id)
		rp.pendingMu.Unlock()
	}()

	if err := rp.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-rp.done:
		return nil, errors.New("codex app-server exited")
	case r := <-ch:
		return r.result, r.err
	}
}

func (rp *rpcProcess) readStdoutLoop(r io.Reader) {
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

func (rp *rpcProcess) dispatchLine(raw []byte) {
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
			ch <- rpcResult{err: fmt.Errorf("rpc error %d: %s", msg.Error.Code, msg.Error.Message)}
		} else {
			ch <- rpcResult{result: msg.Result}
		}
		return
	}
	if msg.Method != "" {
		if fn := rp.onNotif.Load(); fn != nil {
			(*fn)(msg.Method, msg.Params)
		}
	}
}

func (rp *rpcProcess) readStderrLoop(r io.Reader) {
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

func (rp *rpcProcess) stderrTail() string {
	rp.stderrMu.Lock()
	defer rp.stderrMu.Unlock()
	return strings.TrimSpace(string(rp.stderrBuf))
}

type notifEvent struct {
	method string
	params json.RawMessage
}

type notifQueue struct {
	mu     sync.Mutex
	events []notifEvent
	signal chan struct{}
}

func newNotifQueue() *notifQueue {
	return &notifQueue{signal: make(chan struct{}, 1)}
}

func (q *notifQueue) push(ev notifEvent) {
	q.mu.Lock()
	q.events = append(q.events, ev)
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

func (q *notifQueue) drain() []notifEvent {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.events) == 0 {
		return nil
	}
	out := q.events
	q.events = nil
	return out
}
