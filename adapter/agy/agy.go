// Package agy implements the native ryn adapter for Google Antigravity CLI
// via `agy acp` (ACP JSON-RPC 2.0 + _meta.antigravity extensions).
package agy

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
	defaultBin        = "agy"
	rpcTimeout        = 30 * time.Second
	configTimeout     = 15 * time.Second
	defaultGraceClose = 2 * time.Second
	stderrTailLimit   = 2048

	// AutoCompactEnv configures agy's internal engine auto-compaction token threshold.
	AutoCompactEnv = "AGY_CLI_AUTO_COMPACT_OVERRIDE"

	DefaultAutoCompactLight    = 120_000 // hydrogen / flash / haiku / -mini
	DefaultAutoCompactBalanced = 160_000 // carbon / sonnet / default
	DefaultAutoCompactFlagship = 200_000 // neon / orchestrator / opus

	DefaultHardRecycleLight    = 160_000
	DefaultHardRecycleBalanced = 200_000
	DefaultHardRecycleFlagship = 240_000
)

type modelTierKind int

const (
	tierBalanced modelTierKind = iota
	tierLight
	tierFlagship
)

func classifyModelTier(model string) modelTierKind {
	m := strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.Contains(m, "hydrogen"), strings.Contains(m, "flash"), strings.Contains(m, "haiku"), strings.Contains(m, "-mini"):
		return tierLight
	case strings.Contains(m, "neon"), strings.Contains(m, "orchestrator"), strings.Contains(m, "opus"):
		return tierFlagship
	default:
		return tierBalanced
	}
}

// ModelAutoCompactDefault returns the recommended engine auto-compaction threshold for a model slug.
func ModelAutoCompactDefault(model string) int {
	switch classifyModelTier(model) {
	case tierLight:
		return DefaultAutoCompactLight
	case tierFlagship:
		return DefaultAutoCompactFlagship
	default:
		return DefaultAutoCompactBalanced
	}
}

// ModelHardRecycleDefault returns the recommended turn-end session recycle ceiling for a model slug.
func ModelHardRecycleDefault(model string) int {
	switch classifyModelTier(model) {
	case tierLight:
		return DefaultHardRecycleLight
	case tierFlagship:
		return DefaultHardRecycleFlagship
	default:
		return DefaultHardRecycleBalanced
	}
}

var sessionSeq atomic.Uint64

func init() {
	adapter.MustRegister(NewFactory())
}

// Capabilities returns the exact capabilities of the agy acp adapter.
// Compact is honestly declared false (agy relies on env auto-compact).
func Capabilities() ryn.Capabilities {
	return ryn.Capabilities{
		SystemPromptMode: ryn.SystemPromptAppend,
		Resume:           true,
		Steer:            true,
		Abort:            true,
		Compact:          false,
		TokenUsage:       true,
		ModelStrictCheck: true,
		Effort:           true,
		Isolation:        true,
		MCPTransports:    []ryn.MCPTransport{ryn.MCPTransportStdio, ryn.MCPTransportHTTP},
		Skills:           true,
	}
}

// Factory implements ryn.AdapterFactory for ProviderAgy.
type Factory struct{}

// NewFactory returns a new agy AdapterFactory.
func NewFactory() *Factory { return &Factory{} }

func (f *Factory) Provider() ryn.Provider         { return ryn.ProviderAgy }
func (f *Factory) Capabilities() ryn.Capabilities { return Capabilities() }

func (f *Factory) Probe(ctx context.Context, commandPrefix ...string) ryn.ProbeResult {
	return adapter.ProbeBinary(ctx, ryn.ProviderAgy, Capabilities(), defaultBin, []string{"--version"}, commandPrefix...)
}

func (f *Factory) Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	prep, err := isolation.Prepare(ryn.ProviderAgy, cfg.Isolation, isolation.Options{
		MCPServers: cfg.MCPServers,
		SkillDirs:  cfg.SkillDirs,
	})
	if err != nil {
		return nil, err
	}

	id := fmt.Sprintf("agy-%d", sessionSeq.Add(1))
	s := &Session{
		id:         id,
		cfg:        cfg,
		caps:       Capabilities(),
		iso:        prep,
		metrics:    ryn.NewMetricsCollector(id, ryn.ProviderAgy),
		guardrails: ryn.NewGuardrailTracker(cfg.Guardrails),
		closedCh:   make(chan struct{}),
	}
	if cfg.Observer != nil {
		cfg.Observer.OnSessionOpen(ctx, s.sessionInfo())
	}
	return s, nil
}

// activeTurn coordinates concurrent in-flight Steer (via concurrent session/prompt
// takeover) with the single RunTurn loop.
type activeTurn struct {
	rp        *agyProcess
	sessionID string
	turnID    string

	mu        sync.Mutex
	closed    bool
	currentCh chan agyResp
	cleanup   func()
	swapped   chan struct{}
}

func (h *activeTurn) swap(newCh chan agyResp, newCleanup func()) {
	h.mu.Lock()
	oldCleanup := h.cleanup
	h.currentCh = newCh
	h.cleanup = newCleanup
	h.mu.Unlock()

	if oldCleanup != nil {
		oldCleanup()
	}
	select {
	case h.swapped <- struct{}{}:
	default:
	}
}

func (h *activeTurn) current() chan agyResp {
	h.mu.Lock()
	ch := h.currentCh
	h.mu.Unlock()
	return ch
}

func (h *activeTurn) finish() {
	h.mu.Lock()
	h.closed = true
	cleanup := h.cleanup
	h.cleanup = nil
	h.mu.Unlock()
	if cleanup != nil {
		cleanup()
	}
}

// Session drives a persistent `agy acp` stdio subprocess.
type Session struct {
	mu sync.Mutex

	id         string
	cfg        ryn.Config
	caps       ryn.Capabilities
	iso        *isolation.PreparedIsolation
	metrics    *ryn.MetricsCollector
	guardrails *ryn.GuardrailTracker

	rp             *agyProcess
	acpSessionID   string
	resolvedModel  string
	sysPromptHash  string
	canResume      bool
	canLoad        bool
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
		Provider:     ryn.ProviderAgy,
		Model:        s.activeModel(),
		WorkDir:      s.cfg.WorkDir,
		Capabilities: s.caps,
	}
}

func (s *Session) ID() string                     { return s.id }
func (s *Session) Provider() ryn.Provider         { return ryn.ProviderAgy }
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
		Provider:  ryn.ProviderAgy,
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
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderAgy, "start", "session is closed")
	}

	args := []string{"acp"}
	args = append(args, s.iso.ExtraArgs...)
	args = append(args, "--dangerously-skip-permissions")

	env := make(map[string]string, len(s.iso.Env)+len(s.cfg.Env)+1)
	maps.Copy(env, s.iso.Env)
	maps.Copy(env, s.cfg.Env)
	if _, setInCfg := env[AutoCompactEnv]; !setInCfg && strings.TrimSpace(os.Getenv(AutoCompactEnv)) == "" {
		env[AutoCompactEnv] = strconv.Itoa(ModelAutoCompactDefault(s.cfg.Model))
	}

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
			return ryn.WrapError(ryn.ErrBinaryNotFound, ryn.ProviderAgy, "start", "agy binary not found", err)
		}
		if errors.Is(err, proc.ErrWorkDirInvalid) {
			return ryn.WrapError(ryn.ErrWorkDirInvalid, ryn.ProviderAgy, "start", "invalid workdir", err)
		}
		return ryn.WrapError(ryn.ErrProcessStartFailed, ryn.ProviderAgy, "start", "failed to start agy acp", err)
	}

	rp := newAgyProcess(p, func(dir ryn.RawFrameDirection, data []byte) {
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
		return s.wrapProcessError("agy acp initialize failed", err, rp)
	}

	var initOut struct {
		AgentCapabilities struct {
			LoadSession         bool `json:"loadSession"`
			SessionCapabilities *struct {
				Resume any `json:"resume"`
			} `json:"sessionCapabilities"`
		} `json:"agentCapabilities"`
	}
	_ = json.Unmarshal(res, &initOut)
	s.canLoad = initOut.AgentCapabilities.LoadSession
	s.canResume = initOut.AgentCapabilities.SessionCapabilities != nil && initOut.AgentCapabilities.SessionCapabilities.Resume != nil
	return nil
}

func sessionMeta(systemPrompt string) map[string]any {
	if strings.TrimSpace(systemPrompt) == "" {
		return nil
	}
	return map[string]any{
		"antigravity": map[string]any{
			"systemPrompt": map[string]any{
				"append": systemPrompt,
			},
		},
	}
}

func (s *Session) openAgySessionLocked(ctx context.Context, systemPrompt string) error {
	fp := session.FingerprintFromConfig(s.cfg, systemPrompt)

	if (s.canResume || s.canLoad) && s.cfg.SessionStore != nil && strings.TrimSpace(s.cfg.SessionKey) != "" {
		dec, err := session.ResolveResume(s.cfg.SessionStore, ryn.ProviderAgy, s.cfg.SessionKey, fp, session.ResumeFallback)
		if err != nil {
			return err
		}
		if dec.Action == session.ResumeActionUse && dec.ProviderSessionID != "" {
			methods := make([]string, 0, 2)
			if s.canResume {
				methods = append(methods, "session/resume")
			}
			if s.canLoad {
				methods = append(methods, "session/load")
			}

			for _, method := range methods {
				params := map[string]any{
					"sessionId":  dec.ProviderSessionID,
					"cwd":        s.cfg.WorkDir,
					"mcpServers": []any{},
				}
				if meta := sessionMeta(systemPrompt); meta != nil {
					params["_meta"] = meta
				}
				rCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
				res, err := s.rp.call(rCtx, method, params)
				cancel()
				if err == nil {
					s.acpSessionID = dec.ProviderSessionID
					s.sysPromptHash = session.HashSystemPrompt(systemPrompt)
					if m := parseAgySessionModel(res); m != "" {
						s.resolvedModel = m
					}
					if err := s.applyConfigOptionsLocked(ctx); err != nil {
						s.stopLocked(0)
						return err
					}
					return nil
				}
				if s.rp.exited() {
					_ = s.cfg.SessionStore.Delete(s.cfg.SessionKey)
					s.stopLocked(0)
					return s.wrapProcessError("agy "+method+" failed", err, s.rp)
				}
			}
			// Neither resume nor load succeeded; invalidate and create fresh session.
			_ = s.cfg.SessionStore.Delete(s.cfg.SessionKey)
		}
	}

	params := map[string]any{
		"cwd":        s.cfg.WorkDir,
		"mcpServers": []any{},
	}
	if meta := sessionMeta(systemPrompt); meta != nil {
		params["_meta"] = meta
	}
	nCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	res, err := s.rp.call(nCtx, "session/new", params)
	cancel()
	if err != nil {
		s.stopLocked(0)
		return s.wrapProcessError("agy session/new failed", err, s.rp)
	}
	var out struct {
		SessionID string `json:"sessionId"`
	}
	if json.Unmarshal(res, &out) != nil || out.SessionID == "" {
		s.stopLocked(0)
		return ryn.NewError(ryn.ErrProtocolError, ryn.ProviderAgy, "session/new", "missing sessionId in response")
	}
	s.acpSessionID = out.SessionID
	s.sysPromptHash = session.HashSystemPrompt(systemPrompt)
	if m := parseAgySessionModel(res); m != "" {
		s.resolvedModel = m
	}

	if err := s.applyConfigOptionsLocked(ctx); err != nil {
		s.stopLocked(0)
		return err
	}
	_ = session.Save(s.cfg.SessionStore, s.cfg.SessionKey, out.SessionID, fp)
	return nil
}

func (s *Session) applyConfigOptionsLocked(ctx context.Context) error {
	if model := strings.TrimSpace(s.cfg.Model); model != "" {
		cCtx, cancel := context.WithTimeout(ctx, configTimeout)
		_, err := s.rp.call(cCtx, "session/set_config_option", map[string]any{
			"sessionId": s.acpSessionID,
			"configId":  "model",
			"value":     model,
		})
		cancel()
		if err != nil {
			return ryn.WrapError(ryn.ErrModelMismatch, ryn.ProviderAgy, "set_config_option",
				fmt.Sprintf("agy rejected model %q", model), err)
		}
		s.resolvedModel = model
	}
	if effort := strings.TrimSpace(s.cfg.Effort); effort != "" {
		cCtx, cancel := context.WithTimeout(ctx, configTimeout)
		_, err := s.rp.call(cCtx, "session/set_config_option", map[string]any{
			"sessionId": s.acpSessionID,
			"configId":  "thought_level",
			"value":     effort,
		})
		cancel()
		if err != nil {
			return ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderAgy, "set_config_option",
				fmt.Sprintf("agy rejected effort %q", effort), err)
		}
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

// RunTurn executes a turn on `agy acp`, supporting concurrent session/prompt Steer takeover.
func (s *Session) RunTurn(ctx context.Context, turn ryn.Turn) (*ryn.TurnResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isClosed() {
		return nil, ryn.NewError(ryn.ErrProcessExited, ryn.ProviderAgy, "run_turn", "session is closed")
	}

	wantHash := session.HashSystemPrompt(turn.SystemPrompt)
	if s.acpSessionID != "" && s.sysPromptHash != wantHash {
		s.stopLocked(0)
	}

	if err := s.ensureStartedLocked(ctx); err != nil {
		return nil, err
	}
	if s.acpSessionID == "" {
		if err := s.openAgySessionLocked(ctx, turn.SystemPrompt); err != nil {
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

	rp := s.rp
	s.turnCounter++
	turnID := fmt.Sprintf("turn-%d", s.turnCounter)
	startTime := time.Now().UTC()

	s.guardrails.ResetTurn()
	s.metrics.StartTurn(turnID, startTime)
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnTurnStart(ctx, ryn.TurnInfo{
			SessionID: s.id,
			TurnID:    turnID,
			Provider:  ryn.ProviderAgy,
			Model:     s.activeModel(),
		})
	}

	var (
		textBuf       strings.Builder
		reasoningBuf  strings.Builder
		turnUsage     ryn.Usage
		toolStarts    = make(map[string]time.Time)
		toolNames     = make(map[string]string)
		budgetTripped bool
		budgetMsg     string
		executorErr   string
	)

	emit := func(ev ryn.Event) {
		ev.Seq = s.nextSeq()
		if ev.Timestamp.IsZero() {
			ev.Timestamp = time.Now().UTC()
		}
		ev.SessionID = s.id
		ev.TurnID = turnID
		ev.Provider = ryn.ProviderAgy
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

	q := newUpdateQueue()
	updateFn := func(params json.RawMessage) { q.push(params) }
	rp.onUpdate.Store(&updateFn)
	defer rp.onUpdate.Store(nil)

	initCh, initCleanup, err := rp.startCall("session/prompt", map[string]any{
		"sessionId": s.acpSessionID,
		"prompt":    []map[string]any{{"type": "text", "text": promptText}},
	})
	if err != nil {
		s.stopLocked(0)
		return nil, s.wrapProcessError("agy session/prompt write failed", err, rp)
	}

	handle := &activeTurn{
		rp:        rp,
		sessionID: s.acpSessionID,
		turnID:    turnID,
		currentCh: initCh,
		cleanup:   initCleanup,
		swapped:   make(chan struct{}, 1),
	}
	s.active.Store(handle)
	defer func() {
		s.active.Store(nil)
		handle.finish()
	}()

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
				Used          int64           `json:"used"`
				Size          int64           `json:"size"`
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
				if msg := extractAgyExecutorError(text); msg != "" {
					executorErr = msg
				} else {
					executorErr = ""
				}
				textBuf.WriteString(text)
				emit(ryn.Event{Type: ryn.EventTextDelta, Text: text})
			}
		case "agent_thought_chunk":
			if text := parseACPChunkText(u.Update.Content); text != "" {
				executorErr = ""
				reasoningBuf.WriteString(text)
				emit(ryn.Event{Type: ryn.EventReasoningDelta, Text: text})
			}
		case "tool_call":
			executorErr = ""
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
		case "usage_update":
			if u.Update.Used > 0 || u.Update.Size > 0 {
				turnUsage.InputTokens = u.Update.Used
				if u.Update.Size > 0 {
					turnUsage.ContextWindowTokens = u.Update.Size
					turnUsage.ContextRatio = float64(u.Update.Used) / float64(u.Update.Size)
				}
				uCopy := turnUsage
				emit(ryn.Event{Type: ryn.EventUsage, Usage: &uCopy})
				for _, sig := range s.guardrails.OnUsage(turnUsage) {
					emit(ryn.Event{Type: ryn.EventGuardrail, ErrorCode: sig.Code, Message: sig.Message})
				}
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
		curCh := handle.current()
		select {
		case <-q.signal:
		case <-handle.swapped:
			// Steer swapped active prompt RPC channel; loop to select on new channel.
		case r := <-curCh:
			// Ignore if a steer already replaced curCh right before select picked it.
			if handle.current() != curCh {
				continue
			}
			for _, raw := range q.drain() {
				handleUpdate(raw)
			}
			if budgetTripped {
				stopReason = ryn.StopReasonBudgetExceeded
				runErr = ryn.NewError(ryn.ErrBudgetExceeded, ryn.ProviderAgy, "run_turn", budgetMsg)
			} else if r.err != nil {
				stopReason = ryn.StopReasonError
				errCode := adapter.ClassifyUpstreamError(r.err.Error())
				runErr = ryn.WrapError(errCode, ryn.ProviderAgy, "session/prompt", "agy prompt failed", r.err)
				emit(ryn.Event{Type: ryn.EventError, ErrorCode: errCode, Message: ryn.RedactText(r.err.Error())})
			} else {
				var out struct {
					StopReason string `json:"stopReason"`
					Usage      *struct {
						InputTokens   int64 `json:"inputTokens"`
						CachedTokens  int64 `json:"cachedReadTokens"`
						OutputTokens  int64 `json:"outputTokens"`
						ThoughtTokens int64 `json:"thoughtTokens"`
					} `json:"usage"`
				}
				_ = json.Unmarshal(r.result, &out)
				if out.Usage != nil {
					turnUsage.InputTokens = out.Usage.InputTokens
					turnUsage.CachedInputTokens = out.Usage.CachedTokens
					turnUsage.OutputTokens = out.Usage.OutputTokens
					turnUsage.ReasoningTokens = out.Usage.ThoughtTokens
					uCopy := turnUsage
					emit(ryn.Event{Type: ryn.EventUsage, Usage: &uCopy})
				}
				if out.StopReason == "cancelled" {
					stopReason = ryn.StopReasonAborted
					runErr = ryn.NewError(ryn.ErrAborted, ryn.ProviderAgy, "run_turn", "agy turn cancelled")
				} else if out.StopReason != "" && out.StopReason != "end_turn" && out.StopReason != "max_tokens" {
					stopReason = ryn.StopReasonError
					errMsg := fmt.Sprintf("agy turn ended with stopReason %q", out.StopReason)
					if executorErr != "" {
						errMsg = executorErr
					}
					errCode := adapter.ClassifyUpstreamError(errMsg)
					runErr = ryn.NewError(errCode, ryn.ProviderAgy, "session/prompt", errMsg)
					emit(ryn.Event{Type: ryn.EventError, ErrorCode: errCode, Message: ryn.RedactText(errMsg)})
				} else if executorErr != "" {
					stopReason = ryn.StopReasonError
					errCode := adapter.ClassifyUpstreamError(executorErr)
					runErr = ryn.NewError(errCode, ryn.ProviderAgy, "session/prompt", executorErr)
					emit(ryn.Event{Type: ryn.EventError, ErrorCode: errCode, Message: ryn.RedactText(executorErr)})
				} else {
					stopReason = ryn.StopReasonEndTurn
				}
			}
			done = true
		case <-ctx.Done():
			_ = rp.notify("session/cancel", map[string]any{"sessionId": s.acpSessionID})
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				stopReason = ryn.StopReasonTimeout
				runErr = ryn.WrapError(ryn.ErrTimeout, ryn.ProviderAgy, "run_turn", "turn timed out", ctx.Err())
			} else {
				stopReason = ryn.StopReasonAborted
				runErr = ryn.WrapError(ryn.ErrAborted, ryn.ProviderAgy, "run_turn", "turn canceled", ctx.Err())
			}
			done = true
		case <-rp.done:
			s.stopLocked(0)
			stopReason = ryn.StopReasonError
			runErr = s.wrapProcessError("agy process exited during turn", rp.readErr, rp)
			done = true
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
		Provider:   ryn.ProviderAgy,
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

// Steer sends a concurrent `session/prompt` takeover on the active agy session.
func (s *Session) Steer(_ context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderAgy, "steer", "session is closed")
	}
	h := s.active.Load()
	if h == nil || h.rp == nil || h.sessionID == "" {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderAgy, "steer", "no active turn to steer")
	}
	newCh, newCleanup, err := h.rp.startCall("session/prompt", map[string]any{
		"sessionId": h.sessionID,
		"prompt":    []map[string]any{{"type": "text", "text": text}},
	})
	if err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProcessExited, ryn.ProviderAgy, "steer", "agy steer write failed", err)
	}
	h.swap(newCh, newCleanup)
	s.metrics.RecordSteer()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Deliver steers if a turn is active, otherwise queues text for the next RunTurn.
func (s *Session) Deliver(ctx context.Context, text string) (ryn.ControlResult, error) {
	if s.isClosed() {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "session closed"},
			ryn.NewError(ryn.ErrProcessExited, ryn.ProviderAgy, "deliver", "session is closed")
	}
	if s.active.Load() != nil {
		return s.Steer(ctx, text)
	}
	s.deliveredMu.Lock()
	s.deliveredQueue = append(s.deliveredQueue, text)
	s.deliveredMu.Unlock()
	return ryn.ControlResult{Status: ryn.ControlQueued, Reason: "queued for next turn"}, nil
}

// Abort sends `session/cancel` to stop the active turn.
func (s *Session) Abort(_ context.Context) (ryn.ControlResult, error) {
	h := s.active.Load()
	if h == nil || h.rp == nil || h.sessionID == "" {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: "no active turn"},
			ryn.NewError(ryn.ErrNoActiveTurn, ryn.ProviderAgy, "abort", "no active turn to abort")
	}
	if err := h.rp.notify("session/cancel", map[string]any{"sessionId": h.sessionID}); err != nil {
		return ryn.ControlResult{Status: ryn.ControlRejected, Reason: ryn.RedactText(err.Error())},
			ryn.WrapError(ryn.ErrProcessExited, ryn.ProviderAgy, "abort", "failed sending session/cancel", err)
	}
	s.metrics.RecordAbort()
	return ryn.ControlResult{Status: ryn.ControlAccepted}, nil
}

// Compact is honestly unsupported on agy acp (relies on env auto-compact).
func (s *Session) Compact(_ context.Context) (ryn.ControlResult, error) {
	return ryn.ControlResult{
		Status: ryn.ControlRejected,
		Reason: "agy acp does not support manual compact",
	}, ryn.NewError(ryn.ErrUnsupportedCapability, ryn.ProviderAgy, "compact", "agy acp does not support manual compact")
}

func (s *Session) Reset(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosed() {
		return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderAgy, "reset", "session is closed")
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
	s.resolvedModel = ""
	s.sysPromptHash = ""
	if s.rp != nil {
		_ = s.rp.stop(grace)
		s.rp = nil
	}
}

func parseAgySessionModel(raw json.RawMessage) string {
	var out struct {
		Models *struct {
			CurrentModelID string `json:"currentModelId"`
		} `json:"models"`
		ConfigOptions []struct {
			ID           string `json:"id"`
			CurrentValue string `json:"currentValue"`
		} `json:"configOptions"`
	}
	if json.Unmarshal(raw, &out) != nil {
		return ""
	}
	if out.Models != nil && strings.TrimSpace(out.Models.CurrentModelID) != "" {
		return strings.TrimSpace(out.Models.CurrentModelID)
	}
	for _, opt := range out.ConfigOptions {
		if opt.ID == "model" && strings.TrimSpace(opt.CurrentValue) != "" {
			return strings.TrimSpace(opt.CurrentValue)
		}
	}
	return ""
}

func (s *Session) wrapProcessError(msg string, err error, rp *agyProcess) error {
	full := msg
	if err != nil {
		full += ": " + err.Error()
	}
	if rp != nil {
		if tail := rp.stderrTail(); tail != "" {
			full += "; stderr: " + tail
		}
	}
	return ryn.NewError(ryn.ErrProcessExited, ryn.ProviderAgy, "agy", full)
}

// --- Agy ACP JSON-RPC 2.0 transport ---

type agyResp struct {
	result json.RawMessage
	err    error
}

type agyProcess struct {
	proc    *proc.Process
	onFrame func(ryn.RawFrameDirection, []byte)

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendingMu sync.Mutex
	pending   map[int64]chan agyResp

	onUpdate atomic.Pointer[func(json.RawMessage)]

	stderrMu  sync.Mutex
	stderrBuf []byte

	done    chan struct{}
	readErr error
}

func newAgyProcess(p *proc.Process, onFrame func(ryn.RawFrameDirection, []byte)) *agyProcess {
	rp := &agyProcess{
		proc:    p,
		onFrame: onFrame,
		pending: make(map[int64]chan agyResp),
		done:    make(chan struct{}),
	}
	go rp.readStderrLoop(p.Stderr())
	go rp.readStdoutLoop(p.Stdout())
	return rp
}

func (rp *agyProcess) exited() bool {
	select {
	case <-rp.done:
		return true
	default:
		return false
	}
}

func (rp *agyProcess) stop(grace time.Duration) error {
	err := rp.proc.KillGroup(grace)
	<-rp.done
	return err
}

func (rp *agyProcess) writeJSON(v any) error {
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

func (rp *agyProcess) notify(method string, params any) error {
	return rp.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (rp *agyProcess) startCall(method string, params any) (chan agyResp, func(), error) {
	id := rp.nextID.Add(1)
	ch := make(chan agyResp, 1)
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

func (rp *agyProcess) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	ch, cleanup, err := rp.startCall(method, params)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-rp.done:
		return nil, errors.New("agy acp process exited")
	case r := <-ch:
		return r.result, r.err
	}
}

func (rp *agyProcess) readStdoutLoop(r io.Reader) {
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

func (rp *agyProcess) dispatchLine(raw []byte) {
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
			ch <- agyResp{err: fmt.Errorf("rpc error %d: %s", msg.Error.Code, msg.Error.Message)}
		} else {
			ch <- agyResp{result: msg.Result}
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

func (rp *agyProcess) readStderrLoop(r io.Reader) {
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

func (rp *agyProcess) stderrTail() string {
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

// extractAgyExecutorError detects agy ACP's synthetic executor error chunks
// (emitted as agent_message_chunk followed by stopReason="end_turn" rather than
// a JSON-RPC error response). Quota exhaustion arrives the same way but without
// the executor prefix, e.g. "⚠ Individual quota reached. ... Resets in 2h18m55s.".
func extractAgyExecutorError(chunk string) string {
	trimmed := strings.TrimSpace(chunk)
	const (
		prefixExec      = "⚠ agent executor error:"
		prefixConstruct = "⚠ failed to construct executor:"
	)
	if strings.HasPrefix(trimmed, prefixExec) || strings.HasPrefix(trimmed, prefixConstruct) {
		return strings.TrimSpace(strings.TrimPrefix(trimmed, "⚠"))
	}
	if strings.HasPrefix(trimmed, "⚠") {
		lower := strings.ToLower(trimmed)
		if strings.Contains(lower, "quota reached") || strings.Contains(lower, "quota exceeded") || strings.Contains(lower, "resource_exhausted") {
			return strings.TrimSpace(strings.TrimPrefix(trimmed, "⚠"))
		}
	}
	return ""
}

// parseACPChunkText extracts the text payload from an ACP message/thought chunk's
// object-shaped `content` field (`{"type":"text","text":"..."}`).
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

// extractACPToolError extracts a concise error summary from a failed ACP tool_call_update's
// polymorphic `content` field (array of content blocks or single object), falling back to "tool failed".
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
