// Package server implements the newline-delimited JSON-RPC 2.0 stdio server
// (`ryn serve --stdio`) defined in protocol/schema.json.
package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/recorder"
	"github.com/abcdlsj/ryn/session"
)

const (
	// Standard JSON-RPC 2.0 error codes.
	rpcErrParseError     = -32700
	rpcErrInvalidRequest = -32600
	rpcErrMethodNotFound = -32601
	rpcErrInvalidParams  = -32602
	rpcErrInternalError  = -32603
	// Application-level ryn error code (structured ErrorData in error.data).
	rpcErrRynError = -32000

	defaultShutdownGrace = 3 * time.Second
)

// Options configures a stdio JSON-RPC 2.0 Server.
type Options struct {
	In     io.Reader // Defaults to os.Stdin.
	Out    io.Writer // Defaults to os.Stdout; strictly JSON-RPC frames only.
	ErrOut io.Writer // Defaults to os.Stderr; diagnostic logs only.

	// Fake mounts testing/ Scripted Fake Runtime for all built-in providers.
	Fake bool
	// FakeFactory optionally customizes the fake AdapterFactory per provider when Fake is true.
	FakeFactory func(ryn.Provider) ryn.AdapterFactory
}

type managedSession struct {
	sess ryn.Session
	rec  *recorder.Writer
}

// Server serves newline-delimited JSON-RPC 2.0 requests over stdio.
type Server struct {
	in     io.Reader
	out    io.Writer
	errOut io.Writer

	fake         bool
	fakeAdapters map[ryn.Provider]ryn.AdapterFactory

	writeMu sync.Mutex

	sessMu   sync.Mutex
	sessions map[string]*managedSession
}

// New constructs a Server with opts.
func New(opts Options) *Server {
	in := opts.In
	if in == nil {
		in = os.Stdin
	}
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}
	errOut := opts.ErrOut
	if errOut == nil {
		errOut = os.Stderr
	}

	s := &Server{
		in:       in,
		out:      out,
		errOut:   errOut,
		fake:     opts.Fake,
		sessions: make(map[string]*managedSession),
	}
	if opts.Fake {
		s.fakeAdapters = buildFakeAdapters(opts.FakeFactory)
	}
	return s
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type errorData struct {
	Code     ryn.ErrorCode     `json:"code,omitempty"`
	Provider ryn.Provider      `json:"provider,omitempty"`
	Op       string            `json:"op,omitempty"`
	Message  string            `json:"message,omitempty"`
	Status   ryn.ControlStatus `json:"status,omitempty"`
	Reason   string            `json:"reason,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcNotification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// Serve runs the JSON-RPC 2.0 read/dispatch loop until stdin reaches EOF or ctx is canceled.
// On exit, all active sessions are gracefully closed and their recorders flushed.
func (s *Server) Serve(ctx context.Context) error {
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	type readLine struct {
		data []byte
		err  error
	}
	lines := make(chan readLine, 16)
	go func() {
		defer close(lines)
		br := bufio.NewReaderSize(s.in, 64*1024)
		for {
			line, err := br.ReadBytes('\n')
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				cp := make([]byte, len(trimmed))
				copy(cp, trimmed)
				select {
				case lines <- readLine{data: cp}:
				case <-runCtx.Done():
					return
				}
			}
			if err != nil {
				if !errors.Is(err, io.EOF) {
					select {
					case lines <- readLine{err: err}:
					case <-runCtx.Done():
					}
				}
				return
			}
		}
	}()

	var wg sync.WaitGroup
	var readErr error

loop:
	for {
		select {
		case <-ctx.Done():
			cancelRun()
			break loop
		case item, ok := <-lines:
			if !ok {
				// Stdin reached EOF; wait for in-flight requests/turns to finish before shutdown.
				break loop
			}
			if item.err != nil {
				readErr = item.err
				s.logf("stdin read error: %s", ryn.RedactText(item.err.Error()))
				break loop
			}
			raw := item.data
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.handleRawLine(runCtx, raw)
			}()
		}
	}

	wg.Wait()
	s.closeAllSessions()
	return readErr
}

func (s *Server) logf(format string, args ...any) {
	if s.errOut == nil {
		return
	}
	msg := ryn.RedactText(fmt.Sprintf(format, args...))
	_, _ = fmt.Fprintf(s.errOut, "[ryn-server] %s\n", msg)
}

func (s *Server) writeFrame(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err = s.out.Write(data)
	return err
}

func (s *Server) writeResult(id json.RawMessage, result any) {
	if len(id) == 0 {
		return
	}
	_ = s.writeFrame(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

func (s *Server) writeError(id json.RawMessage, code int, message string, data any) {
	respID := id
	if len(respID) == 0 {
		respID = json.RawMessage("null")
	}
	_ = s.writeFrame(rpcResponse{
		JSONRPC: "2.0",
		ID:      respID,
		Error: &rpcError{
			Code:    code,
			Message: ryn.RedactText(message),
			Data:    data,
		},
	})
}

func (s *Server) writeRynError(id json.RawMessage, err error, ctrl *ryn.ControlResult) {
	var re *ryn.Error
	data := errorData{}
	if errors.As(err, &re) {
		data.Code = re.Code
		data.Provider = re.Provider
		data.Op = re.Op
		data.Message = ryn.RedactText(re.Message)
	} else if err != nil {
		data.Message = ryn.RedactText(err.Error())
	}
	if ctrl != nil {
		data.Status = ctrl.Status
		data.Reason = ryn.RedactText(ctrl.Reason)
	}
	msg := "request failed"
	if err != nil {
		msg = ryn.RedactText(err.Error())
	}
	s.writeError(id, rpcErrRynError, msg, data)
}

func (s *Server) emitEvent(ev ryn.Event) {
	_ = s.writeFrame(rpcNotification{
		JSONRPC: "2.0",
		Method:  "event",
		Params:  ev,
	})
}

func (s *Server) handleRawLine(ctx context.Context, raw []byte) {
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		s.writeError(nil, rpcErrParseError, "invalid JSON", nil)
		return
	}
	if req.JSONRPC != "2.0" || strings.TrimSpace(req.Method) == "" {
		s.writeError(req.ID, rpcErrInvalidRequest, "invalid JSON-RPC 2.0 request", nil)
		return
	}

	switch req.Method {
	case "probe":
		s.handleProbe(ctx, req)
	case "session.open":
		s.handleSessionOpen(ctx, req)
	case "turn.start":
		s.handleTurnStart(ctx, req)
	case "turn.steer":
		s.handleTurnSteer(ctx, req)
	case "turn.deliver":
		s.handleTurnDeliver(ctx, req)
	case "turn.abort":
		s.handleTurnAbort(ctx, req)
	case "session.compact":
		s.handleSessionCompact(ctx, req)
	case "session.reset":
		s.handleSessionReset(ctx, req)
	case "session.close":
		s.handleSessionClose(ctx, req)
	default:
		s.writeError(req.ID, rpcErrMethodNotFound, fmt.Sprintf("method %q not found", req.Method), nil)
	}
}

func decodeParams(raw json.RawMessage, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	return json.Unmarshal(trimmed, dst)
}

func (s *Server) getSession(id string) (*managedSession, bool) {
	s.sessMu.Lock()
	ms, ok := s.sessions[id]
	s.sessMu.Unlock()
	return ms, ok
}

func (s *Server) closeAllSessions() {
	s.sessMu.Lock()
	all := make([]*managedSession, 0, len(s.sessions))
	for id, ms := range s.sessions {
		all = append(all, ms)
		delete(s.sessions, id)
	}
	s.sessMu.Unlock()

	for _, ms := range all {
		gCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownGrace)
		_ = ms.sess.GracefulClose(gCtx)
		cancel()
		if ms.rec != nil {
			_ = ms.rec.Close()
		}
	}
}

// --- Method handlers ---

func (s *Server) handleProbe(ctx context.Context, req rpcRequest) {
	var p struct {
		Provider ryn.Provider `json:"provider"`
		Command  []string     `json:"command"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid probe params: "+err.Error(), nil)
		return
	}

	if s.fake {
		if p.Provider != "" {
			f, ok := s.fakeAdapters[p.Provider]
			if !ok {
				s.writeResult(req.ID, []ryn.ProbeResult{{
					Provider:  p.Provider,
					Installed: false,
					Error:     fmt.Sprintf("unknown fake provider %q", p.Provider),
				}})
				return
			}
			s.writeResult(req.ID, []ryn.ProbeResult{f.Probe(ctx, p.Command...)})
			return
		}
		out := make([]ryn.ProbeResult, 0, len(ryn.KnownProviders()))
		for _, prov := range ryn.KnownProviders() {
			if f, ok := s.fakeAdapters[prov]; ok {
				out = append(out, f.Probe(ctx))
			}
		}
		s.writeResult(req.ID, out)
		return
	}

	if p.Provider != "" {
		s.writeResult(req.ID, []ryn.ProbeResult{ryn.Probe(ctx, p.Provider, p.Command...)})
		return
	}
	s.writeResult(req.ID, ryn.ProbeAll(ctx))
}

func (s *Server) openSession(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	if !s.fake {
		return ryn.Open(ctx, cfg)
	}
	if err := ryn.ValidateConfig(cfg); err != nil {
		return nil, err
	}
	f, ok := s.fakeAdapters[cfg.Provider]
	if !ok {
		return nil, ryn.NewError(ryn.ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("no fake adapter for provider %q", cfg.Provider))
	}
	if err := ryn.ValidateCapabilities(cfg, f.Capabilities()); err != nil {
		return nil, err
	}
	return f.Open(ctx, cfg)
}

func (s *Server) handleSessionOpen(ctx context.Context, req rpcRequest) {
	var p struct {
		Provider         ryn.Provider         `json:"provider"`
		Command          []string             `json:"command"`
		WorkDir          string               `json:"work_dir"`
		Model            string               `json:"model"`
		Effort           string               `json:"effort"`
		Env              map[string]string    `json:"env"`
		Isolation        ryn.IsolationConfig  `json:"isolation"`
		SessionKey       string               `json:"session_key"`
		SessionStorePath string               `json:"session_store_path"`
		Guardrails       ryn.GuardrailsConfig `json:"guardrails"`
		RecordPath       string               `json:"record_path"`
		RedactPayloads   bool                 `json:"redact_payloads"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid session.open params: "+err.Error(), nil)
		return
	}

	var store ryn.SessionStore
	if strings.TrimSpace(p.SessionStorePath) != "" {
		fs, err := session.NewFileStore(p.SessionStorePath)
		if err != nil {
			s.writeRynError(req.ID, ryn.WrapError(ryn.ErrInvalidConfig, p.Provider, "open", "failed to open session store", err), nil)
			return
		}
		store = fs
	}

	var rec *recorder.Writer
	if strings.TrimSpace(p.RecordPath) != "" {
		w, err := recorder.OpenFile(p.RecordPath, recorder.Options{
			RedactPayloads: p.RedactPayloads,
			Header: &recorder.Header{
				Provider: p.Provider,
				Model:    p.Model,
			},
		})
		if err != nil {
			s.writeRynError(req.ID, ryn.WrapError(ryn.ErrInvalidConfig, p.Provider, "open", "failed to open recorder", err), nil)
			return
		}
		rec = w
	}

	cfg := ryn.Config{
		Provider:     p.Provider,
		Command:      p.Command,
		WorkDir:      p.WorkDir,
		Model:        p.Model,
		Effort:       p.Effort,
		Env:          p.Env,
		Isolation:    p.Isolation,
		SessionStore: store,
		SessionKey:   p.SessionKey,
		Guardrails:   p.Guardrails,
	}
	if rec != nil {
		cfg.Recorder = rec
	}

	sess, err := s.openSession(ctx, cfg)
	if err != nil {
		if rec != nil {
			_ = rec.Close()
		}
		s.writeRynError(req.ID, err, nil)
		return
	}

	s.sessMu.Lock()
	s.sessions[sess.ID()] = &managedSession{sess: sess, rec: rec}
	s.sessMu.Unlock()

	s.writeResult(req.ID, map[string]any{
		"session_id":   sess.ID(),
		"capabilities": sess.Capabilities(),
	})
}

func (s *Server) handleTurnStart(ctx context.Context, req rpcRequest) {
	var p struct {
		SessionID    string `json:"session_id"`
		SystemPrompt string `json:"system_prompt"`
		Prompt       string `json:"prompt"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid turn.start params: "+err.Error(), nil)
		return
	}
	if strings.TrimSpace(p.SessionID) == "" {
		s.writeError(req.ID, rpcErrInvalidParams, "session_id is required", nil)
		return
	}
	ms, ok := s.getSession(p.SessionID)
	if !ok {
		s.writeRynError(req.ID, ryn.NewError(ryn.ErrInvalidConfig, "", "turn.start", fmt.Sprintf("unknown session_id %q", p.SessionID)), nil)
		return
	}

	startedCh := make(chan string, 1)
	earlyErrCh := make(chan error, 1)
	startRelease := make(chan struct{})

	var startOnce sync.Once
	var started bool
	var sawTerminal bool
	var lastTurnID string

	turnDone := make(chan struct{})
	go func() {
		defer close(turnDone)
		res, err := ms.sess.RunTurn(ctx, ryn.Turn{
			SystemPrompt: p.SystemPrompt,
			Prompt:       p.Prompt,
			OnEvent: func(ev ryn.Event) {
				if ev.TurnID != "" {
					lastTurnID = ev.TurnID
				}
				if ev.Type == ryn.EventTurnStarted {
					startOnce.Do(func() {
						started = true
						startedCh <- ev.TurnID
						<-startRelease
					})
				}
				if ev.Type == ryn.EventTurnCompleted || ev.Type == ryn.EventError {
					sawTerminal = true
				}
				s.emitEvent(ev)
			},
		})
		if !started {
			if err == nil {
				turnID := lastTurnID
				if res != nil && res.TurnID != "" {
					turnID = res.TurnID
				}
				startedCh <- turnID
				<-startRelease
				return
			}
			earlyErrCh <- err
			return
		}
		if err != nil && !sawTerminal {
			s.emitEvent(ryn.Event{
				Timestamp: time.Now().UTC(),
				Type:      ryn.EventError,
				SessionID: ms.sess.ID(),
				TurnID:    lastTurnID,
				Provider:  ms.sess.Provider(),
				ErrorCode: ryn.CodeOf(err),
				Message:   ryn.RedactText(err.Error()),
			})
		}
	}()

	select {
	case turnID := <-startedCh:
		s.writeResult(req.ID, map[string]any{"turn_id": turnID})
		close(startRelease)
	case err := <-earlyErrCh:
		s.writeRynError(req.ID, err, nil)
		return
	}

	<-turnDone
}

func (s *Server) handleTurnSteer(ctx context.Context, req rpcRequest) {
	var p struct {
		SessionID string `json:"session_id"`
		Text      string `json:"text"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid turn.steer params: "+err.Error(), nil)
		return
	}
	ms, ok := s.getSession(p.SessionID)
	if !ok {
		s.writeRynError(req.ID, ryn.NewError(ryn.ErrInvalidConfig, "", "turn.steer", fmt.Sprintf("unknown session_id %q", p.SessionID)), nil)
		return
	}
	ctrl, err := ms.sess.Steer(ctx, p.Text)
	if err != nil {
		s.writeRynError(req.ID, err, &ctrl)
		return
	}
	s.writeResult(req.ID, ctrl)
}

func (s *Server) handleTurnDeliver(ctx context.Context, req rpcRequest) {
	var p struct {
		SessionID string `json:"session_id"`
		Text      string `json:"text"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid turn.deliver params: "+err.Error(), nil)
		return
	}
	ms, ok := s.getSession(p.SessionID)
	if !ok {
		s.writeRynError(req.ID, ryn.NewError(ryn.ErrInvalidConfig, "", "turn.deliver", fmt.Sprintf("unknown session_id %q", p.SessionID)), nil)
		return
	}
	ctrl, err := ms.sess.Deliver(ctx, p.Text)
	if err != nil {
		s.writeRynError(req.ID, err, &ctrl)
		return
	}
	s.writeResult(req.ID, ctrl)
}

func (s *Server) handleTurnAbort(ctx context.Context, req rpcRequest) {
	var p struct {
		SessionID string `json:"session_id"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid turn.abort params: "+err.Error(), nil)
		return
	}
	ms, ok := s.getSession(p.SessionID)
	if !ok {
		s.writeRynError(req.ID, ryn.NewError(ryn.ErrInvalidConfig, "", "turn.abort", fmt.Sprintf("unknown session_id %q", p.SessionID)), nil)
		return
	}
	ctrl, err := ms.sess.Abort(ctx)
	if err != nil {
		s.writeRynError(req.ID, err, &ctrl)
		return
	}
	s.writeResult(req.ID, ctrl)
}

func (s *Server) handleSessionCompact(ctx context.Context, req rpcRequest) {
	var p struct {
		SessionID string `json:"session_id"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid session.compact params: "+err.Error(), nil)
		return
	}
	ms, ok := s.getSession(p.SessionID)
	if !ok {
		s.writeRynError(req.ID, ryn.NewError(ryn.ErrInvalidConfig, "", "session.compact", fmt.Sprintf("unknown session_id %q", p.SessionID)), nil)
		return
	}
	ctrl, err := ms.sess.Compact(ctx)
	if err != nil {
		s.writeRynError(req.ID, err, &ctrl)
		return
	}
	s.writeResult(req.ID, ctrl)
}

func (s *Server) handleSessionReset(ctx context.Context, req rpcRequest) {
	var p struct {
		SessionID string `json:"session_id"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid session.reset params: "+err.Error(), nil)
		return
	}
	ms, ok := s.getSession(p.SessionID)
	if !ok {
		s.writeRynError(req.ID, ryn.NewError(ryn.ErrInvalidConfig, "", "session.reset", fmt.Sprintf("unknown session_id %q", p.SessionID)), nil)
		return
	}
	if err := ms.sess.Reset(ctx); err != nil {
		s.writeRynError(req.ID, err, nil)
		return
	}
	s.writeResult(req.ID, map[string]any{"ok": true})
}

func (s *Server) handleSessionClose(ctx context.Context, req rpcRequest) {
	var p struct {
		SessionID string `json:"session_id"`
		Graceful  *bool  `json:"graceful"`
		TimeoutMs int    `json:"timeout_ms"`
	}
	if err := decodeParams(req.Params, &p); err != nil {
		s.writeError(req.ID, rpcErrInvalidParams, "invalid session.close params: "+err.Error(), nil)
		return
	}

	s.sessMu.Lock()
	ms, ok := s.sessions[p.SessionID]
	if ok {
		delete(s.sessions, p.SessionID)
	}
	s.sessMu.Unlock()

	if !ok {
		s.writeRynError(req.ID, ryn.NewError(ryn.ErrInvalidConfig, "", "session.close", fmt.Sprintf("unknown session_id %q", p.SessionID)), nil)
		return
	}

	graceful := true
	if p.Graceful != nil {
		graceful = *p.Graceful
	}

	var closeErr error
	if graceful {
		cCtx := ctx
		var cancel context.CancelFunc
		if p.TimeoutMs > 0 {
			cCtx, cancel = context.WithTimeout(ctx, time.Duration(p.TimeoutMs)*time.Millisecond)
		} else {
			cCtx, cancel = context.WithTimeout(ctx, defaultShutdownGrace)
		}
		closeErr = ms.sess.GracefulClose(cCtx)
		cancel()
	} else {
		closeErr = ms.sess.Close()
	}

	if ms.rec != nil {
		_ = ms.rec.Close()
	}

	if closeErr != nil {
		s.writeRynError(req.ID, closeErr, nil)
		return
	}
	s.writeResult(req.ID, map[string]any{
		"metrics": ms.sess.Metrics(),
	})
}
