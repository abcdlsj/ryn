package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/server"
	ryntest "github.com/abcdlsj/ryn/testing"
)

type rpcFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data,omitempty"`
	} `json:"error,omitempty"`
}

type testClient struct {
	t       *testing.T
	inW     *io.PipeWriter
	outR    *io.PipeReader
	errBuf  *bytes.Buffer
	cancel  context.CancelFunc
	done    chan struct{}
	doneErr error

	mu      sync.Mutex
	nextID  int
	pending map[string]chan rpcFrame
	events  chan ryn.Event
}

func startTestServer(t *testing.T, opts server.Options) *testClient {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	errBuf := &bytes.Buffer{}

	opts.In = inR
	opts.Out = outW
	opts.ErrOut = errBuf

	srv := server.New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	c := &testClient{
		t:       t,
		inW:     inW,
		outR:    outR,
		errBuf:  errBuf,
		cancel:  cancel,
		done:    make(chan struct{}),
		pending: make(map[string]chan rpcFrame),
		events:  make(chan ryn.Event, 256),
	}
	go func() {
		c.doneErr = srv.Serve(ctx)
		_ = outW.Close()
		close(c.done)
	}()

	go func() {
		br := bufio.NewReaderSize(outR, 64*1024)
		for {
			line, err := br.ReadBytes('\n')
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var f rpcFrame
				if uErr := json.Unmarshal(trimmed, &f); uErr == nil {
					if f.Method == "event" && len(f.ID) == 0 {
						var ev ryn.Event
						if json.Unmarshal(f.Params, &ev) == nil {
							c.events <- ev
						}
					} else if len(f.ID) > 0 {
						key := string(bytes.TrimSpace(f.ID))
						c.mu.Lock()
						ch := c.pending[key]
						c.mu.Unlock()
						if ch != nil {
							ch <- f
						}
					}
				}
			}
			if err != nil {
				return
			}
		}
	}()

	t.Cleanup(func() {
		_ = c.inW.Close()
		c.cancel()
		select {
		case <-c.done:
		case <-time.After(5 * time.Second):
			t.Errorf("server did not shut down in time")
		}
	})
	return c
}

func (c *testClient) call(method string, params any) rpcFrame {
	c.t.Helper()
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	idKey := json.RawMessage(string(mustMarshal(c.t, id)))
	ch := make(chan rpcFrame, 1)
	c.pending[string(idKey)] = ch
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.pending, string(idKey))
		c.mu.Unlock()
	}()

	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != nil {
		req["params"] = params
	}
	raw := append(mustMarshal(c.t, req), '\n')
	if _, err := c.inW.Write(raw); err != nil {
		c.t.Fatalf("write %s failed: %v", method, err)
	}

	select {
	case f := <-ch:
		return f
	case <-time.After(5 * time.Second):
		c.t.Fatalf("timeout waiting for response to %s", method)
		return rpcFrame{}
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestProtocolSchemaJSONValidAndAligned(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "protocol", "schema.json"))
	if err != nil {
		t.Fatalf("read protocol/schema.json: %v", err)
	}
	var doc struct {
		Version       string                 `json:"version"`
		Methods       map[string]any         `json:"methods"`
		Notifications map[string]any         `json:"notifications"`
		Defs          map[string]interface{} `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("invalid protocol/schema.json: %v", err)
	}
	if doc.Version == "" {
		t.Fatal("schema version must not be empty")
	}
	wantMethods := []string{
		"probe",
		"session.open",
		"turn.start",
		"turn.steer",
		"turn.deliver",
		"turn.abort",
		"session.compact",
		"session.reset",
		"session.close",
	}
	for _, m := range wantMethods {
		if _, ok := doc.Methods[m]; !ok {
			t.Fatalf("protocol/schema.json missing method %q", m)
		}
	}
	if _, ok := doc.Notifications["event"]; !ok {
		t.Fatal("protocol/schema.json missing event notification")
	}
}

func TestServerAllMethodsFakeModeAndRecorder(t *testing.T) {
	workDir := t.TempDir()
	recPath := filepath.Join(t.TempDir(), "server-run.jsonl")

	c := startTestServer(t, server.Options{Fake: true})

	// 1. probe (all)
	probeResp := c.call("probe", nil)
	if probeResp.Error != nil {
		t.Fatalf("probe error: %+v", probeResp.Error)
	}
	var probes []ryn.ProbeResult
	if err := json.Unmarshal(probeResp.Result, &probes); err != nil {
		t.Fatalf("unmarshal probes: %v", err)
	}
	if len(probes) != 5 {
		t.Fatalf("expected 5 fake probes, got %d", len(probes))
	}

	// 2. session.open (with Flight Recorder)
	openResp := c.call("session.open", map[string]any{
		"provider":    "pi",
		"work_dir":    workDir,
		"model":       "fake-model",
		"record_path": recPath,
	})
	if openResp.Error != nil {
		t.Fatalf("session.open error: %+v", openResp.Error)
	}
	var openOut struct {
		SessionID    string           `json:"session_id"`
		Capabilities ryn.Capabilities `json:"capabilities"`
	}
	if err := json.Unmarshal(openResp.Result, &openOut); err != nil || openOut.SessionID == "" {
		t.Fatalf("unexpected open result: %s err=%v", openResp.Result, err)
	}

	// 3. turn.deliver when idle -> queued
	delResp := c.call("turn.deliver", map[string]any{
		"session_id": openOut.SessionID,
		"text":       "queued note",
	})
	if delResp.Error != nil {
		t.Fatalf("turn.deliver error: %+v", delResp.Error)
	}
	var delCtrl ryn.ControlResult
	if err := json.Unmarshal(delResp.Result, &delCtrl); err != nil || delCtrl.Status != ryn.ControlQueued {
		t.Fatalf("expected queued control result, got %s err=%v", delResp.Result, err)
	}

	// 4. turn.start -> {turn_id} + event notifications
	turnResp := c.call("turn.start", map[string]any{
		"session_id": openOut.SessionID,
		"prompt":     "hello fake",
	})
	if turnResp.Error != nil {
		t.Fatalf("turn.start error: %+v", turnResp.Error)
	}
	var turnOut struct {
		TurnID string `json:"turn_id"`
	}
	if err := json.Unmarshal(turnResp.Result, &turnOut); err != nil || turnOut.TurnID == "" {
		t.Fatalf("unexpected turn.start result: %s err=%v", turnResp.Result, err)
	}

	var gotEvents []ryn.Event
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-c.events:
			gotEvents = append(gotEvents, ev)
			if ev.Type == ryn.EventTurnCompleted {
				goto turnDone
			}
		case <-deadline:
			t.Fatalf("timeout waiting for turn_completed; got %d events", len(gotEvents))
		}
	}
turnDone:
	if len(gotEvents) < 3 || gotEvents[0].Type != ryn.EventTurnStarted || gotEvents[0].TurnID != turnOut.TurnID {
		t.Fatalf("unexpected event stream: %+v", gotEvents)
	}

	// 5. session.compact
	compResp := c.call("session.compact", map[string]any{"session_id": openOut.SessionID})
	if compResp.Error != nil {
		t.Fatalf("session.compact error: %+v", compResp.Error)
	}
	var compCtrl ryn.ControlResult
	if err := json.Unmarshal(compResp.Result, &compCtrl); err != nil || compCtrl.Status != ryn.ControlAccepted {
		t.Fatalf("expected compact accepted, got %s", compResp.Result)
	}

	// 6. session.reset
	resetResp := c.call("session.reset", map[string]any{"session_id": openOut.SessionID})
	if resetResp.Error != nil {
		t.Fatalf("session.reset error: %+v", resetResp.Error)
	}

	// 7. session.close -> {metrics}
	closeResp := c.call("session.close", map[string]any{"session_id": openOut.SessionID})
	if closeResp.Error != nil {
		t.Fatalf("session.close error: %+v", closeResp.Error)
	}
	var closeOut struct {
		Metrics ryn.SessionMetrics `json:"metrics"`
	}
	if err := json.Unmarshal(closeResp.Result, &closeOut); err != nil || closeOut.Metrics.Turns != 1 {
		t.Fatalf("unexpected session.close metrics: %s err=%v", closeResp.Result, err)
	}

	// Verify Flight Recorder file was written and replays cleanly.
	replayRes, err := ryntest.ReplayFile(context.Background(), recPath, ryntest.ReplayOptions{})
	if err != nil || len(replayRes.Turns) != 1 {
		t.Fatalf("expected 1 replayed turn from server recording, got turns=%d err=%v", len(replayRes.Turns), err)
	}
}

func TestServerSteerAbortErrorsAndConcurrentSessions(t *testing.T) {
	workDir := t.TempDir()

	var tracked []*ryntest.FakeSession
	var trackMu sync.Mutex

	c := startTestServer(t, server.Options{
		Fake: true,
		FakeFactory: func(p ryn.Provider) ryn.AdapterFactory {
			if p == ryn.ProviderCodex {
				fa := ryntest.NewFakeAdapter(ryntest.FakeConfig{
					Provider: ryn.ProviderCodex,
					Turns: []ryntest.ScriptedTurn{
						{
							Text:         "working",
							WaitForAbort: true,
						},
					},
				})
				return &trackingAdapter{inner: fa, onOpen: func(s *ryntest.FakeSession) {
					trackMu.Lock()
					tracked = append(tracked, s)
					trackMu.Unlock()
				}}
			}
			return server.NewDefaultFakeAdapter(p)
		},
	})

	// 1. Refuse-on-open error code mapping (acp does not support isolation).
	badOpen := c.call("session.open", map[string]any{
		"provider":  "acp",
		"work_dir":  workDir,
		"isolation": map[string]any{"mode": "isolated", "base_dir": t.TempDir()},
	})
	if badOpen.Error == nil || badOpen.Error.Code != -32000 {
		t.Fatalf("expected ryn error for acp isolation, got %+v", badOpen)
	}
	var ed struct {
		Code ryn.ErrorCode `json:"code"`
	}
	_ = json.Unmarshal(badOpen.Error.Data, &ed)
	if ed.Code != ryn.ErrUnsupportedCapability {
		t.Fatalf("expected ErrUnsupportedCapability, got %q", ed.Code)
	}

	// 2. Method not found (-32601).
	notFound := c.call("no.such.method", nil)
	if notFound.Error == nil || notFound.Error.Code != -32601 {
		t.Fatalf("expected -32601 method not found, got %+v", notFound)
	}

	// 3. Open two concurrent sessions: codex (wait-for-abort) and pi (fast).
	openCodex := c.call("session.open", map[string]any{"provider": "codex", "work_dir": workDir})
	openPi := c.call("session.open", map[string]any{"provider": "pi", "work_dir": workDir})
	var sCodex, sPi struct {
		SessionID string `json:"session_id"`
	}
	_ = json.Unmarshal(openCodex.Result, &sCodex)
	_ = json.Unmarshal(openPi.Result, &sPi)

	// Start long turn on codex.
	tCodex := c.call("turn.start", map[string]any{"session_id": sCodex.SessionID, "prompt": "long"})
	if tCodex.Error != nil {
		t.Fatalf("codex turn.start error: %+v", tCodex.Error)
	}

	// Wait for codex initial text event so turn is definitely active.
	waitForEvent := func(sessID string, evType ryn.EventType, substr string) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case ev := <-c.events:
				if ev.SessionID == sessID && ev.Type == evType && (substr == "" || strings.Contains(ev.Text, substr)) {
					return
				}
			case <-deadline:
				t.Fatalf("timeout waiting for event %s (%s) on %s", evType, substr, sessID)
			}
		}
	}
	waitForEvent(sCodex.SessionID, ryn.EventTextDelta, "working")

	// While codex turn is active, run a full concurrent turn on pi!
	tPi := c.call("turn.start", map[string]any{"session_id": sPi.SessionID, "prompt": "fast"})
	if tPi.Error != nil {
		t.Fatalf("pi turn.start error: %+v", tPi.Error)
	}
	waitForEvent(sPi.SessionID, ryn.EventTurnCompleted, "")

	// Steer active codex turn.
	steerResp := c.call("turn.steer", map[string]any{"session_id": sCodex.SessionID, "text": "course correct"})
	if steerResp.Error != nil {
		t.Fatalf("turn.steer error: %+v", steerResp.Error)
	}
	waitForEvent(sCodex.SessionID, ryn.EventTextDelta, "course correct")

	// Abort active codex turn.
	abortResp := c.call("turn.abort", map[string]any{"session_id": sCodex.SessionID})
	if abortResp.Error != nil {
		t.Fatalf("turn.abort error: %+v", abortResp.Error)
	}
	waitForEvent(sCodex.SessionID, ryn.EventTurnCompleted, "")

	// Close stdin without calling session.close -> server shutdown must close all active sessions!
	_ = c.inW.Close()
	select {
	case <-c.done:
		if c.doneErr != nil {
			t.Fatalf("server Serve returned error: %v", c.doneErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for server EOF shutdown")
	}

	trackMu.Lock()
	defer trackMu.Unlock()
	if len(tracked) != 1 || !tracked[0].Closed() {
		t.Fatalf("expected server shutdown to close remaining tracked session")
	}
}

type trackingAdapter struct {
	inner  *ryntest.FakeAdapter
	onOpen func(*ryntest.FakeSession)
}

func (a *trackingAdapter) Provider() ryn.Provider         { return a.inner.Provider() }
func (a *trackingAdapter) Capabilities() ryn.Capabilities { return a.inner.Capabilities() }
func (a *trackingAdapter) Probe(ctx context.Context, cmd ...string) ryn.ProbeResult {
	return a.inner.Probe(ctx, cmd...)
}
func (a *trackingAdapter) Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	s, err := a.inner.Open(ctx, cfg)
	if err == nil {
		if fs, ok := s.(*ryntest.FakeSession); ok && a.onOpen != nil {
			a.onOpen(fs)
		}
	}
	return s, err
}

func TestServerProtocolErrorHandlingAndSingleProbe(t *testing.T) {
	c := startTestServer(t, server.Options{Fake: true})

	// 1. Single-provider probe.
	pResp := c.call("probe", map[string]any{"provider": "agy"})
	if pResp.Error != nil {
		t.Fatalf("single probe error: %+v", pResp.Error)
	}
	var probes []ryn.ProbeResult
	if err := json.Unmarshal(pResp.Result, &probes); err != nil || len(probes) != 1 || probes[0].Provider != ryn.ProviderAgy {
		t.Fatalf("unexpected single probe: %s err=%v", pResp.Result, err)
	}

	// 2. Unknown session_id across control methods returns -32000 with ErrInvalidConfig.
	for _, m := range []string{"turn.start", "turn.steer", "turn.deliver", "turn.abort", "session.compact", "session.reset", "session.close"} {
		resp := c.call(m, map[string]any{"session_id": "missing-sess", "prompt": "hi", "text": "hi"})
		if resp.Error == nil || resp.Error.Code != -32000 {
			t.Fatalf("method %s expected -32000 for unknown session, got %+v", m, resp)
		}
	}

	// 3. Invalid params (-32602).
	badParams := c.call("turn.start", map[string]any{"session_id": ""})
	if badParams.Error == nil || badParams.Error.Code != -32602 {
		t.Fatalf("expected -32602 for empty session_id, got %+v", badParams)
	}

	// 4. Non-graceful session.close.
	openResp := c.call("session.open", map[string]any{"provider": "pi", "work_dir": t.TempDir()})
	var openOut struct {
		SessionID string `json:"session_id"`
	}
	_ = json.Unmarshal(openResp.Result, &openOut)
	closeResp := c.call("session.close", map[string]any{"session_id": openOut.SessionID, "graceful": false})
	if closeResp.Error != nil {
		t.Fatalf("non-graceful close error: %+v", closeResp.Error)
	}

	// 5. Raw invalid JSON triggers -32700 Parse error without crashing server.
	var outBuf, errBuf bytes.Buffer
	rawSrv := server.New(server.Options{
		In:     strings.NewReader("{bad-json\n{\"jsonrpc\":\"1.0\",\"id\":1,\"method\":\"probe\"}\n"),
		Out:    &outBuf,
		ErrOut: &errBuf,
		Fake:   true,
	})
	if err := rawSrv.Serve(context.Background()); err != nil {
		t.Fatalf("Serve failed on bad input: %v", err)
	}
	if !strings.Contains(outBuf.String(), "-32700") || !strings.Contains(outBuf.String(), "-32600") {
		t.Fatalf("expected -32700 and -32600 errors, got:\n%s", outBuf.String())
	}
}
