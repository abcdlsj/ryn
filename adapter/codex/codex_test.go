package codex_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
	_ "github.com/abcdlsj/ryn/adapter/codex"
	"github.com/abcdlsj/ryn/recorder"
	"github.com/abcdlsj/ryn/session"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func codexHelperCmd(t *testing.T, mode string) ([]string, map[string]string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := []string{exe, "-test.run=^TestHelperCodexServer$", "--"}
	env := map[string]string{
		"GO_WANT_CODEX_HELPER": "1",
		"CODEX_FAKE_MODE":      mode,
	}
	return cmd, env
}

// TestHelperCodexServer acts as a deterministic fake `codex app-server --stdio` subprocess.
func TestHelperCodexServer(t *testing.T) {
	if os.Getenv("GO_WANT_CODEX_HELPER") != "1" {
		return
	}
	mode := os.Getenv("CODEX_FAKE_MODE")

	// Handle `--version` probe.
	for _, arg := range os.Args {
		if arg == "--version" {
			fmt.Println("codex-cli 0.99.0-fake")
			os.Exit(0)
		}
	}

	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Println(string(b))
	}

	br := bufio.NewReader(os.Stdin)
	threadID := "thr-1"
	turnSeq := 0
	var activeTurnID string
	var steered bool

	for {
		line, err := br.ReadBytes('\n')
		if err != nil {
			os.Exit(0)
		}
		var req struct {
			ID     *int64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(line, &req) != nil {
			continue
		}
		switch req.Method {
		case "initialize":
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"serverInfo": map[string]any{"name": "fake-codex"}}})

		case "initialized":
			// notification

		case "thread/start":
			reportedModel := "gpt-5.4"
			if mode == "model_mismatch" {
				reportedModel = "gpt-4o-mini"
			}
			writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"thread": map[string]any{"id": threadID, "model": reportedModel}},
			})

		case "thread/resume":
			var p struct {
				ThreadID string `json:"threadId"`
			}
			_ = json.Unmarshal(req.Params, &p)
			threadID = p.ThreadID
			writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"thread": map[string]any{"id": threadID, "model": "gpt-5.4"}},
			})

		case "turn/start":
			turnSeq++
			activeTurnID = fmt.Sprintf("turn-%d", turnSeq)
			var p struct {
				Input []struct {
					Text string `json:"text"`
				} `json:"input"`
			}
			_ = json.Unmarshal(req.Params, &p)
			prompt := ""
			if len(p.Input) > 0 {
				prompt = p.Input[0].Text
			}

			writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"turn": map[string]any{"id": activeTurnID}},
			})

			switch mode {
			case "normal", "compact_wait", "compact_failed", "compact_interrupted", "compact_exit", "compact_early":
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/reasoning/delta", "params": map[string]any{"threadId": threadID, "delta": "thinking..."}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/started", "params": map[string]any{"threadId": threadID, "turnId": activeTurnID, "item": map[string]any{"id": "cmd-1", "type": "commandExecution", "command": "go test ./..."}}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/completed", "params": map[string]any{"threadId": threadID, "turnId": activeTurnID, "item": map[string]any{"id": "cmd-1", "type": "commandExecution"}}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": map[string]any{"threadId": threadID, "delta": "echo:" + prompt}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "thread/tokenUsage/updated", "params": map[string]any{
					"threadId": threadID,
					"tokenUsage": map[string]any{
						"modelContextWindow": 100000,
						"last": map[string]any{
							"inputTokens": 400, "cachedInputTokens": 100, "outputTokens": 50, "reasoningTokens": 20, "totalTokens": 570,
						},
					},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "turn/completed", "params": map[string]any{"threadId": threadID, "turn": map[string]any{"id": activeTurnID, "status": "completed"}}})

			case "wait_steer_abort":
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": map[string]any{"threadId": threadID, "delta": "started"}})

			case "budget":
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/started", "params": map[string]any{"threadId": threadID, "turnId": activeTurnID, "item": map[string]any{"id": "c1", "type": "commandExecution"}}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/completed", "params": map[string]any{"threadId": threadID, "turnId": activeTurnID, "item": map[string]any{"id": "c1", "type": "commandExecution"}}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/started", "params": map[string]any{"threadId": threadID, "turnId": activeTurnID, "item": map[string]any{"id": "c2", "type": "commandExecution"}}})
				// Wait for turn/interrupt from client.
			}

		case "turn/steer":
			var p struct {
				ExpectedTurnID string `json:"expectedTurnId"`
				Input          []struct {
					Text string `json:"text"`
				} `json:"input"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.ExpectedTurnID != activeTurnID {
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32000, "message": "expectedTurnId mismatch"}})
				continue
			}
			steered = true
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"ok": true}})
			if len(p.Input) > 0 {
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": map[string]any{"threadId": threadID, "delta": "|steer:" + p.Input[0].Text}})
			}

		case "turn/interrupt":
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"ok": true}})
			status := "interrupted"
			if steered && mode == "wait_steer_abort" {
				status = "interrupted"
			}
			writeJSON(map[string]any{"jsonrpc": "2.0", "method": "turn/completed", "params": map[string]any{"threadId": threadID, "turn": map[string]any{"id": activeTurnID, "status": status}}})

		case "thread/compact/start":
			notify := func(method, thread, id, status string) {
				writeJSON(map[string]any{"method": method, "params": map[string]any{
					"threadId": thread, "turn": map[string]any{"id": id, "status": status},
				}})
			}
			ack := func() { writeJSON(map[string]any{"id": req.ID, "result": map[string]any{}}) }
			if mode != "compact_early" {
				ack()
			}
			notify("turn/completed", threadID, activeTurnID, "completed")
			notify("turn/started", threadID, "compact", "inProgress")
			notify("turn/completed", "other", "compact", "completed")
			notify("turn/completed", threadID, activeTurnID, "completed")
			switch mode {
			case "compact_exit":
				os.Exit(0)
			case "compact_wait":
				continue
			case "compact_interrupted":
				notify("turn/completed", threadID, "compact", "interrupted")
			case "compact_failed":
				notify("turn/completed", threadID, "compact", "failed")
			default:
				writeJSON(map[string]any{"method": "item/completed", "params": map[string]any{
					"threadId": threadID, "turnId": "compact", "item": map[string]any{"type": "contextCompaction"},
				}})
				notify("turn/completed", threadID, "compact", "completed")
			}
			if mode == "compact_early" {
				ack()
			}
		}
	}
}

func TestCodexFullLifecycleRecorderAndReplay(t *testing.T) {
	workDir := t.TempDir()
	isoDir := t.TempDir()
	recPath := filepath.Join(t.TempDir(), "codex.jsonl")
	rec, err := recorder.OpenFile(recPath, recorder.Options{
		Header: &recorder.Header{Provider: ryn.ProviderCodex, Model: "gpt-5.4"},
	})
	if err != nil {
		t.Fatal(err)
	}

	cmd, env := codexHelperCmd(t, "normal")
	var rawFrames int
	var obsOpened, obsClosed bool

	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:  ryn.ProviderCodex,
		Command:   cmd,
		WorkDir:   workDir,
		Model:     "gpt-5.4",
		Effort:    "medium",
		Env:       env,
		Isolation: ryn.Isolated(isoDir),
		Recorder:  rec,
		RawFrameSink: func(ryn.RawFrame) {
			rawFrames++
		},
		Observer: ryn.ObserverHooks{
			SessionOpen:  func(context.Context, ryn.SessionInfo) { obsOpened = true },
			SessionClose: func(context.Context, ryn.SessionInfo, ryn.SessionMetrics) { obsClosed = true },
		},
	})
	if err != nil {
		t.Fatalf("ryn.Open codex failed: %v", err)
	}

	var events []ryn.Event
	res, err := sess.RunTurn(context.Background(), ryn.Turn{
		SystemPrompt: "Be concise.",
		Prompt:       "hello codex",
		OnEvent:      func(e ryn.Event) { events = append(events, e) },
	})
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if res.Text != "echo:hello codex" || res.Reasoning != "thinking..." || res.StopReason != ryn.StopReasonEndTurn {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}
	if res.Usage.InputTokens != 400 || res.Usage.ContextWindowTokens != 100000 {
		t.Fatalf("unexpected usage: %+v", res.Usage)
	}
	if res.Metrics.ToolCalls != 1 || res.Metrics.ToolStats["bash"].Calls != 1 {
		t.Fatalf("unexpected tool metrics: %+v", res.Metrics)
	}
	if rawFrames == 0 {
		t.Fatalf("expected RawFrameSink to receive wire frames")
	}

	// Compact while idle.
	ctrl, err := sess.Compact(context.Background())
	if err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Compact failed: ctrl=%+v err=%v", ctrl, err)
	}
	if sess.Metrics().CompactCount != 1 {
		t.Fatalf("expected CompactCount=1, got %d", sess.Metrics().CompactCount)
	}

	if err := sess.GracefulClose(context.Background()); err != nil {
		t.Fatalf("GracefulClose failed: %v", err)
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	if !obsOpened || !obsClosed {
		t.Fatalf("expected Observer open & close hooks fired")
	}

	// Offline replay of recorded Flight Recorder file.
	replayRes, err := ryntest.ReplayFile(context.Background(), recPath, ryntest.ReplayOptions{})
	if err != nil {
		t.Fatalf("ReplayFile failed: %v", err)
	}
	if len(replayRes.Turns) != 1 || replayRes.Turns[0].Text != "echo:hello codex" || len(replayRes.Frames) == 0 {
		t.Fatalf("unexpected replay result: turns=%+v frames=%d", replayRes.Turns, len(replayRes.Frames))
	}
}

func TestCodexSteerDeliverAbortAndReset(t *testing.T) {
	cmd, env := codexHelperCmd(t, "wait_steer_abort")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderCodex,
		Command:  cmd,
		WorkDir:  t.TempDir(),
		Env:      env,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// Deliver when idle queues message.
	ctrl, err := sess.Deliver(context.Background(), "queued-before-turn")
	if err != nil || ctrl.Status != ryn.ControlQueued {
		t.Fatalf("expected ControlQueued, got ctrl=%+v err=%v", ctrl, err)
	}

	started := make(chan struct{})
	steeredCh := make(chan struct{})
	done := make(chan struct{})
	var res *ryn.TurnResult
	var runErr error

	go func() {
		defer close(done)
		res, runErr = sess.RunTurn(context.Background(), ryn.Turn{
			Prompt: "long work",
			OnEvent: func(e ryn.Event) {
				if e.Type == ryn.EventTextDelta && e.Text == "started" {
					close(started)
				}
				if e.Type == ryn.EventTextDelta && strings.Contains(e.Text, "|steer:adjust") {
					close(steeredCh)
				}
			},
		})
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for turn start")
	}

	// Steer active turn.
	ctrl, err = sess.Steer(context.Background(), "adjust")
	if err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Steer failed: ctrl=%+v err=%v", ctrl, err)
	}
	select {
	case <-steeredCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for steer delta")
	}

	// Abort active turn.
	ctrl, err = sess.Abort(context.Background())
	if err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Abort failed: ctrl=%+v err=%v", ctrl, err)
	}
	<-done

	if !ryn.IsCode(runErr, ryn.ErrAborted) || res.StopReason != ryn.StopReasonAborted {
		t.Fatalf("expected ErrAborted, got res=%+v err=%v", res, runErr)
	}
	if sess.Metrics().SteerCount != 1 || sess.Metrics().AbortCount != 1 {
		t.Fatalf("unexpected control metrics: %+v", sess.Metrics())
	}

	if err := sess.Reset(context.Background()); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}
}

func TestCodexResumeFingerprintHitAndMismatch(t *testing.T) {
	storePath := filepath.Join(t.TempDir(), "sessions.json")
	store, err := session.NewFileStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir()
	cmd, env := codexHelperCmd(t, "normal")

	// Session 1 creates and persists thread "thr-1".
	s1, err := ryn.Open(context.Background(), ryn.Config{
		Provider:     ryn.ProviderCodex,
		Command:      cmd,
		WorkDir:      workDir,
		Model:        "gpt-5.4",
		Env:          env,
		SessionStore: store,
		SessionKey:   "agent-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s1.RunTurn(context.Background(), ryn.Turn{SystemPrompt: "sys-v1", Prompt: "turn1"}); err != nil {
		t.Fatal(err)
	}
	_ = s1.Close()

	rec, ok, err := store.Get("agent-1")
	if err != nil || !ok || rec.ProviderSessionID != "thr-1" {
		t.Fatalf("expected persisted thread thr-1, got rec=%+v ok=%v err=%v", rec, ok, err)
	}

	// Session 2 with same fingerprint hits thread/resume.
	var resumedFrameSeen bool
	s2, err := ryn.Open(context.Background(), ryn.Config{
		Provider:     ryn.ProviderCodex,
		Command:      cmd,
		WorkDir:      workDir,
		Model:        "gpt-5.4",
		Env:          env,
		SessionStore: store,
		SessionKey:   "agent-1",
		RawFrameSink: func(f ryn.RawFrame) {
			if f.Direction == ryn.FrameIn && strings.Contains(string(f.Payload), `"thread/resume"`) {
				resumedFrameSeen = true
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s2.RunTurn(context.Background(), ryn.Turn{SystemPrompt: "sys-v1", Prompt: "turn2"}); err != nil {
		t.Fatal(err)
	}
	_ = s2.Close()
	if !resumedFrameSeen {
		t.Fatalf("expected thread/resume on matching fingerprint")
	}

	// Session 3 with different system prompt invalidates and runs thread/start.
	var startFrameSeen bool
	s3, err := ryn.Open(context.Background(), ryn.Config{
		Provider:     ryn.ProviderCodex,
		Command:      cmd,
		WorkDir:      workDir,
		Model:        "gpt-5.4",
		Env:          env,
		SessionStore: store,
		SessionKey:   "agent-1",
		RawFrameSink: func(f ryn.RawFrame) {
			if f.Direction == ryn.FrameIn && strings.Contains(string(f.Payload), `"thread/start"`) {
				startFrameSeen = true
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s3.RunTurn(context.Background(), ryn.Turn{SystemPrompt: "sys-v2", Prompt: "turn3"}); err != nil {
		t.Fatal(err)
	}
	_ = s3.Close()
	if !startFrameSeen {
		t.Fatalf("expected thread/start after fingerprint mismatch")
	}
}

func TestCodexGuardrailBudgetAndModelMismatch(t *testing.T) {
	// 1. Tool budget exceeded.
	cmd, env := codexHelperCmd(t, "budget")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:   ryn.ProviderCodex,
		Command:    cmd,
		WorkDir:    t.TempDir(),
		Env:        env,
		Guardrails: ryn.GuardrailsConfig{MaxToolCallsPerTurn: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	res, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "run two tools"})
	if !ryn.IsCode(err, ryn.ErrBudgetExceeded) || res.StopReason != ryn.StopReasonBudgetExceeded {
		t.Fatalf("expected ErrBudgetExceeded, got res=%+v err=%v", res, err)
	}

	// 2. Strict model mismatch.
	cmd2, env2 := codexHelperCmd(t, "model_mismatch")
	sess2, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderCodex,
		Command:  cmd2,
		WorkDir:  t.TempDir(),
		Model:    "gpt-5.4",
		Env:      env2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	_, err = sess2.RunTurn(context.Background(), ryn.Turn{Prompt: "hi"})
	if !ryn.IsCode(err, ryn.ErrModelMismatch) {
		t.Fatalf("expected ErrModelMismatch, got %v", err)
	}
}

func TestCodexProbe(t *testing.T) {
	t.Setenv("GO_WANT_CODEX_HELPER", "1")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pr := ryn.Probe(context.Background(), ryn.ProviderCodex, exe, "-test.run=^TestHelperCodexServer$", "--")
	if !pr.Installed || !strings.Contains(pr.Version, "0.99.0-fake") {
		t.Fatalf("unexpected probe result: %+v", pr)
	}
}

func compactSession(t *testing.T, mode string, sink func(ryn.RawFrame)) ryn.Session {
	t.Helper()
	cmd, env := codexHelperCmd(t, mode)
	sess, err := ryn.Open(t.Context(), ryn.Config{
		Provider: ryn.ProviderCodex, Command: cmd, Env: env,
		WorkDir: t.TempDir(), Isolation: ryn.Isolated(t.TempDir()), RawFrameSink: sink,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	if _, err := sess.RunTurn(t.Context(), ryn.Turn{Prompt: "seed"}); err != nil {
		t.Fatal(err)
	}
	return sess
}

func TestCodexQueuesInputUntilCompactTurnEnds(t *testing.T) {
	// Pause the reader just before dispatching the terminal notification.
	// The ACK and item/completed have both been delivered at this point.
	atEnd, release := make(chan struct{}), make(chan struct{})
	sess := compactSession(t, "normal", func(f ryn.RawFrame) {
		var ev struct {
			Method string
			Params struct {
				ThreadID string
				Turn     struct{ ID string }
			}
		}
		if f.Direction == ryn.FrameOut && json.Unmarshal(f.Payload, &ev) == nil &&
			ev.Method == "turn/completed" && ev.Params.ThreadID == "thr-1" && ev.Params.Turn.ID == "compact" {
			close(atEnd)
			<-release
		}
	})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := sess.Compact(ctx)
		done <- err
	}()
	select {
	case <-atEnd:
	case <-ctx.Done():
		t.Fatal("missing compact notification")
	}
	if res, err := sess.Deliver(ctx, "queued"); err != nil || res.Status != ryn.ControlQueued {
		t.Fatalf("Deliver during compaction = %+v, %v", res, err)
	}
	next := make(chan error, 1)
	go func() {
		res, err := sess.RunTurn(ctx, ryn.Turn{Prompt: "next"})
		if err == nil && res.Text != "echo:queued\n\nnext" {
			err = fmt.Errorf("unexpected queued turn: %q", res.Text)
		}
		next <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("Compact returned before its turn completed: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if sess.Metrics().CompactCount != 0 {
		t.Fatal("premature compact metric")
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-next; err != nil {
		t.Fatal(err)
	}
	if sess.Metrics().CompactCount != 1 {
		t.Fatal("expected exactly one completed compact")
	}
}

func TestCodexCompactTerminalStates(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want ryn.ErrorCode
	}{
		{"compact_early", ""},
		{"compact_failed", ryn.ErrProtocolError},
		{"compact_interrupted", ryn.ErrAborted},
		{"compact_exit", ryn.ErrProcessExited},
		{"compact_wait", ryn.ErrTimeout},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			s := compactSession(t, tc.mode, nil)
			timeout := 5 * time.Second
			if tc.mode == "compact_wait" {
				timeout = 150 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			r, err := s.Compact(ctx)
			if tc.want == "" {
				if err != nil || r.Status != ryn.ControlAccepted || s.Metrics().CompactCount != 1 {
					t.Fatalf("early completion dropped: %+v, %v", r, err)
				}
			} else if ryn.CodeOf(err) != tc.want || r.Status != ryn.ControlRejected || s.Metrics().CompactCount != 0 {
				t.Fatalf("expected %s, got %+v, %v", tc.want, r, err)
			}
			if _, err := s.RunTurn(t.Context(), ryn.Turn{Prompt: "after"}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCodexCompactCancelAndClose(t *testing.T) {
	for _, action := range []string{"cancel", "close"} {
		t.Run(action, func(t *testing.T) {
			started := make(chan struct{})
			s := compactSession(t, "compact_wait", func(f ryn.RawFrame) {
				if f.Direction == ryn.FrameOut && strings.Contains(string(f.Payload), `"method":"turn/started"`) {
					close(started)
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := s.Compact(ctx); done <- err }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("compact did not start")
			}
			if action == "close" {
				_ = s.Close()
			} else {
				cancel()
			}
			if err := <-done; ryn.CodeOf(err) != ryn.ErrAborted || s.Metrics().CompactCount != 0 {
				t.Fatalf("expected canceled compact, got %v", err)
			}
		})
	}
}
