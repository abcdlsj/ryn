package pi_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
	_ "github.com/abcdlsj/ryn/adapter/pi"
	"github.com/abcdlsj/ryn/recorder"
	"github.com/abcdlsj/ryn/session"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func piHelperCmd(t *testing.T, mode, sessFile string) ([]string, map[string]string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := []string{exe, "-test.run=^TestHelperPiProcess$", "--"}
	env := map[string]string{
		"GO_WANT_PI_HELPER": "1",
		"PI_FAKE_MODE":      mode,
		"PI_FAKE_SESSFILE":  sessFile,
	}
	return cmd, env
}

// TestHelperPiProcess simulates `pi --mode rpc` JSONL RPC.
func TestHelperPiProcess(t *testing.T) {
	if os.Getenv("GO_WANT_PI_HELPER") != "1" {
		return
	}
	mode := os.Getenv("PI_FAKE_MODE")
	sessFile := os.Getenv("PI_FAKE_SESSFILE")

	var sysFile string
	var resumeFile string
	for i := 0; i < len(os.Args); i++ {
		switch os.Args[i] {
		case "--version":
			fmt.Println("pi 0.42.0-fake")
			os.Exit(0)
		case "--system-prompt":
			if i+1 < len(os.Args) {
				sysFile = os.Args[i+1]
			}
		case "--session":
			if i+1 < len(os.Args) {
				resumeFile = os.Args[i+1]
			}
		}
	}

	var writeMu sync.Mutex
	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		writeMu.Lock()
		fmt.Println(string(b))
		writeMu.Unlock()
	}

	br := bufio.NewReader(os.Stdin)
	statsTurn := 0
	autoRetryDisabled := false
	var streaming atomic.Bool
	for {
		line, err := br.ReadBytes('\n')
		if err != nil {
			os.Exit(0)
		}
		var req struct {
			ID      string `json:"id"`
			Type    string `json:"type"`
			Message string `json:"message"`
			Enabled *bool  `json:"enabled"`
		}
		if json.Unmarshal(line, &req) != nil {
			continue
		}

		switch req.Type {
		case "set_auto_retry":
			if mode == "legacy_no_set_auto_retry" {
				writeJSON(map[string]any{
					"type":    "response",
					"id":      req.ID,
					"success": false,
					"error":   "Unknown command: set_auto_retry",
				})
				continue
			}
			if req.Enabled != nil && !*req.Enabled {
				autoRetryDisabled = true
			}
			writeJSON(map[string]any{"type": "response", "id": req.ID, "success": true, "data": map[string]any{}})

		case "get_state":
			resolvedID := "claude-sonnet-4"
			if mode == "model_mismatch" {
				resolvedID = "fallback-other-model"
			}
			sf := sessFile
			if resumeFile != "" {
				sf = resumeFile
			}
			writeJSON(map[string]any{
				"type":    "response",
				"id":      req.ID,
				"success": true,
				"data": map[string]any{
					"sessionFile": sf,
					"isStreaming": streaming.Load(),
					"model":       map[string]any{"provider": "anthropic", "id": resolvedID},
				},
			})

		case "prompt":
			if mode == "prompt_busy_error" && resumeFile == "" {
				writeJSON(map[string]any{
					"type":    "response",
					"id":      req.ID,
					"success": false,
					"error":   "Agent is already processing. Specify streamingBehavior ('steer' or 'followUp') to queue the message.",
				})
				continue
			}
			if mode == "stuck_abort" && resumeFile == "" && statsTurn > 0 {
				writeJSON(map[string]any{
					"type":    "response",
					"id":      req.ID,
					"success": false,
					"error":   "Agent is already processing. Specify streamingBehavior ('steer' or 'followUp') to queue the message.",
				})
				continue
			}
			if mode == "prompt_handled" {
				writeJSON(map[string]any{
					"type":    "response",
					"id":      req.ID,
					"success": true,
					"data":    map[string]any{"disposition": "handled"},
				})
				continue
			}
			writeJSON(map[string]any{"type": "response", "id": req.ID, "success": true, "data": map[string]any{}})
			switch mode {
			case "normal":
				prefix := ""
				if sysFile != "" {
					if raw, err := os.ReadFile(sysFile); err == nil {
						prefix = "[" + strings.TrimSpace(string(raw)) + "]"
					}
				}
				if resumeFile != "" {
					prefix += "[resumed]"
				}
				writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "thinking_delta", "delta": "plan"}})
				writeJSON(map[string]any{"type": "tool_execution_start", "toolCallId": "tc1", "toolName": "bash", "args": map[string]any{"cmd": "echo ok"}})
				writeJSON(map[string]any{"type": "tool_execution_end", "toolCallId": "tc1", "toolName": "bash", "isError": false})
				writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": prefix + "pi:" + req.Message}})
				writeJSON(map[string]any{"type": "agent_end", "aborted": false})

			case "wait_steer_abort":
				writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "running"}})

			case "budget":
				writeJSON(map[string]any{"type": "tool_execution_start", "toolCallId": "t1", "toolName": "bash"})
				writeJSON(map[string]any{"type": "tool_execution_end", "toolCallId": "t1", "toolName": "bash"})
				writeJSON(map[string]any{"type": "tool_execution_start", "toolCallId": "t2", "toolName": "bash"})

			case "cumulative_stats":
				writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "ok:" + req.Message}})
				writeJSON(map[string]any{"type": "agent_end"})

			case "agent_end_msg_error":
				writeJSON(map[string]any{
					"type": "agent_end",
					"messages": []map[string]any{
						{"role": "user", "content": "hi"},
						{"role": "assistant", "stopReason": "error", "errorMessage": "rate limit hit"},
					},
				})

			case "agent_end_msg_aborted":
				writeJSON(map[string]any{
					"type": "agent_end",
					"messages": []map[string]any{
						{"role": "user", "content": "hi"},
						{"role": "assistant", "stopReason": "aborted"},
					},
				})

			case "stuck_abort", "prompt_busy_error":
				if resumeFile != "" {
					writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "[resumed]ok:" + req.Message}})
					writeJSON(map[string]any{"type": "agent_end", "aborted": false})
				} else {
					statsTurn++
					writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "running"}})
				}

			case "clean_abort_reuse":
				if req.Message == "hang" {
					writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "running"}})
				} else {
					writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": fmt.Sprintf("pid=%d:%s", os.Getpid(), req.Message)}})
					writeJSON(map[string]any{"type": "agent_end", "aborted": false})
				}

			case "verify_auto_retry_disabled":
				writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": fmt.Sprintf("disabled=%t", autoRetryDisabled)}})
				writeJSON(map[string]any{"type": "agent_end", "aborted": false})
				writeJSON(map[string]any{"type": "agent_settled", "aborted": false})

			case "legacy_no_set_auto_retry":
				writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "legacy:" + req.Message}})
				writeJSON(map[string]any{"type": "agent_end", "aborted": false})

			case "will_retry_error":
				if resumeFile != "" {
					writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "[resumed]ok:" + req.Message}})
					writeJSON(map[string]any{"type": "agent_end", "aborted": false, "willRetry": false})
					writeJSON(map[string]any{"type": "agent_settled", "aborted": false})
				} else {
					streaming.Store(true)
					writeJSON(map[string]any{
						"type":      "agent_end",
						"willRetry": true,
						"messages": []map[string]any{
							{"role": "user", "content": req.Message},
							{"role": "assistant", "stopReason": "error", "errorMessage": "Connection error.: other side closed (UND_ERR_SOCKET)"},
						},
					})
				}

			case "delayed_settle":
				streaming.Store(true)
				writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": fmt.Sprintf("pid=%d:%s", os.Getpid(), req.Message)}})
				writeJSON(map[string]any{"type": "agent_end", "aborted": false, "willRetry": false})
				go func() {
					time.Sleep(50 * time.Millisecond)
					streaming.Store(false)
					writeJSON(map[string]any{"type": "agent_settled", "aborted": false})
				}()

			case "stuck_post_run":
				if resumeFile != "" {
					writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "[resumed]ok:" + req.Message}})
					writeJSON(map[string]any{"type": "agent_end", "aborted": false})
					writeJSON(map[string]any{"type": "agent_settled", "aborted": false})
				} else {
					streaming.Store(true)
					writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "done-but-unsettled"}})
					writeJSON(map[string]any{"type": "agent_end", "aborted": false, "willRetry": false})
				}
			}

		case "steer":
			if mode == "prompt_handled" {
				writeJSON(map[string]any{
					"type":    "response",
					"id":      req.ID,
					"success": true,
					"data":    map[string]any{"disposition": "handled"},
				})
				continue
			}
			writeJSON(map[string]any{"type": "response", "id": req.ID, "success": true, "data": map[string]any{}})
			writeJSON(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "|steer:" + req.Message}})

		case "abort":
			if mode == "prompt_handled" {
				writeJSON(map[string]any{
					"type":    "response",
					"id":      req.ID,
					"success": true,
					"data":    map[string]any{"disposition": "handled"},
				})
				continue
			}
			writeJSON(map[string]any{"type": "response", "id": req.ID, "success": true, "data": map[string]any{}})
			if mode != "stuck_abort" {
				writeJSON(map[string]any{"type": "agent_end", "aborted": true})
			}

		case "compact":
			writeJSON(map[string]any{"type": "response", "id": req.ID, "success": true, "data": map[string]any{"compacted": true}})

		case "get_session_stats":
			statsTurn++
			if mode == "cumulative_stats" {
				if statsTurn == 1 {
					writeJSON(map[string]any{
						"type":    "response",
						"id":      req.ID,
						"success": true,
						"data": map[string]any{
							"contextUsage": map[string]any{"tokens": 64000, "contextWindow": 128000},
							"tokens":       map[string]any{"input": 500, "cacheRead": 100, "output": 80},
						},
					})
				} else {
					writeJSON(map[string]any{
						"type":    "response",
						"id":      req.ID,
						"success": true,
						"data": map[string]any{
							"contextUsage": map[string]any{"tokens": 115200, "contextWindow": 128000},
							"tokens":       map[string]any{"input": 900, "cacheRead": 150, "output": 140},
						},
					})
				}
				continue
			}
			writeJSON(map[string]any{
				"type":    "response",
				"id":      req.ID,
				"success": true,
				"data": map[string]any{
					"contextWindow": 128000,
					"tokens":        map[string]any{"input": 500, "cacheRead": 100, "output": 80, "total": 680},
				},
			})
		}
	}
}

func TestPiFullLifecycleRecorderAndReplay(t *testing.T) {
	workDir := t.TempDir()
	isoDir := t.TempDir()
	sessFile := filepath.Join(t.TempDir(), "pi-session.jsonl")
	if err := os.WriteFile(sessFile, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	recPath := filepath.Join(t.TempDir(), "pi.jsonl")
	rec, err := recorder.OpenFile(recPath, recorder.Options{
		Header: &recorder.Header{Provider: ryn.ProviderPi, Model: "claude-sonnet-4"},
	})
	if err != nil {
		t.Fatal(err)
	}

	cmd, env := piHelperCmd(t, "normal", sessFile)
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:  ryn.ProviderPi,
		Command:   cmd,
		WorkDir:   workDir,
		Model:     "claude-sonnet-4",
		Effort:    "medium",
		Env:       env,
		Isolation: ryn.Isolated(isoDir),
		Recorder:  rec,
	})
	if err != nil {
		t.Fatalf("ryn.Open pi failed: %v", err)
	}

	res, err := sess.RunTurn(context.Background(), ryn.Turn{
		SystemPrompt: "SYS",
		Prompt:       "hello pi",
	})
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if res.Text != "[SYS]pi:hello pi" || res.Reasoning != "plan" || res.StopReason != ryn.StopReasonEndTurn {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}
	if res.Usage.InputTokens != 500 || res.Usage.ContextWindowTokens != 128000 {
		t.Fatalf("unexpected usage: %+v", res.Usage)
	}

	ctrl, err := sess.Compact(context.Background())
	if err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Compact failed: ctrl=%+v err=%v", ctrl, err)
	}

	if err := sess.GracefulClose(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}

	replayRes, err := ryntest.ReplayFile(context.Background(), recPath, ryntest.ReplayOptions{})
	if err != nil {
		t.Fatalf("ReplayFile failed: %v", err)
	}
	if len(replayRes.Turns) != 1 || replayRes.Turns[0].Text != "[SYS]pi:hello pi" {
		t.Fatalf("unexpected replay turns: %+v", replayRes.Turns)
	}
}

func TestPiSteerAbortModelMismatchAndResume(t *testing.T) {
	// 1. Steer + Abort.
	cmd, env := piHelperCmd(t, "wait_steer_abort", "")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd,
		WorkDir:  t.TempDir(),
		Env:      env,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	started := make(chan struct{})
	steered := make(chan struct{})
	done := make(chan struct{})
	var res *ryn.TurnResult
	var runErr error

	go func() {
		defer close(done)
		res, runErr = sess.RunTurn(context.Background(), ryn.Turn{
			Prompt: "long",
			OnEvent: func(e ryn.Event) {
				if e.Type == ryn.EventTextDelta && e.Text == "running" {
					close(started)
				}
				if e.Type == ryn.EventTextDelta && strings.Contains(e.Text, "|steer:nudge") {
					close(steered)
				}
			},
		})
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for pi start")
	}
	if ctrl, err := sess.Steer(context.Background(), "nudge"); err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Steer failed: ctrl=%+v err=%v", ctrl, err)
	}
	select {
	case <-steered:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for pi steer")
	}
	if ctrl, err := sess.Abort(context.Background()); err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Abort failed: ctrl=%+v err=%v", ctrl, err)
	}
	<-done
	if !ryn.IsCode(runErr, ryn.ErrAborted) || res.StopReason != ryn.StopReasonAborted {
		t.Fatalf("expected ErrAborted, got res=%+v err=%v", res, runErr)
	}

	// 2. Strict model mismatch via get_state.
	cmdM, envM := piHelperCmd(t, "model_mismatch", "")
	sessM, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmdM,
		WorkDir:  t.TempDir(),
		Model:    "claude-sonnet-4",
		Env:      envM,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessM.Close()
	if _, err := sessM.RunTurn(context.Background(), ryn.Turn{Prompt: "hi"}); !ryn.IsCode(err, ryn.ErrModelMismatch) {
		t.Fatalf("expected ErrModelMismatch, got %v", err)
	}

	// 3. Resume via FileStore.
	store, err := session.NewFileStore(filepath.Join(t.TempDir(), "sessions.json"))
	if err != nil {
		t.Fatal(err)
	}
	sessFile := filepath.Join(t.TempDir(), "sess.jsonl")
	if err := os.WriteFile(sessFile, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir()
	cmdR, envR := piHelperCmd(t, "normal", sessFile)
	cfgR := ryn.Config{
		Provider:     ryn.ProviderPi,
		Command:      cmdR,
		WorkDir:      workDir,
		Env:          envR,
		SessionStore: store,
		SessionKey:   "pi-1",
	}
	s1, err := ryn.Open(context.Background(), cfgR)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s1.RunTurn(context.Background(), ryn.Turn{Prompt: "t1"}); err != nil {
		t.Fatal(err)
	}
	_ = s1.Close()

	s2, err := ryn.Open(context.Background(), cfgR)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	r2, err := s2.RunTurn(context.Background(), ryn.Turn{Prompt: "t2"})
	if err != nil || !strings.Contains(r2.Text, "[resumed]") {
		t.Fatalf("expected resumed session marker, got r2=%+v err=%v", r2, err)
	}
}

func TestPiGuardrailBudgetAndProbe(t *testing.T) {
	cmd, env := piHelperCmd(t, "budget", "")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:   ryn.ProviderPi,
		Command:    cmd,
		WorkDir:    t.TempDir(),
		Env:        env,
		Guardrails: ryn.GuardrailsConfig{MaxToolCallsPerTurn: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	res, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "two tools"})
	if !ryn.IsCode(err, ryn.ErrBudgetExceeded) || res.StopReason != ryn.StopReasonBudgetExceeded {
		t.Fatalf("expected ErrBudgetExceeded, got res=%+v err=%v", res, err)
	}

	t.Setenv("GO_WANT_PI_HELPER", "1")
	exe, _ := os.Executable()
	pr := ryn.Probe(context.Background(), ryn.ProviderPi, exe, "-test.run=^TestHelperPiProcess$", "--")
	if !pr.Installed || !strings.Contains(pr.Version, "0.42.0-fake") {
		t.Fatalf("unexpected probe: %+v", pr)
	}
}

func TestPiContextUsageCumulativeDeltaAndAgentEndMessages(t *testing.T) {
	// 1. Nested contextUsage + cumulative token delta + ContextSoftRatio guardrail.
	cmd, env := piHelperCmd(t, "cumulative_stats", "")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd,
		WorkDir:  t.TempDir(),
		Env:      env,
		Guardrails: ryn.GuardrailsConfig{
			ContextUsageWarnRatio: 0.85,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	r1, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "t1"})
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	if r1.Usage.InputTokens != 500 || r1.Usage.CachedInputTokens != 100 || r1.Usage.OutputTokens != 80 {
		t.Fatalf("unexpected turn 1 usage: %+v", r1.Usage)
	}
	if r1.Usage.ContextWindowTokens != 128000 || r1.Usage.ContextRatio < 0.49 || r1.Usage.ContextRatio > 0.51 {
		t.Fatalf("unexpected turn 1 context ratio: %+v", r1.Usage)
	}

	var sawSoftGuardrail bool
	r2, err := sess.RunTurn(context.Background(), ryn.Turn{
		Prompt: "t2",
		OnEvent: func(e ryn.Event) {
			if e.Type == ryn.EventGuardrail && strings.Contains(e.Message, "warn threshold") {
				sawSoftGuardrail = true
			}
		},
	})
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	if r2.Usage.InputTokens != 400 || r2.Usage.CachedInputTokens != 50 || r2.Usage.OutputTokens != 60 {
		t.Fatalf("expected turn 2 delta usage (400/50/60), got %+v", r2.Usage)
	}
	if !sawSoftGuardrail {
		t.Fatalf("expected ContextSoftRatio guardrail event on 90%% context usage, got ratio=%v", r2.Usage.ContextRatio)
	}
	m := sess.Metrics()
	if m.TotalUsage.InputTokens != 900 || m.TotalUsage.CachedInputTokens != 150 || m.TotalUsage.OutputTokens != 140 {
		t.Fatalf("expected non-double-counted cumulative metrics (900/150/140), got %+v", m.TotalUsage)
	}

	// 2. agent_end assistant message with stopReason="error" & errorMessage.
	cmdE, envE := piHelperCmd(t, "agent_end_msg_error", "")
	sessE, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmdE,
		WorkDir:  t.TempDir(),
		Env:      envE,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessE.Close()
	resE, errE := sessE.RunTurn(context.Background(), ryn.Turn{Prompt: "trigger error"})
	if !ryn.IsCode(errE, ryn.ErrAuthOrUpstream) || resE.StopReason != ryn.StopReasonError || !strings.Contains(errE.Error(), "rate limit hit") {
		t.Fatalf("expected assistant message error classified as ErrAuthOrUpstream, got res=%+v err=%v", resE, errE)
	}

	// 3. agent_end assistant message with stopReason="aborted".
	cmdA, envA := piHelperCmd(t, "agent_end_msg_aborted", "")
	sessA, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmdA,
		WorkDir:  t.TempDir(),
		Env:      envA,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessA.Close()
	resA, errA := sessA.RunTurn(context.Background(), ryn.Turn{Prompt: "trigger abort"})
	if !ryn.IsCode(errA, ryn.ErrAborted) || resA.StopReason != ryn.StopReasonAborted {
		t.Fatalf("expected assistant message abort, got res=%+v err=%v", resA, errA)
	}
}

func TestPiRecyclesSubprocessOnStuckAbortAndPromptError(t *testing.T) {
	// 1. When ctx cancels and `abort` does not yield `agent_end` within abortEndTimeout,
	// the stuck subprocess is killed so the next turn resumes cleanly via --session.
	sessFile1 := filepath.Join(t.TempDir(), "stuck.jsonl")
	if err := os.WriteFile(sessFile1, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd1, env1 := piHelperCmd(t, "stuck_abort", sessFile1)
	sess1, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd1,
		WorkDir:  t.TempDir(),
		Env:      env1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess1.Close()

	turnCtx, cancel := context.WithCancel(context.Background())
	_, err = sess1.RunTurn(turnCtx, ryn.Turn{
		Prompt: "hang",
		OnEvent: func(e ryn.Event) {
			if e.Type == ryn.EventTextDelta && e.Text == "running" {
				cancel()
			}
		},
	})
	if !ryn.IsCode(err, ryn.ErrAborted) {
		t.Fatalf("expected ErrAborted on canceled stuck turn, got %v", err)
	}

	r1, err := sess1.RunTurn(context.Background(), ryn.Turn{Prompt: "recover"})
	if err != nil || r1.Text != "[resumed]ok:recover" {
		t.Fatalf("expected next turn to recycle process and resume session, got res=%+v err=%v", r1, err)
	}

	// 2. When `prompt` RPC itself fails (e.g. "Agent is already processing"),
	// the subprocess is recycled so the next retry succeeds instead of looping forever.
	sessFile2 := filepath.Join(t.TempDir(), "busy.jsonl")
	if err := os.WriteFile(sessFile2, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd2, env2 := piHelperCmd(t, "prompt_busy_error", sessFile2)
	sess2, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd2,
		WorkDir:  t.TempDir(),
		Env:      env2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	if _, err := sess2.RunTurn(context.Background(), ryn.Turn{Prompt: "first"}); !ryn.IsCode(err, ryn.ErrProtocolError) {
		t.Fatalf("expected ErrProtocolError on busy prompt, got %v", err)
	}
	r2, err := sess2.RunTurn(context.Background(), ryn.Turn{Prompt: "retry"})
	if err != nil || r2.Text != "[resumed]ok:retry" {
		t.Fatalf("expected retry after prompt protocol error to recycle and resume, got res=%+v err=%v", r2, err)
	}

	// 3. When ctx cancels and `abort` promptly yields `agent_end`, the warm process is reused.
	cmd3, env3 := piHelperCmd(t, "clean_abort_reuse", "")
	sess3, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd3,
		WorkDir:  t.TempDir(),
		Env:      env3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess3.Close()

	before, err := sess3.RunTurn(context.Background(), ryn.Turn{Prompt: "before"})
	if err != nil {
		t.Fatalf("before turn failed: %v", err)
	}
	turnCtx3, cancel3 := context.WithCancel(context.Background())
	_, err = sess3.RunTurn(turnCtx3, ryn.Turn{
		Prompt: "hang",
		OnEvent: func(e ryn.Event) {
			if e.Type == ryn.EventTextDelta && e.Text == "running" {
				cancel3()
			}
		},
	})
	if !ryn.IsCode(err, ryn.ErrAborted) {
		t.Fatalf("expected ErrAborted on clean cancel, got %v", err)
	}
	after, err := sess3.RunTurn(context.Background(), ryn.Turn{Prompt: "after"})
	if err != nil {
		t.Fatalf("after turn failed: %v", err)
	}
	pidBefore := strings.SplitN(before.Text, ":", 2)[0]
	pidAfter := strings.SplitN(after.Text, ":", 2)[0]
	if pidBefore == "" || pidBefore != pidAfter {
		t.Fatalf("expected warm pi subprocess to be reused after clean abort, before=%q after=%q", before.Text, after.Text)
	}
}

func TestPiAutoRetryDisabledAndPostRunSettleLifecycle(t *testing.T) {
	// 1. Startup calls set_auto_retry(enabled: false).
	cmd1, env1 := piHelperCmd(t, "verify_auto_retry_disabled", "")
	sess1, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd1,
		WorkDir:  t.TempDir(),
		Env:      env1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess1.Close()
	r1, err := sess1.RunTurn(context.Background(), ryn.Turn{Prompt: "check"})
	if err != nil || r1.Text != "disabled=true" {
		t.Fatalf("expected set_auto_retry disabled=true, got res=%+v err=%v", r1, err)
	}

	// 2. Older pi without set_auto_retry still starts and runs cleanly.
	cmd2, env2 := piHelperCmd(t, "legacy_no_set_auto_retry", "")
	sess2, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd2,
		WorkDir:  t.TempDir(),
		Env:      env2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	r2, err := sess2.RunTurn(context.Background(), ryn.Turn{Prompt: "ok"})
	if err != nil || r2.Text != "legacy:ok" {
		t.Fatalf("expected legacy pi to succeed, got res=%+v err=%v", r2, err)
	}

	// 3. agent_end with willRetry=true classifies upstream socket error and recycles the process immediately.
	sessFile3 := filepath.Join(t.TempDir(), "will-retry.jsonl")
	if err := os.WriteFile(sessFile3, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd3, env3 := piHelperCmd(t, "will_retry_error", sessFile3)
	sess3, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd3,
		WorkDir:  t.TempDir(),
		Env:      env3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess3.Close()
	if _, err := sess3.RunTurn(context.Background(), ryn.Turn{Prompt: "fail"}); !ryn.IsCode(err, ryn.ErrAuthOrUpstream) {
		t.Fatalf("expected ErrAuthOrUpstream on socket error, got %v", err)
	}
	r3, err := sess3.RunTurn(context.Background(), ryn.Turn{Prompt: "recover"})
	if err != nil || r3.Text != "[resumed]ok:recover" {
		t.Fatalf("expected recycled resumed turn after willRetry=true, got res=%+v err=%v", r3, err)
	}

	// 4. Delayed agent_settled (e.g. post-run compaction/hooks) waits and reuses the warm process.
	cmd4, env4 := piHelperCmd(t, "delayed_settle", "")
	sess4, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd4,
		WorkDir:  t.TempDir(),
		Env:      env4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess4.Close()
	d1, err := sess4.RunTurn(context.Background(), ryn.Turn{Prompt: "one"})
	if err != nil {
		t.Fatalf("delayed_settle turn 1 failed: %v", err)
	}
	d2, err := sess4.RunTurn(context.Background(), ryn.Turn{Prompt: "two"})
	if err != nil {
		t.Fatalf("delayed_settle turn 2 failed: %v", err)
	}
	if strings.SplitN(d1.Text, ":", 2)[0] != strings.SplitN(d2.Text, ":", 2)[0] {
		t.Fatalf("expected warm process reuse after delayed agent_settled, d1=%q d2=%q", d1.Text, d2.Text)
	}

	// 5. Post-run that remains streaming and never emits agent_settled recycles the process.
	sessFile5 := filepath.Join(t.TempDir(), "stuck-post-run.jsonl")
	if err := os.WriteFile(sessFile5, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd5, env5 := piHelperCmd(t, "stuck_post_run", sessFile5)
	sess5, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd5,
		WorkDir:  t.TempDir(),
		Env:      env5,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess5.Close()
	if _, err := sess5.RunTurn(context.Background(), ryn.Turn{Prompt: "first"}); err != nil {
		t.Fatalf("stuck_post_run turn 1 failed: %v", err)
	}
	r5, err := sess5.RunTurn(context.Background(), ryn.Turn{Prompt: "second"})
	if err != nil || r5.Text != "[resumed]ok:second" {
		t.Fatalf("expected recycled resumed turn after unsettled post-run, got res=%+v err=%v", r5, err)
	}

	// 6. prompt with disposition="handled" returns cleanly without hanging for agent_end.
	cmd6, env6 := piHelperCmd(t, "prompt_handled", "")
	sess6, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderPi,
		Command:  cmd6,
		WorkDir:  t.TempDir(),
		Env:      env6,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess6.Close()
	r6, err := sess6.RunTurn(context.Background(), ryn.Turn{Prompt: "/noop"})
	if err != nil || r6.StopReason != ryn.StopReasonEndTurn {
		t.Fatalf("expected handled prompt to finish cleanly, got res=%+v err=%v", r6, err)
	}
}
