package claude_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/adapter/claude"
	"github.com/abcdlsj/ryn/recorder"
	"github.com/abcdlsj/ryn/session"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func claudeHelperCmd(t *testing.T, mode string) ([]string, map[string]string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := []string{exe, "-test.run=^TestHelperClaudeProcess$", "--"}
	env := map[string]string{
		"GO_WANT_CLAUDE_HELPER": "1",
		"CLAUDE_FAKE_MODE":      mode,
	}
	return cmd, env
}

// TestHelperClaudeProcess acts as a deterministic fake `claude -p stream-json` subprocess.
func TestHelperClaudeProcess(t *testing.T) {
	if os.Getenv("GO_WANT_CLAUDE_HELPER") != "1" {
		return
	}
	mode := os.Getenv("CLAUDE_FAKE_MODE")

	var sysPromptFile string
	var resumeID string
	var permMode string
	var disallowed string
	for i := 0; i < len(os.Args); i++ {
		switch os.Args[i] {
		case "--version":
			fmt.Println("2.1.0-fake (Claude Code)")
			os.Exit(0)
		case "--system-prompt-file":
			if i+1 < len(os.Args) {
				sysPromptFile = os.Args[i+1]
			}
		case "--resume":
			if i+1 < len(os.Args) {
				resumeID = os.Args[i+1]
			}
		case "--permission-mode":
			if i+1 < len(os.Args) {
				permMode = os.Args[i+1]
			}
		case "--disallowedTools":
			if i+1 < len(os.Args) {
				disallowed = os.Args[i+1]
			}
		}
	}
	if want := os.Getenv("CLAUDE_EXPECT_DISALLOWED"); want != disallowed {
		fmt.Fprintf(os.Stderr, "expected --disallowedTools %q, got %q\n", want, disallowed)
		os.Exit(2)
	}
	if permMode != "bypassPermissions" {
		fmt.Fprintf(os.Stderr, "expected --permission-mode bypassPermissions, got %q\n", permMode)
		os.Exit(2)
	}

	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Println(string(b))
	}

	br := bufio.NewReader(os.Stdin)
	sessionID := "cl-sess-1"
	if resumeID != "" {
		sessionID = resumeID
	}

	for {
		line, err := br.ReadBytes('\n')
		if err != nil {
			os.Exit(0)
		}
		var frame struct {
			Type      string `json:"type"`
			RequestID string `json:"request_id"`
			Request   *struct {
				Subtype string `json:"subtype"`
			} `json:"request"`
			Message *struct {
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(line, &frame) != nil {
			continue
		}

		switch frame.Type {
		case "control_request":
			if frame.Request == nil {
				continue
			}
			switch frame.Request.Subtype {
			case "get_context_usage":
				writeJSON(map[string]any{
					"type": "control_response",
					"response": map[string]any{
						"subtype":    "success",
						"request_id": frame.RequestID,
						"response":   map[string]any{"totalTokens": 2500, "maxTokens": 200000},
					},
				})
			case "interrupt":
				writeJSON(map[string]any{
					"type": "control_response",
					"response": map[string]any{
						"subtype":    "success",
						"request_id": frame.RequestID,
						"response":   map[string]any{"ok": true},
					},
				})
				writeJSON(map[string]any{
					"type":       "result",
					"session_id": sessionID,
					"is_error":   true,
					"result":     "turn interrupted",
				})
			}

		case "user":
			prompt := ""
			if frame.Message != nil && len(frame.Message.Content) > 0 {
				prompt = frame.Message.Content[0].Text
			}

			if strings.HasPrefix(prompt, "/compact") {
				writeJSON(map[string]any{"type": "system", "subtype": "compact_boundary"})
				writeJSON(map[string]any{"type": "result", "session_id": sessionID, "is_error": false})
				continue
			}

			if mode == "stale_resume" && resumeID != "" {
				writeJSON(map[string]any{
					"type":       "result",
					"session_id": sessionID,
					"is_error":   true,
					"errors":     []string{"No conversation found with session ID " + resumeID},
				})
				continue
			}

			switch mode {
			case "normal", "stale_resume":
				// Also verify system prompt file is readable when passed.
				sysPrefix := ""
				if sysPromptFile != "" {
					if raw, err := os.ReadFile(sysPromptFile); err == nil {
						sysPrefix = "[" + strings.TrimSpace(string(raw)) + "]"
					}
				}
				writeJSON(map[string]any{
					"type": "assistant",
					"message": map[string]any{
						"id": "msg-1",
						"content": []map[string]any{
							{"type": "thinking", "thinking": "analyzing"},
							{"type": "tool_use", "id": "tu-1", "name": "Read", "input": map[string]any{"file_path": "go.mod"}},
						},
					},
				})
				writeJSON(map[string]any{
					"type": "user",
					"message": map[string]any{
						"content": []map[string]any{
							{"type": "tool_result", "tool_use_id": "tu-1", "is_error": false, "content": "module ryn"},
						},
					},
				})
				writeJSON(map[string]any{
					"type": "assistant",
					"message": map[string]any{
						"id": "msg-2",
						"content": []map[string]any{
							{"type": "text", "text": sysPrefix + "reply:" + prompt},
						},
					},
				})
				writeJSON(map[string]any{
					"type":       "result",
					"session_id": sessionID,
					"is_error":   false,
					"usage": map[string]any{
						"input_tokens":                300,
						"cache_read_input_tokens":     150,
						"cache_creation_input_tokens": 50,
						"output_tokens":               80,
					},
				})

			case "wait_steer_abort":
				if strings.Contains(prompt, "long work") {
					writeJSON(map[string]any{
						"type": "assistant",
						"message": map[string]any{
							"id":      "msg-start",
							"content": []map[string]any{{"type": "text", "text": "working"}},
						},
					})
				} else {
					// In-flight steer user frame received.
					writeJSON(map[string]any{
						"type": "assistant",
						"message": map[string]any{
							"id":      "msg-steer",
							"content": []map[string]any{{"type": "text", "text": "|steer:" + prompt}},
						},
					})
				}

			case "background", "background_forever", "notify_inflight":
				text := func(id, t string) {
					writeJSON(map[string]any{
						"type":    "assistant",
						"message": map[string]any{"id": id, "content": []map[string]any{{"type": "text", "text": t}}},
					})
				}
				result := func(out int) {
					writeJSON(map[string]any{
						"type": "result", "session_id": sessionID, "is_error": false,
						"usage": map[string]any{"input_tokens": 10, "output_tokens": out},
					})
				}
				tasks := func(n int) {
					list := []map[string]any{}
					for i := 0; i < n; i++ {
						list = append(list, map[string]any{"task_id": fmt.Sprintf("b%d", i), "task_type": "local_bash"})
					}
					writeJSON(map[string]any{"type": "system", "subtype": "background_tasks_changed", "tasks": list})
				}
				notify := func() {
					writeJSON(map[string]any{"type": "system", "subtype": "task_notification", "task_id": "b0", "status": "completed"})
				}
				if !strings.Contains(prompt, "bg") {
					// Steer or follow-up user frame: answer in its own run.
					writeJSON(map[string]any{"type": "system", "subtype": "init"})
					text("msg-s", "steered:"+prompt)
					result(1)
					continue
				}
				writeJSON(map[string]any{"type": "system", "subtype": "init"})
				switch mode {
				case "background":
					tasks(1)
					text("msg-a", "started")
					result(2)
					go func() {
						time.Sleep(150 * time.Millisecond)
						notify()
						tasks(0)
						writeJSON(map[string]any{"type": "system", "subtype": "init"})
						text("msg-b", "finished")
						result(3)
					}()
				case "background_forever":
					tasks(1)
					text("msg-a", "started")
					result(2)
				case "notify_inflight":
					// The task finishes mid-run but its notification lands after the last model
					// call, so claude starts a follow-up run right after the result.
					tasks(1)
					text("msg-a", "started")
					notify()
					tasks(0)
					result(2)
					go func() {
						time.Sleep(50 * time.Millisecond)
						writeJSON(map[string]any{"type": "system", "subtype": "init"})
						text("msg-b", "finished")
						result(3)
					}()
				}

			case "budget":
				writeJSON(map[string]any{
					"type": "assistant",
					"message": map[string]any{
						"id": "msg-b",
						"content": []map[string]any{
							{"type": "tool_use", "id": "t1", "name": "Bash", "input": map[string]any{"cmd": "ls"}},
							{"type": "tool_use", "id": "t2", "name": "Bash", "input": map[string]any{"cmd": "pwd"}},
						},
					},
				})
			}
		}
	}
}

func TestClaudeFullLifecycleRecorderAndReplay(t *testing.T) {
	workDir := t.TempDir()
	isoDir := t.TempDir()
	recPath := filepath.Join(t.TempDir(), "claude.jsonl")
	rec, err := recorder.OpenFile(recPath, recorder.Options{
		Header: &recorder.Header{Provider: ryn.ProviderClaude, Model: "claude-sonnet-4"},
	})
	if err != nil {
		t.Fatal(err)
	}

	cmd, env := claudeHelperCmd(t, "normal")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:  ryn.ProviderClaude,
		Command:   cmd,
		WorkDir:   workDir,
		Model:     "claude-sonnet-4",
		Effort:    "high",
		Env:       env,
		Isolation: ryn.Isolated(isoDir),
		Recorder:  rec,
	})
	if err != nil {
		t.Fatalf("ryn.Open claude failed: %v", err)
	}

	// Verify honest capability declaration.
	if sess.Capabilities().ModelStrictCheck {
		t.Fatalf("claude ModelStrictCheck must be honestly false")
	}

	res, err := sess.RunTurn(context.Background(), ryn.Turn{
		SystemPrompt: "SYS",
		Prompt:       "hello claude",
	})
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if res.Text != "[SYS]reply:hello claude" || res.Reasoning != "analyzing" || res.StopReason != ryn.StopReasonEndTurn {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}
	if res.Usage.InputTokens != 300 || res.Usage.CachedInputTokens != 200 || res.Usage.CacheWriteInputTokens != 50 || res.Usage.ContextWindowTokens != 200000 {
		t.Fatalf("unexpected usage (including get_context_usage): %+v", res.Usage)
	}
	if res.Metrics.ToolCalls != 1 || res.Metrics.ToolStats["Read"].Calls != 1 {
		t.Fatalf("unexpected tool metrics: %+v", res.Metrics)
	}

	// Compact while idle.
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

	// Offline replay verification.
	replayRes, err := ryntest.ReplayFile(context.Background(), recPath, ryntest.ReplayOptions{})
	if err != nil {
		t.Fatalf("ReplayFile failed: %v", err)
	}
	if len(replayRes.Turns) != 1 || replayRes.Turns[0].Text != "[SYS]reply:hello claude" {
		t.Fatalf("unexpected replay turns: %+v", replayRes.Turns)
	}
}

func TestClaudeSteerDeliverAbortAndReset(t *testing.T) {
	cmd, env := claudeHelperCmd(t, "wait_steer_abort")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderClaude,
		Command:  cmd,
		WorkDir:  t.TempDir(),
		Env:      env,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// Deliver when idle queues message.
	ctrl, err := sess.Deliver(context.Background(), "queued-msg")
	if err != nil || ctrl.Status != ryn.ControlQueued {
		t.Fatalf("expected ControlQueued, got ctrl=%+v err=%v", ctrl, err)
	}

	started := make(chan struct{})
	steered := make(chan struct{})
	done := make(chan struct{})
	var res *ryn.TurnResult
	var runErr error

	go func() {
		defer close(done)
		res, runErr = sess.RunTurn(context.Background(), ryn.Turn{
			Prompt: "long work",
			OnEvent: func(e ryn.Event) {
				if e.Type == ryn.EventTextDelta && e.Text == "working" {
					close(started)
				}
				if e.Type == ryn.EventTextDelta && strings.Contains(e.Text, "|steer:pivot") {
					close(steered)
				}
			},
		})
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for claude turn start")
	}

	ctrl, err = sess.Steer(context.Background(), "pivot")
	if err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Steer failed: ctrl=%+v err=%v", ctrl, err)
	}
	select {
	case <-steered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for steer output")
	}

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

func TestClaudeResumeAndStaleFallback(t *testing.T) {
	store, err := session.NewFileStore(filepath.Join(t.TempDir(), "sessions.json"))
	if err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir()
	cmd, env := claudeHelperCmd(t, "stale_resume")

	// Pre-seed a stale session record whose fingerprint matches config.
	cfg := ryn.Config{
		Provider:     ryn.ProviderClaude,
		Command:      cmd,
		WorkDir:      workDir,
		Env:          env,
		SessionStore: store,
		SessionKey:   "cl-agent",
	}
	fp := session.FingerprintFromConfig(cfg, "sys-1")
	if err := session.Save(store, "cl-agent", "dead-session-id", fp); err != nil {
		t.Fatal(err)
	}

	sess, err := ryn.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// Should automatically recover from "No conversation found" and succeed on fresh session.
	res, err := sess.RunTurn(context.Background(), ryn.Turn{
		SystemPrompt: "sys-1",
		Prompt:       "recover me",
	})
	if err != nil {
		t.Fatalf("expected stale resume recovery, got err=%v", err)
	}
	if !strings.Contains(res.Text, "reply:recover me") {
		t.Fatalf("unexpected recovered output: %+v", res)
	}
	if sess.Metrics().RetryCount != 1 {
		t.Fatalf("expected RetryCount=1 after stale resume fallback, got %d", sess.Metrics().RetryCount)
	}
	rec, ok, _ := store.Get("cl-agent")
	if !ok || rec.ProviderSessionID != "cl-sess-1" {
		t.Fatalf("expected updated session id cl-sess-1, got rec=%+v ok=%v", rec, ok)
	}
}

func TestClaudeGuardrailBudgetExceeded(t *testing.T) {
	cmd, env := claudeHelperCmd(t, "budget")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:   ryn.ProviderClaude,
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
}

func TestClaudeProbe(t *testing.T) {
	t.Setenv("GO_WANT_CLAUDE_HELPER", "1")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pr := ryn.Probe(context.Background(), ryn.ProviderClaude, exe, "-test.run=^TestHelperClaudeProcess$", "--")
	if !pr.Installed || !strings.Contains(pr.Version, "2.1.0-fake") {
		t.Fatalf("unexpected probe result: %+v", pr)
	}
}

func TestClaudeDisallowedToolsFlag(t *testing.T) {
	cmd, env := claudeHelperCmd(t, "normal")
	env["CLAUDE_EXPECT_DISALLOWED"] = "CronCreate,ScheduleWakeup"
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:        ryn.ProviderClaude,
		Command:         cmd,
		WorkDir:         t.TempDir(),
		Env:             env,
		Isolation:       ryn.Isolated(t.TempDir()),
		DisallowedTools: []string{"CronCreate", " ", "ScheduleWakeup"},
	})
	if err != nil {
		t.Fatalf("ryn.Open claude failed: %v", err)
	}
	defer sess.Close()
	if _, err := sess.RunTurn(context.Background(), ryn.Turn{SystemPrompt: "SYS", Prompt: "hi"}); err != nil {
		t.Fatalf("RunTurn with disallowed tools: %v", err)
	}
}

func openClaudeHelper(t *testing.T, mode string) ryn.Session {
	t.Helper()
	cmd, env := claudeHelperCmd(t, mode)
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderClaude,
		Command:  cmd,
		WorkDir:  t.TempDir(),
		Env:      env,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	return sess
}

func TestClaudeTurnWaitsForBackgroundFollowUp(t *testing.T) {
	sess := openClaudeHelper(t, "background")
	res, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "bg build"})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if res.Text != "started\n\nfinished" {
		t.Fatalf("text = %q, want both runs", res.Text)
	}
	if res.Usage.InputTokens != 20 || res.Usage.OutputTokens != 5 {
		t.Fatalf("usage = %+v, want summed across runs", res.Usage)
	}

	// The next turn starts clean and ends on its own result.
	res, err = sess.RunTurn(context.Background(), ryn.Turn{Prompt: "next"})
	if err != nil || res.Text != "steered:next" {
		t.Fatalf("second turn res=%+v err=%v", res, err)
	}
}

func TestClaudeTurnCatchesFollowUpAfterLateNotification(t *testing.T) {
	sess := openClaudeHelper(t, "notify_inflight")
	res, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "bg build"})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if res.Text != "started\n\nfinished" {
		t.Fatalf("text = %q, want follow-up run included", res.Text)
	}
}

func TestClaudeBackgroundWaitLimitEndsTurn(t *testing.T) {
	defer claude.SetBackgroundWaitForTest(200*time.Millisecond, 50*time.Millisecond)()
	sess := openClaudeHelper(t, "background_forever")
	start := time.Now()
	res, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "bg server"})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if res.StopReason != ryn.StopReasonEndTurn || res.Text != "started" {
		t.Fatalf("res = %+v", res)
	}
	if d := time.Since(start); d < 200*time.Millisecond || d > 5*time.Second {
		t.Fatalf("turn ended after %v, want about the wait limit", d)
	}
}

func TestClaudeSteerAndAbortWhileWaitingForBackground(t *testing.T) {
	sess := openClaudeHelper(t, "background_forever")
	type out struct {
		res *ryn.TurnResult
		err error
	}
	done := make(chan out, 1)
	go func() {
		res, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "bg server"})
		done <- out{res, err}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := sess.Steer(context.Background(), "ping"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("turn never became steerable")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	select {
	case o := <-done:
		t.Fatalf("turn ended while a background task was pending: %+v %v", o.res, o.err)
	default:
	}
	if _, err := sess.Abort(context.Background()); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	select {
	case o := <-done:
		if !ryn.IsCode(o.err, ryn.ErrAborted) {
			t.Fatalf("err = %v, want ErrAborted", o.err)
		}
		if !strings.Contains(o.res.Text, "steered:ping") {
			t.Fatalf("text = %q, want steered run output", o.res.Text)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("abort did not end the waiting turn")
	}
}
