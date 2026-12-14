package acp_test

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
	_ "github.com/abcdlsj/ryn/adapter/acp"
	"github.com/abcdlsj/ryn/recorder"
	"github.com/abcdlsj/ryn/session"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func acpHelperCmd(t *testing.T, mode string) ([]string, map[string]string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := []string{exe, "-test.run=^TestHelperACPServer$", "--"}
	env := map[string]string{
		"GO_WANT_ACP_HELPER": "1",
		"ACP_FAKE_MODE":      mode,
	}
	return cmd, env
}

// TestHelperACPServer simulates a generic standard ACP stdio server.
func TestHelperACPServer(t *testing.T) {
	if os.Getenv("GO_WANT_ACP_HELPER") != "1" {
		return
	}
	mode := os.Getenv("ACP_FAKE_MODE")

	for _, arg := range os.Args {
		if arg == "--version" {
			fmt.Println("generic-acp 0.5.0-fake")
			os.Exit(0)
		}
	}

	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Println(string(b))
	}

	br := bufio.NewReader(os.Stdin)
	sessID := "acp-s1"
	var pendingID *int64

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
			writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"agentCapabilities": map[string]any{"loadSession": true}},
			})

		case "session/new":
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": sessID}})

		case "session/load":
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": sessID}})

		case "session/prompt":
			var p struct {
				Prompt []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(req.Params, &p)
			text := ""
			if len(p.Prompt) > 0 {
				text = p.Prompt[0].Text
			}

			if mode == "wait_cancel" {
				idCopy := *req.ID
				pendingID = &idCopy
				if mode == "crash" {
					fmt.Fprintln(os.Stderr, "simulated acp crash")
					os.Exit(1)
				}

				if mode == "tools_budget" {
					idCopy := *req.ID
					pendingID = &idCopy
					writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sessID,
						"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "bash"},
					}})
					writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sessID,
						"update": map[string]any{
							"sessionUpdate": "tool_call_update",
							"toolCallId":    "t1",
							"status":        "failed",
							"content": []map[string]any{
								{"type": "content", "content": map[string]any{"type": "text", "text": "exit status 1"}},
							},
						},
					}})
					writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sessID,
						"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t2", "title": "bash"},
					}})
					continue
				}

				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "waiting"}},
				}})
				continue
			}

			if mode == "permission" {
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      777,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": sessID,
						"options": []map[string]any{
							{"optionId": "deny-id", "kind": "reject_once"},
							{"optionId": "custom-once-id", "kind": "allow_once"},
						},
					},
				})
				permLine, err := br.ReadBytes('\n')
				if err != nil {
					os.Exit(1)
				}
				var permResp struct {
					Result struct {
						Outcome struct {
							OptionID string `json:"optionId"`
						} `json:"outcome"`
					} `json:"result"`
				}
				_ = json.Unmarshal(permLine, &permResp)
				if mode == "crash" {
					fmt.Fprintln(os.Stderr, "simulated acp crash")
					os.Exit(1)
				}

				if mode == "tools_budget" {
					idCopy := *req.ID
					pendingID = &idCopy
					writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sessID,
						"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "bash"},
					}})
					writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sessID,
						"update": map[string]any{
							"sessionUpdate": "tool_call_update",
							"toolCallId":    "t1",
							"status":        "failed",
							"content": []map[string]any{
								{"type": "content", "content": map[string]any{"type": "text", "text": "exit status 1"}},
							},
						},
					}})
					writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sessID,
						"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t2", "title": "bash"},
					}})
					continue
				}

				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "perm:" + permResp.Result.Outcome.OptionID}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})
				continue
			}

			if mode == "crash" {
				fmt.Fprintln(os.Stderr, "simulated acp crash")
				os.Exit(1)
			}

			if mode == "tools_budget" {
				idCopy := *req.ID
				pendingID = &idCopy
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "bash"},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": "failed"},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t2", "title": "bash"},
				}})
				continue
			}

			writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
				"sessionId": sessID,
				"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "acp:" + text}},
			}})
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})

		case "session/cancel":
			if pendingID != nil {
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": pendingID, "result": map[string]any{"stopReason": "cancelled"}})
				pendingID = nil
			}
		}
	}
}

func TestACPHonestRefusalInlineSystemPromptAndReplay(t *testing.T) {
	workDir := t.TempDir()
	cmd, env := acpHelperCmd(t, "normal")

	// Refuse-on-open for unsupported Effort & Isolation.
	if _, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderACP,
		Command:  cmd,
		WorkDir:  workDir,
		Effort:   "high",
	}); !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
		t.Fatalf("expected ErrUnsupportedCapability for acp effort, got %v", err)
	}
	if _, err := ryn.Open(context.Background(), ryn.Config{
		Provider:  ryn.ProviderACP,
		Command:   cmd,
		WorkDir:   workDir,
		Isolation: ryn.Isolated(t.TempDir()),
	}); !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
		t.Fatalf("expected ErrUnsupportedCapability for acp isolation, got %v", err)
	}

	recPath := filepath.Join(t.TempDir(), "acp.jsonl")
	rec, err := recorder.OpenFile(recPath, recorder.Options{
		Header: &recorder.Header{Provider: ryn.ProviderACP},
	})
	if err != nil {
		t.Fatal(err)
	}

	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderACP,
		Command:  cmd,
		WorkDir:  workDir,
		Env:      env,
		Recorder: rec,
	})
	if err != nil {
		t.Fatalf("ryn.Open acp failed: %v", err)
	}

	// Steer and Compact must be honestly refused.
	if ctrl, err := sess.Steer(context.Background(), "hi"); ctrl.Status != ryn.ControlRejected || !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
		t.Fatalf("expected Steer rejected, got ctrl=%+v err=%v", ctrl, err)
	}
	if ctrl, err := sess.Compact(context.Background()); ctrl.Status != ryn.ControlRejected || !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
		t.Fatalf("expected Compact rejected, got ctrl=%+v err=%v", ctrl, err)
	}

	// First turn inlines SystemPrompt; second turn does not repeat it.
	r1, err := sess.RunTurn(context.Background(), ryn.Turn{
		SystemPrompt: "SYS_INLINE",
		Prompt:       "turn1",
	})
	if err != nil || r1.Text != "acp:SYS_INLINE\n\nturn1" {
		t.Fatalf("unexpected first turn: r1=%+v err=%v", r1, err)
	}
	r2, err := sess.RunTurn(context.Background(), ryn.Turn{
		SystemPrompt: "SYS_INLINE",
		Prompt:       "turn2",
	})
	if err != nil || r2.Text != "acp:turn2" {
		t.Fatalf("unexpected second turn: r2=%+v err=%v", r2, err)
	}

	_ = sess.GracefulClose(context.Background())
	_ = rec.Close()

	replayRes, err := ryntest.ReplayFile(context.Background(), recPath, ryntest.ReplayOptions{})
	if err != nil || len(replayRes.Turns) != 2 {
		t.Fatalf("unexpected replay result: turns=%d err=%v", len(replayRes.Turns), err)
	}
}

func TestACPAbortAndProbe(t *testing.T) {
	cmd, env := acpHelperCmd(t, "wait_cancel")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderACP,
		Command:  cmd,
		WorkDir:  t.TempDir(),
		Env:      env,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	started := make(chan struct{})
	done := make(chan struct{})
	var res *ryn.TurnResult
	var runErr error
	go func() {
		defer close(done)
		res, runErr = sess.RunTurn(context.Background(), ryn.Turn{
			Prompt: "wait",
			OnEvent: func(e ryn.Event) {
				if e.Type == ryn.EventTextDelta && e.Text == "waiting" {
					close(started)
				}
			},
		})
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for acp start")
	}
	if ctrl, err := sess.Abort(context.Background()); err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Abort failed: ctrl=%+v err=%v", ctrl, err)
	}
	<-done
	if !ryn.IsCode(runErr, ryn.ErrAborted) || res.StopReason != ryn.StopReasonAborted {
		t.Fatalf("expected ErrAborted, got res=%+v err=%v", res, runErr)
	}

	t.Setenv("GO_WANT_ACP_HELPER", "1")
	exe, _ := os.Executable()
	pr := ryn.Probe(context.Background(), ryn.ProviderACP, exe, "-test.run=^TestHelperACPServer$", "--")
	if !pr.Installed || !strings.Contains(pr.Version, "0.5.0-fake") {
		t.Fatalf("unexpected probe: %+v", pr)
	}

	// Dynamic permission optionId selection (matches allow_once when allow_always absent).
	cmdP, envP := acpHelperCmd(t, "permission")
	sessP, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderACP,
		Command:  cmdP,
		WorkDir:  t.TempDir(),
		Env:      envP,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessP.Close()
	resP, err := sessP.RunTurn(context.Background(), ryn.Turn{Prompt: "need perm"})
	if err != nil || resP.Text != "perm:custom-once-id" {
		t.Fatalf("expected dynamic allow_once optionId 'custom-once-id', got res=%+v err=%v", resP, err)
	}
}

func TestACPDeliverResetResumeBudgetAndCrash(t *testing.T) {
	// Missing Command must fail with ErrInvalidConfig.
	if _, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderACP,
		WorkDir:  t.TempDir(),
	}); !ryn.IsCode(err, ryn.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig without Command, got %v", err)
	}

	// Deliver queues text for next turn; Reset clears state; session/load resumes.
	store := session.NewMemoryStore()
	workDir := t.TempDir()
	cmd, env := acpHelperCmd(t, "normal")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:     ryn.ProviderACP,
		Command:      cmd,
		WorkDir:      workDir,
		Env:          env,
		SessionStore: store,
		SessionKey:   "acp-key-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctrl, err := sess.Deliver(context.Background(), "queued-msg")
	if err != nil || ctrl.Status != ryn.ControlQueued {
		t.Fatalf("expected queued Deliver, got ctrl=%+v err=%v", ctrl, err)
	}
	r1, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "hello"})
	if err != nil || !strings.Contains(r1.Text, "queued-msg") {
		t.Fatalf("expected queued text in turn, got r1=%+v err=%v", r1, err)
	}
	_ = sess.Close()

	// Re-open with same SessionKey -> uses session/load.
	sess2, err := ryn.Open(context.Background(), ryn.Config{
		Provider:     ryn.ProviderACP,
		Command:      cmd,
		WorkDir:      workDir,
		Env:          env,
		SessionStore: store,
		SessionKey:   "acp-key-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess2.RunTurn(context.Background(), ryn.Turn{Prompt: "resumed"}); err != nil {
		t.Fatalf("resumed turn failed: %v", err)
	}
	if err := sess2.Reset(context.Background()); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}
	_ = sess2.Close()

	// Budget exceeded with failed tool call.
	cmdB, envB := acpHelperCmd(t, "tools_budget")
	sessB, err := ryn.Open(context.Background(), ryn.Config{
		Provider:   ryn.ProviderACP,
		Command:    cmdB,
		WorkDir:    t.TempDir(),
		Env:        envB,
		Guardrails: ryn.GuardrailsConfig{MaxToolCallsPerTurn: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessB.Close()
	resB, errB := sessB.RunTurn(context.Background(), ryn.Turn{Prompt: "tools"})
	if !ryn.IsCode(errB, ryn.ErrBudgetExceeded) || resB.StopReason != ryn.StopReasonBudgetExceeded {
		t.Fatalf("expected ErrBudgetExceeded, got res=%+v err=%v", resB, errB)
	}

	// Mid-turn process crash.
	cmdC, envC := acpHelperCmd(t, "crash")
	sessC, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderACP,
		Command:  cmdC,
		WorkDir:  t.TempDir(),
		Env:      envC,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessC.Close()
	if _, err := sessC.RunTurn(context.Background(), ryn.Turn{Prompt: "boom"}); !ryn.IsCode(err, ryn.ErrProcessExited) {
		t.Fatalf("expected ErrProcessExited on crash, got %v", err)
	}
}
