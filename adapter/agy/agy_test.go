package agy_test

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
	"github.com/abcdlsj/ryn/adapter/agy"
	"github.com/abcdlsj/ryn/recorder"
	"github.com/abcdlsj/ryn/session"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func agyHelperCmd(t *testing.T, mode string) ([]string, map[string]string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := []string{exe, "-test.run=^TestHelperAgyServer$", "--"}
	env := map[string]string{
		"GO_WANT_AGY_HELPER": "1",
		"AGY_FAKE_MODE":      mode,
	}
	return cmd, env
}

// TestHelperAgyServer simulates `agy acp` JSON-RPC 2.0 + _meta.antigravity.
func TestHelperAgyServer(t *testing.T) {
	if os.Getenv("GO_WANT_AGY_HELPER") != "1" {
		return
	}
	mode := os.Getenv("AGY_FAKE_MODE")

	for _, arg := range os.Args {
		if arg == "--version" {
			fmt.Println("agy 1.8.0-fake")
			os.Exit(0)
		}
	}

	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Println(string(b))
	}

	br := bufio.NewReader(os.Stdin)
	sessID := "agy-s1"
	var sysAppend string
	var activePromptID *int64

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
				"result": map[string]any{
					"agentCapabilities": map[string]any{
						"loadSession":         true,
						"sessionCapabilities": map[string]any{"resume": map[string]any{}},
					},
				},
			})

		case "session/new":
			var p struct {
				Meta *struct {
					Antigravity *struct {
						SystemPrompt *struct {
							Append string `json:"append"`
						} `json:"systemPrompt"`
					} `json:"antigravity"`
				} `json:"_meta"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.Meta != nil && p.Meta.Antigravity != nil && p.Meta.Antigravity.SystemPrompt != nil {
				sysAppend = p.Meta.Antigravity.SystemPrompt.Append
			}
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": sessID}})

		case "session/resume":
			if mode == "resume_fallback_load" {
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32000, "message": "resume unsupported"}})
				continue
			}
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": sessID}})

		case "session/load":
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": sessID}})

		case "session/set_config_option":
			var p struct {
				ConfigID string `json:"configId"`
				Value    string `json:"value"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if mode == "reject_model" && p.ConfigID == "model" {
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32602, "message": "unknown model"}})
				continue
			}
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"ok": true}})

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

			switch mode {
			case "normal", "resume_fallback_load":
				prefix := ""
				if sysAppend != "" {
					prefix = "[" + sysAppend + "]"
				}
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_thought_chunk", "content": map[string]any{"type": "text", "text": "thought"}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "tc1", "title": "read_file"},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update": map[string]any{
						"sessionUpdate": "tool_call_update",
						"toolCallId":    "tc1",
						"status":        "completed",
						"content": []map[string]any{
							{"type": "content", "content": map[string]any{"type": "text", "text": "Command exited with code 0.\n"}},
						},
					},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": prefix + "agy:" + text}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "usage_update", "used": 1200, "size": 240000},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{
					"stopReason": "end_turn",
					"usage":      map[string]any{"inputTokens": 1200, "cachedReadTokens": 200, "outputTokens": 90},
				}})

			case "steer_takeover":
				if activePromptID == nil {
					idCopy := *req.ID
					activePromptID = &idCopy
					writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sessID,
						"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "initial"}},
					}})
				} else {
					// Supersede old prompt with end_turn and complete under the steered prompt ID!
					writeJSON(map[string]any{"jsonrpc": "2.0", "id": activePromptID, "result": map[string]any{"stopReason": "end_turn"}})
					writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
						"sessionId": sessID,
						"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "|steered:" + text}},
					}})
					writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})
					activePromptID = nil
				}

			case "budget":
				idCopy := *req.ID
				activePromptID = &idCopy
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "run_command"},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": "completed"},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t2", "title": "run_command"},
				}})

			case "permission":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      999,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": sessID,
						"options": []map[string]any{
							{"optionId": "opt-once", "kind": "allow_once"},
							{"optionId": "opt-always", "kind": "allow_always"},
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
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "perm:" + permResp.Result.Outcome.OptionID}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})

			case "executor_error":
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "\n⚠ agent executor error: generating and executing: request failed: Post \"https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse\": net/http: TLS handshake timeout\n"}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})

			case "construct_error":
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "\n⚠ failed to construct executor: plan model not specified; you must specify a valid model\n"}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})

			case "quota_reached":
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 2h18m55s.\n"}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})

			case "stop_reason_error":
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "error"}})

			case "executor_error_recovered":
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "\n⚠ agent executor error: quoted example\n"}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{
					"sessionId": sessID,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "Model continued normally."}},
				}})
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})
			}

		case "session/cancel":
			if activePromptID != nil {
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": activePromptID, "result": map[string]any{"stopReason": "cancelled"}})
				activePromptID = nil
			}
		}
	}
}

func TestAgyFullLifecycleHonestCompactAndReplay(t *testing.T) {
	workDir := t.TempDir()
	isoDir := t.TempDir()
	recPath := filepath.Join(t.TempDir(), "agy.jsonl")
	rec, err := recorder.OpenFile(recPath, recorder.Options{
		Header: &recorder.Header{Provider: ryn.ProviderAgy, Model: "gemini-4-neon"},
	})
	if err != nil {
		t.Fatal(err)
	}

	cmd, env := agyHelperCmd(t, "normal")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:  ryn.ProviderAgy,
		Command:   cmd,
		WorkDir:   workDir,
		Model:     "gemini-4-neon",
		Effort:    "medium",
		Env:       env,
		Isolation: ryn.Isolated(isoDir),
		Recorder:  rec,
	})
	if err != nil {
		t.Fatalf("ryn.Open agy failed: %v", err)
	}

	// Verify honest capability declarations.
	caps := sess.Capabilities()
	if caps.SystemPromptMode != ryn.SystemPromptAppend || caps.Compact {
		t.Fatalf("unexpected agy capabilities: %+v", caps)
	}

	// Compact must be honestly refused.
	ctrl, err := sess.Compact(context.Background())
	if ctrl.Status != ryn.ControlRejected || !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
		t.Fatalf("expected Compact rejected with ErrUnsupportedCapability, got ctrl=%+v err=%v", ctrl, err)
	}

	var sawToolStarted, sawToolEnded bool
	res, err := sess.RunTurn(context.Background(), ryn.Turn{
		SystemPrompt: "APPEND_SYS",
		Prompt:       "hello agy",
		OnEvent: func(ev ryn.Event) {
			if ev.Type == ryn.EventToolStarted && ev.ToolCallID == "tc1" {
				sawToolStarted = true
			}
			if ev.Type == ryn.EventToolEnded && ev.ToolCallID == "tc1" {
				sawToolEnded = true
			}
		},
	})
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if !sawToolStarted || !sawToolEnded {
		t.Fatalf("expected EventToolStarted and EventToolEnded for tc1 with array content, got started=%v ended=%v", sawToolStarted, sawToolEnded)
	}
	if res.Text != "[APPEND_SYS]agy:hello agy" || res.Reasoning != "thought" || res.StopReason != ryn.StopReasonEndTurn {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}
	if res.Usage.InputTokens != 1200 || res.Usage.ContextWindowTokens != 240000 {
		t.Fatalf("unexpected usage: %+v", res.Usage)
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
	if len(replayRes.Turns) != 1 || replayRes.Turns[0].Text != "[APPEND_SYS]agy:hello agy" {
		t.Fatalf("unexpected replay turns: %+v", replayRes.Turns)
	}
}

func TestAgyConcurrentPromptSteerModelRejectAndResumeFallback(t *testing.T) {
	// 1. Concurrent session/prompt Steer takeover.
	cmd, env := agyHelperCmd(t, "steer_takeover")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderAgy,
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
			Prompt: "first",
			OnEvent: func(e ryn.Event) {
				if e.Type == ryn.EventTextDelta && e.Text == "initial" {
					close(started)
				}
			},
		})
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for agy start")
	}
	if ctrl, err := sess.Steer(context.Background(), "second"); err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Steer failed: ctrl=%+v err=%v", ctrl, err)
	}
	<-done
	if runErr != nil || res.Text != "initial|steered:second" {
		t.Fatalf("expected steer takeover completion, got res=%+v err=%v", res, runErr)
	}

	// 2. Model strict rejection via set_config_option.
	cmdR, envR := agyHelperCmd(t, "reject_model")
	sessR, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderAgy,
		Command:  cmdR,
		WorkDir:  t.TempDir(),
		Model:    "bad-model",
		Env:      envR,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessR.Close()
	if _, err := sessR.RunTurn(context.Background(), ryn.Turn{Prompt: "hi"}); !ryn.IsCode(err, ryn.ErrModelMismatch) {
		t.Fatalf("expected ErrModelMismatch, got %v", err)
	}

	// 3. session/resume fallback to session/load.
	store, err := session.NewFileStore(filepath.Join(t.TempDir(), "sessions.json"))
	if err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir()
	cmdL, envL := agyHelperCmd(t, "resume_fallback_load")
	var sawLoad bool
	cfgL := ryn.Config{
		Provider:     ryn.ProviderAgy,
		Command:      cmdL,
		WorkDir:      workDir,
		Env:          envL,
		SessionStore: store,
		SessionKey:   "agy-1",
		RawFrameSink: func(f ryn.RawFrame) {
			if f.Direction == ryn.FrameIn && strings.Contains(string(f.Payload), `"session/load"`) {
				sawLoad = true
			}
		},
	}
	fp := session.FingerprintFromConfig(cfgL, "")
	if err := session.Save(store, "agy-1", "agy-s1", fp); err != nil {
		t.Fatal(err)
	}
	sessL, err := ryn.Open(context.Background(), cfgL)
	if err != nil {
		t.Fatal(err)
	}
	defer sessL.Close()
	if _, err := sessL.RunTurn(context.Background(), ryn.Turn{Prompt: "ping"}); err != nil {
		t.Fatalf("resume->load fallback failed: %v", err)
	}
	if !sawLoad {
		t.Fatalf("expected fallback from session/resume to session/load")
	}
}

func TestAgyBudgetAndProbe(t *testing.T) {
	cmd, env := agyHelperCmd(t, "budget")
	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider:   ryn.ProviderAgy,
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

	t.Setenv("GO_WANT_AGY_HELPER", "1")
	exe, _ := os.Executable()
	pr := ryn.Probe(context.Background(), ryn.ProviderAgy, exe, "-test.run=^TestHelperAgyServer$", "--")
	if !pr.Installed || !strings.Contains(pr.Version, "1.8.0-fake") {
		t.Fatalf("unexpected probe: %+v", pr)
	}

	// Dynamic permission optionId selection (prefers allow_always over allow_once).
	cmdP, envP := agyHelperCmd(t, "permission")
	sessP, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderAgy,
		Command:  cmdP,
		WorkDir:  t.TempDir(),
		Env:      envP,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessP.Close()
	resP, err := sessP.RunTurn(context.Background(), ryn.Turn{Prompt: "need perm"})
	if err != nil || resP.Text != "perm:opt-always" {
		t.Fatalf("expected dynamic allow_always optionId 'opt-always', got res=%+v err=%v", resP, err)
	}

	// Verify per-model auto-compact & hard-recycle defaults.
	if got := agy.ModelAutoCompactDefault("gemini-flash"); got != agy.DefaultAutoCompactLight {
		t.Fatalf("flash auto-compact = %d, want %d", got, agy.DefaultAutoCompactLight)
	}
	if got := agy.ModelAutoCompactDefault("gemini-4-neon-high"); got != agy.DefaultAutoCompactFlagship {
		t.Fatalf("neon auto-compact = %d, want %d", got, agy.DefaultAutoCompactFlagship)
	}
	if got := agy.ModelHardRecycleDefault("claude-sonnet"); got != agy.DefaultHardRecycleBalanced {
		t.Fatalf("sonnet hard-recycle = %d, want %d", got, agy.DefaultHardRecycleBalanced)
	}
}

func TestAgyExecutorErrorSurfacesAsTurnError(t *testing.T) {
	// 1. Upstream network/TLS failure emitted by agy as "⚠ agent executor error:" with stopReason="end_turn".
	cmd1, env1 := agyHelperCmd(t, "executor_error")
	sess1, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderAgy,
		Command:  cmd1,
		WorkDir:  t.TempDir(),
		Env:      env1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess1.Close()
	res1, err1 := sess1.RunTurn(context.Background(), ryn.Turn{Prompt: "work"})
	if !ryn.IsCode(err1, ryn.ErrAuthOrUpstream) || res1 == nil || res1.StopReason != ryn.StopReasonError {
		t.Fatalf("expected ErrAuthOrUpstream + StopReasonError, got res=%+v err=%v", res1, err1)
	}

	// 2. Executor construction failure emitted as "⚠ failed to construct executor:".
	cmd2, env2 := agyHelperCmd(t, "construct_error")
	sess2, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderAgy,
		Command:  cmd2,
		WorkDir:  t.TempDir(),
		Env:      env2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	res2, err2 := sess2.RunTurn(context.Background(), ryn.Turn{Prompt: "work"})
	if !ryn.IsCode(err2, ryn.ErrProtocolError) || res2 == nil || res2.StopReason != ryn.StopReasonError {
		t.Fatalf("expected ErrProtocolError + StopReasonError, got res=%+v err=%v", res2, err2)
	}

	// 3. Explicit non-end_turn stopReason ("error").
	cmd3, env3 := agyHelperCmd(t, "stop_reason_error")
	sess3, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderAgy,
		Command:  cmd3,
		WorkDir:  t.TempDir(),
		Env:      env3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess3.Close()
	res3, err3 := sess3.RunTurn(context.Background(), ryn.Turn{Prompt: "work"})
	if !ryn.IsCode(err3, ryn.ErrProtocolError) || res3 == nil || res3.StopReason != ryn.StopReasonError {
		t.Fatalf("expected ErrProtocolError + StopReasonError, got res=%+v err=%v", res3, err3)
	}

	// 4. Quota exhaustion emitted as a bare "⚠ Individual quota reached ..." chunk with end_turn.
	cmdQ, envQ := agyHelperCmd(t, "quota_reached")
	sessQ, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderAgy,
		Command:  cmdQ,
		WorkDir:  t.TempDir(),
		Env:      envQ,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sessQ.Close()
	resQ, errQ := sessQ.RunTurn(context.Background(), ryn.Turn{Prompt: "work"})
	if !ryn.IsCode(errQ, ryn.ErrAuthOrUpstream) || resQ == nil || resQ.StopReason != ryn.StopReasonError {
		t.Fatalf("expected quota chunk as ErrAuthOrUpstream + StopReasonError, got res=%+v err=%v", resQ, errQ)
	}
	if !strings.Contains(errQ.Error(), "Resets in 2h18m55s") {
		t.Fatalf("quota error should keep the reset hint, got %v", errQ)
	}

	// 5. Subsequent normal model text clears any earlier matching text (no false positive).
	cmd4, env4 := agyHelperCmd(t, "executor_error_recovered")
	sess4, err := ryn.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderAgy,
		Command:  cmd4,
		WorkDir:  t.TempDir(),
		Env:      env4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess4.Close()
	res4, err4 := sess4.RunTurn(context.Background(), ryn.Turn{Prompt: "work"})
	if err4 != nil || res4.StopReason != ryn.StopReasonEndTurn {
		t.Fatalf("expected clean end_turn when model continues, got res=%+v err=%v", res4, err4)
	}
}
