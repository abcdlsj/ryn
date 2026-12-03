package ryntest_test

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/recorder"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func TestFakeRuntimeLifecycleAndHonestCapabilities(t *testing.T) {
	workDir := t.TempDir()
	caps := ryntest.DefaultFakeCapabilities()
	caps.Compact = false

	var mu sync.Mutex
	var obsEvents []string
	obs := ryn.ObserverHooks{
		SessionOpen: func(_ context.Context, info ryn.SessionInfo) {
			mu.Lock()
			obsEvents = append(obsEvents, "open:"+info.SessionID)
			mu.Unlock()
		},
		TurnStart: func(_ context.Context, info ryn.TurnInfo) {
			mu.Lock()
			obsEvents = append(obsEvents, "turn_start:"+info.TurnID)
			mu.Unlock()
		},
		TurnEnd: func(_ context.Context, res *ryn.TurnResult, _ error) {
			mu.Lock()
			obsEvents = append(obsEvents, "turn_end:"+res.TurnID)
			mu.Unlock()
		},
		SessionClose: func(_ context.Context, info ryn.SessionInfo, _ ryn.SessionMetrics) {
			mu.Lock()
			obsEvents = append(obsEvents, "close:"+info.SessionID)
			mu.Unlock()
		},
	}

	sess := ryntest.NewFakeSession(context.Background(), ryntest.FakeConfig{
		Provider:     ryn.ProviderAgy,
		Capabilities: &caps,
		SessionID:    "sess-fake-1",
		Turns: []ryntest.ScriptedTurn{
			{
				Events: []ryn.Event{
					{Type: ryn.EventTextDelta, Text: "part1 "},
					{Type: ryn.EventToolStarted, ToolCallID: "t1", ToolName: "read_file", ToolInput: "go.mod"},
					{Type: ryn.EventToolEnded, ToolCallID: "t1", ToolName: "read_file", DurationMs: 25},
					{Type: ryn.EventTextDelta, Text: "part2"},
				},
				Usage: ryn.Usage{InputTokens: 200, OutputTokens: 50, ContextWindowTokens: 1000},
			},
		},
	}, ryn.Config{
		Provider: ryn.ProviderAgy,
		WorkDir:  workDir,
		Observer: obs,
	})

	// Compact must be refused honestly because caps.Compact == false.
	ctrl, err := sess.Compact(context.Background())
	if ctrl.Status != ryn.ControlRejected || !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
		t.Fatalf("expected Compact rejected with ErrUnsupportedCapability, got ctrl=%+v err=%v", ctrl, err)
	}

	// Deliver when idle queues message.
	ctrl, err = sess.Deliver(context.Background(), "queued note")
	if err != nil || ctrl.Status != ryn.ControlQueued {
		t.Fatalf("expected Deliver queued, got ctrl=%+v err=%v", ctrl, err)
	}
	if len(sess.DeliveredQueue()) != 1 {
		t.Fatalf("expected 1 delivered message in queue")
	}

	var streamed []ryn.Event
	res, err := sess.RunTurn(context.Background(), ryn.Turn{
		Prompt: "hello",
		OnEvent: func(e ryn.Event) {
			streamed = append(streamed, e)
		},
	})
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if res.Text != "part1 part2" || res.StopReason != ryn.StopReasonEndTurn {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}
	if len(streamed) == 0 {
		t.Fatalf("expected streamed events")
	}
	// Verify strictly monotonic sequence numbers.
	for i := 1; i < len(streamed); i++ {
		if streamed[i].Seq <= streamed[i-1].Seq {
			t.Fatalf("non-monotonic seq: %d <= %d", streamed[i].Seq, streamed[i-1].Seq)
		}
	}

	if err := sess.GracefulClose(context.Background()); err != nil {
		t.Fatalf("GracefulClose failed: %v", err)
	}

	mu.Lock()
	gotObs := strings.Join(obsEvents, ",")
	mu.Unlock()
	if gotObs != "open:sess-fake-1,turn_start:turn-1,turn_end:turn-1,close:sess-fake-1" {
		t.Fatalf("unexpected observer sequence: %s", gotObs)
	}
}

func TestFakeRuntimeSteerAbortAndGuardrails(t *testing.T) {
	// 1. Steer + Abort during an active WaitForAbort turn.
	sess := ryntest.NewFakeSession(context.Background(), ryntest.FakeConfig{
		Provider: ryn.ProviderCodex,
		Turns: []ryntest.ScriptedTurn{
			{
				Events:       []ryn.Event{{Type: ryn.EventTextDelta, Text: "working..."}},
				WaitForAbort: true,
			},
		},
	}, ryn.Config{Provider: ryn.ProviderCodex})
	defer sess.Close()

	started := make(chan struct{})
	done := make(chan struct{})
	var res *ryn.TurnResult
	var runErr error

	go func() {
		defer close(done)
		res, runErr = sess.RunTurn(context.Background(), ryn.Turn{
			Prompt: "long task",
			OnEvent: func(e ryn.Event) {
				if e.Type == ryn.EventTextDelta && e.Text == "working..." {
					close(started)
				}
			},
		})
	}()

	<-started
	ctrl, err := sess.Steer(context.Background(), "hurry up")
	if err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Steer failed: ctrl=%+v err=%v", ctrl, err)
	}
	// Give RunTurn goroutine a moment to consume steer before aborting.
	time.Sleep(20 * time.Millisecond)

	ctrl, err = sess.Abort(context.Background())
	if err != nil || ctrl.Status != ryn.ControlAccepted {
		t.Fatalf("Abort failed: ctrl=%+v err=%v", ctrl, err)
	}
	<-done

	if !ryn.IsCode(runErr, ryn.ErrAborted) || res.StopReason != ryn.StopReasonAborted {
		t.Fatalf("expected ErrAborted, got res=%+v err=%v", res, runErr)
	}
	if !strings.Contains(res.Text, "[steer:hurry up]") {
		t.Fatalf("expected steer text in output, got %q", res.Text)
	}

	// 2. Guardrails: tool call budget exceeded.
	gs := ryntest.NewFakeSession(context.Background(), ryntest.FakeConfig{
		Provider: ryn.ProviderCodex,
		Turns: []ryntest.ScriptedTurn{
			{
				Events: []ryn.Event{
					{Type: ryn.EventToolStarted, ToolCallID: "1", ToolName: "bash"},
					{Type: ryn.EventToolEnded, ToolCallID: "1", ToolName: "bash", DurationMs: 10},
					{Type: ryn.EventToolStarted, ToolCallID: "2", ToolName: "bash"},
				},
			},
		},
	}, ryn.Config{
		Provider:   ryn.ProviderCodex,
		Guardrails: ryn.GuardrailsConfig{MaxToolCallsPerTurn: 1},
	})
	defer gs.Close()

	gRes, gErr := gs.RunTurn(context.Background(), ryn.Turn{Prompt: "run tools"})
	if !ryn.IsCode(gErr, ryn.ErrBudgetExceeded) || gRes.StopReason != ryn.StopReasonBudgetExceeded {
		t.Fatalf("expected ErrBudgetExceeded, got res=%+v err=%v", gRes, gErr)
	}
}

func TestFlightRecorderReplayHarnessRoundTrip(t *testing.T) {
	recPath := filepath.Join(t.TempDir(), "flight.jsonl")
	rec, err := recorder.OpenFile(recPath, recorder.Options{
		Header: &recorder.Header{
			SessionID: "sess-replay-1",
			Provider:  ryn.ProviderPi,
			Model:     "claude-sonnet",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	sess := ryntest.NewFakeSession(context.Background(), ryntest.FakeConfig{
		Provider:  ryn.ProviderPi,
		SessionID: "sess-replay-1",
		Model:     "claude-sonnet",
		Turns: []ryntest.ScriptedTurn{
			{
				RawFrames: []ryn.RawFrame{
					{Direction: ryn.FrameIn, Payload: []byte(`{"type":"prompt","text":"hello"}`)},
					{Direction: ryn.FrameOut, Payload: []byte(`{"type":"text_delta","text":"world"}`)},
				},
				Events: []ryn.Event{
					{Type: ryn.EventTextDelta, Text: "world"},
					{Type: ryn.EventToolStarted, ToolCallID: "tc-1", ToolName: "grep"},
					{Type: ryn.EventToolEnded, ToolCallID: "tc-1", ToolName: "grep", DurationMs: 40},
				},
				Usage: ryn.Usage{InputTokens: 800, OutputTokens: 100, ContextWindowTokens: 1000},
			},
		},
	}, ryn.Config{
		Provider: ryn.ProviderPi,
		Recorder: rec,
	})

	if _, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "hello"}); err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}

	// Replay offline with guardrails enabled (context warn at 0.75).
	replayRes, err := ryntest.ReplayFile(context.Background(), recPath, ryntest.ReplayOptions{
		Guardrails: ryn.GuardrailsConfig{ContextUsageWarnRatio: 0.75},
	})
	if err != nil {
		t.Fatalf("ReplayFile failed: %v", err)
	}
	if replayRes.Header == nil || replayRes.Header.SessionID != "sess-replay-1" {
		t.Fatalf("unexpected replay header: %+v", replayRes.Header)
	}
	if len(replayRes.Frames) != 2 {
		t.Fatalf("expected 2 replayed frames, got %d", len(replayRes.Frames))
	}
	if len(replayRes.Turns) != 1 || replayRes.Turns[0].Text != "world" {
		t.Fatalf("unexpected replayed turns: %+v", replayRes.Turns)
	}
	if replayRes.Metrics.ToolCalls != 1 || replayRes.Metrics.ToolStats["grep"].MaxDurationMs != 40 {
		t.Fatalf("unexpected replayed metrics: %+v", replayRes.Metrics)
	}
	if len(replayRes.Signals) != 1 || replayRes.Signals[0].Kind != ryn.GuardrailContextWarn {
		t.Fatalf("expected 1 context_warn guardrail signal during replay, got %+v", replayRes.Signals)
	}

	// Also verify NewReplaySession turns the recording into a live ryn.Session.
	records, err := recorder.ReadFile(recPath)
	if err != nil {
		t.Fatal(err)
	}
	replaySess, err := ryntest.NewReplaySession(context.Background(), records, ryn.Config{
		Provider: ryn.ProviderPi,
	})
	if err != nil {
		t.Fatalf("NewReplaySession failed: %v", err)
	}
	defer replaySess.Close()

	tr, err := replaySess.RunTurn(context.Background(), ryn.Turn{Prompt: "replay"})
	if err != nil || tr.Text != "world" {
		t.Fatalf("unexpected replay session turn: tr=%+v err=%v", tr, err)
	}
}
