package ryntest_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/recorder"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func TestSanitizedLiveCLIRecordingFixtures(t *testing.T) {
	cases := []struct {
		file       string
		provider   ryn.Provider
		model      string
		wantText   string
		wantTools  int64
		wantStop   ryn.StopReason
		wantErr    ryn.ErrorCode
		wantInTok  int64
		wantOutTok int64
	}{
		{
			file:       "pi_tool_smoke.jsonl",
			provider:   ryn.ProviderPi,
			model:      "deepseek/deepseek-v4.1-flash",
			wantText:   "SMOKE_OK",
			wantTools:  1,
			wantStop:   ryn.StopReasonEndTurn,
			wantInTok:  1592,
			wantOutTok: 48,
		},
		{
			file:       "codex_smoke.jsonl",
			provider:   ryn.ProviderCodex,
			model:      "gpt-5.6-sol",
			wantText:   "PONG",
			wantTools:  0,
			wantStop:   ryn.StopReasonEndTurn,
			wantInTok:  17514,
			wantOutTok: 6,
		},
		{
			file:       "agy_smoke.jsonl",
			provider:   ryn.ProviderAgy,
			model:      "gemini-4-neon-high",
			wantText:   "PONG",
			wantTools:  0,
			wantStop:   ryn.StopReasonEndTurn,
			wantInTok:  9265,
			wantOutTok: 25,
		},
		{
			file:     "claude_auth_error.jsonl",
			provider: ryn.ProviderClaude,
			model:    "claude-opus-5-5",
			wantStop: ryn.StopReasonError,
			wantErr:  ryn.ErrAuthOrUpstream,
		},
	}

	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			path := filepath.Join("testdata", tc.file)
			res, err := ryntest.ReplayFile(context.Background(), path, ryntest.ReplayOptions{})
			if err != nil {
				t.Fatalf("ReplayFile(%s): %v", tc.file, err)
			}
			if res.Header == nil || res.Header.Provider != tc.provider || res.Header.Model != tc.model {
				t.Fatalf("unexpected header: %+v", res.Header)
			}
			if len(res.Turns) != 1 {
				t.Fatalf("expected 1 turn, got %d", len(res.Turns))
			}
			tr := res.Turns[0]
			if tr.Model != tc.model || tr.Text != tc.wantText || tr.StopReason != tc.wantStop {
				t.Fatalf("unexpected replayed turn: %+v", tr)
			}
			if tr.Metrics.ErrorCode != tc.wantErr {
				t.Fatalf("error code = %q, want %q", tr.Metrics.ErrorCode, tc.wantErr)
			}
			if res.Metrics.ToolCalls != tc.wantTools {
				t.Fatalf("tool calls = %d, want %d", res.Metrics.ToolCalls, tc.wantTools)
			}
			if res.Metrics.TotalUsage.InputTokens != tc.wantInTok || res.Metrics.TotalUsage.OutputTokens != tc.wantOutTok {
				t.Fatalf("usage = %+v, want in=%d out=%d", res.Metrics.TotalUsage, tc.wantInTok, tc.wantOutTok)
			}

			// Verify NewReplaySession can replay the same records as a ryn.Session.
			recs, err := recorder.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			rs, err := ryntest.NewReplaySession(context.Background(), recs, ryn.Config{WorkDir: t.TempDir()})
			if err != nil {
				t.Fatalf("NewReplaySession: %v", err)
			}
			defer rs.Close()
			runRes, _ := rs.RunTurn(context.Background(), ryn.Turn{Prompt: "replay"})
			if runRes == nil || runRes.Text != tc.wantText {
				t.Fatalf("NewReplaySession RunTurn got %+v, want text %q", runRes, tc.wantText)
			}
		})
	}
}

func TestReplayMalformedJSONLAndGuardrailSignals(t *testing.T) {
	if _, err := ryntest.Replay(context.Background(), strings.NewReader("{not-valid-json\n"), ryntest.ReplayOptions{}); err == nil {
		t.Fatal("expected error for malformed JSONL")
	}

	path := filepath.Join("testdata", "pi_tool_smoke.jsonl")
	res, err := ryntest.ReplayFile(context.Background(), path, ryntest.ReplayOptions{
		Guardrails: ryn.GuardrailsConfig{
			ContextUsageWarnRatio: 0.01,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Signals) == 0 {
		t.Fatalf("expected guardrail signal from replay with low ContextUsageWarnRatio")
	}
}
