package ryn_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
)

type stubFactory struct {
	provider ryn.Provider
	caps     ryn.Capabilities
	opened   int
}

func (s *stubFactory) Provider() ryn.Provider         { return s.provider }
func (s *stubFactory) Capabilities() ryn.Capabilities { return s.caps }
func (s *stubFactory) Probe(_ context.Context, _ ...string) ryn.ProbeResult {
	return ryn.ProbeResult{
		Provider:     s.provider,
		Installed:    true,
		ResolvedPath: "/usr/local/bin/" + string(s.provider),
		Version:      "1.2.3",
		Capabilities: s.caps,
	}
}
func (s *stubFactory) Open(_ context.Context, _ ryn.Config) (ryn.Session, error) {
	s.opened++
	return nil, nil
}

func TestValidateConfigAndRefuseOnOpen(t *testing.T) {
	workDir := t.TempDir()
	filePath := filepath.Join(workDir, "not-a-dir.txt")
	if err := os.WriteFile(filePath, []byte("hi"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Missing provider.
	if err := ryn.ValidateConfig(ryn.Config{WorkDir: workDir}); !ryn.IsCode(err, ryn.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for empty provider, got %v", err)
	}

	// Invalid workdir (missing, file, empty).
	for _, wd := range []string{"", filepath.Join(workDir, "does-not-exist"), filePath} {
		err := ryn.ValidateConfig(ryn.Config{Provider: ryn.ProviderCodex, WorkDir: wd})
		if !ryn.IsCode(err, ryn.ErrWorkDirInvalid) {
			t.Fatalf("workdir=%q: expected ErrWorkDirInvalid, got %v", wd, err)
		}
	}

	// Invalid effort.
	if err := ryn.ValidateConfig(ryn.Config{Provider: ryn.ProviderCodex, WorkDir: workDir, Effort: "turbo"}); !ryn.IsCode(err, ryn.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for invalid effort, got %v", err)
	}

	// Isolated without BaseDir.
	if err := ryn.ValidateConfig(ryn.Config{
		Provider:  ryn.ProviderCodex,
		WorkDir:   workDir,
		Isolation: ryn.IsolationConfig{Mode: ryn.IsolationIsolated},
	}); !ryn.IsCode(err, ryn.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for isolated without base_dir, got %v", err)
	}

	// Invalid guardrails.
	if err := ryn.ValidateConfig(ryn.Config{
		Provider: ryn.ProviderCodex,
		WorkDir:  workDir,
		Guardrails: ryn.GuardrailsConfig{
			ContextUsageWarnRatio:    0.9,
			ContextUsageRecycleRatio: 0.8,
		},
	}); !ryn.IsCode(err, ryn.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when warn > recycle, got %v", err)
	}

	// Refuse-on-open via ryn.Open against limited adapter capabilities.
	limited := &stubFactory{
		provider: ryn.Provider("test-limited"),
		caps: ryn.Capabilities{
			SystemPromptMode: ryn.SystemPromptInlineFirstTurn,
			Effort:           false,
			Isolation:        false,
			Resume:           false,
		},
	}
	if err := ryn.RegisterAdapter(limited); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ryn.UnregisterAdapter(limited.provider) })

	cases := []struct {
		name string
		cfg  ryn.Config
	}{
		{
			name: "unsupported effort",
			cfg:  ryn.Config{Provider: limited.provider, WorkDir: workDir, Effort: "high"},
		},
		{
			name: "unsupported isolation",
			cfg:  ryn.Config{Provider: limited.provider, WorkDir: workDir, Isolation: ryn.Isolated(workDir)},
		},
		{
			name: "unsupported resume",
			cfg:  ryn.Config{Provider: limited.provider, WorkDir: workDir, SessionKey: "sess-1"},
		},
	}
	for _, tc := range cases {
		_, err := ryn.Open(context.Background(), tc.cfg)
		if !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
			t.Fatalf("%s: expected ErrUnsupportedCapability, got %v", tc.name, err)
		}
	}
	if limited.opened != 0 {
		t.Fatalf("refuse-on-open violated: adapter Open called %d times", limited.opened)
	}

	// Probe & ProbeAll.
	pr := ryn.Probe(context.Background(), limited.provider)
	if !pr.Installed || pr.Version != "1.2.3" {
		t.Fatalf("unexpected probe result: %+v", pr)
	}
	all := ryn.ProbeAll(context.Background())
	if len(all) < len(ryn.KnownProviders())+1 {
		t.Fatalf("expected at least %d probe results, got %d", len(ryn.KnownProviders())+1, len(all))
	}
}

func TestErrorRedactionAndMatching(t *testing.T) {
	cause := errors.New("upstream failed: Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.secretpayload and sk-ant-1234567890abcdef")
	err := ryn.WrapError(ryn.ErrAuthOrUpstream, ryn.ProviderClaude, "run_turn", "OPENAI_API_KEY=sk-proj-abcdefghijklmno1234", cause)

	if !ryn.IsCode(err, ryn.ErrAuthOrUpstream) {
		t.Fatalf("expected ErrAuthOrUpstream, got %s", ryn.CodeOf(err))
	}
	if !errors.Is(err, &ryn.Error{Code: ryn.ErrAuthOrUpstream}) {
		t.Fatalf("errors.Is by ErrorCode failed")
	}
	if !errors.Is(err, cause) {
		t.Fatalf("errors.Is unwrap cause failed")
	}

	rendered := err.Error()
	for _, secret := range []string{"eyJhbGciOiJIUzI1NiJ9", "sk-ant-1234567890abcdef", "sk-proj-abcdefghijklmno1234"} {
		if strings.Contains(rendered, secret) {
			t.Fatalf("secret %q leaked in Error(): %s", secret, rendered)
		}
	}
	if !strings.Contains(rendered, ryn.RedactedPlaceholder) {
		t.Fatalf("expected redacted placeholder in %q", rendered)
	}
}

func TestRedactionHelpers(t *testing.T) {
	input := `Authorization: Bearer super_secret_token_99999 x-api-key: rawkey123 {"api_key":"sk-1234567890abcdef","token":"ghp_123456789012345678901234"} AWS_SECRET_KEY=topsecret`
	out := ryn.RedactText(input)
	for _, leak := range []string{"super_secret_token_99999", "rawkey123", "sk-1234567890abcdef", "ghp_123456789012345678901234", "topsecret"} {
		if strings.Contains(out, leak) {
			t.Fatalf("secret %q leaked in RedactText: %s", leak, out)
		}
	}

	if !ryn.IsSensitiveKey("ANTHROPIC_API_KEY") || !ryn.IsSensitiveKey("Authorization") || ryn.IsSensitiveKey("TERM") {
		t.Fatalf("unexpected IsSensitiveKey classification")
	}
	if got := ryn.RedactKeyValue("GITHUB_TOKEN", "plain"); got != ryn.RedactedPlaceholder {
		t.Fatalf("expected sensitive key value redacted, got %q", got)
	}
	if got := ryn.RedactPreview("hello world from ryn", 10); got != "hello w..." {
		t.Fatalf("unexpected preview: %q", got)
	}
	if got := ryn.RedactPayloadSummary(42); got != "[redacted payload: 42 bytes]" {
		t.Fatalf("unexpected payload summary: %q", got)
	}
}

func TestMetricsCollector(t *testing.T) {
	c := ryn.NewMetricsCollector("sess-1", ryn.ProviderCodex)
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

	c.StartTurn("turn-1", t0)
	c.ObserveEvent(ryn.Event{Type: ryn.EventTextDelta, Timestamp: t0.Add(150 * time.Millisecond), Text: "hi"})
	c.ObserveEvent(ryn.Event{Type: ryn.EventToolStarted, Timestamp: t0.Add(200 * time.Millisecond), ToolCallID: "tc-1", ToolName: "bash"})
	c.ObserveEvent(ryn.Event{Type: ryn.EventToolEnded, Timestamp: t0.Add(500 * time.Millisecond), ToolCallID: "tc-1", ToolName: "bash"})
	c.ObserveEvent(ryn.Event{Type: ryn.EventToolStarted, Timestamp: t0.Add(600 * time.Millisecond), ToolCallID: "tc-2", ToolName: "bash"})
	c.ObserveEvent(ryn.Event{Type: ryn.EventToolEnded, Timestamp: t0.Add(700 * time.Millisecond), ToolCallID: "tc-2", ToolName: "bash", ToolError: "exit 1"})
	c.ObserveEvent(ryn.Event{
		Type:      ryn.EventUsage,
		Timestamp: t0.Add(800 * time.Millisecond),
		Usage: &ryn.Usage{
			InputTokens:         1000,
			CachedInputTokens:   500,
			OutputTokens:        200,
			ReasoningTokens:     50,
			ContextWindowTokens: 10000,
		},
	})
	tm := c.EndTurn(t0.Add(1000*time.Millisecond), ryn.StopReasonEndTurn, "")

	if !tm.HasTTFT || tm.TTFTMs != 150 {
		t.Fatalf("expected TTFT 150ms, got %+v", tm)
	}
	if tm.DurationMs != 1000 {
		t.Fatalf("expected duration 1000ms, got %d", tm.DurationMs)
	}
	if tm.ToolCalls != 2 || tm.ToolErrors != 1 {
		t.Fatalf("expected 2 tool calls / 1 error, got %+v", tm)
	}
	bashStats := tm.ToolStats["bash"]
	if bashStats.Calls != 2 || bashStats.Errors != 1 || bashStats.MinDurationMs != 100 || bashStats.MaxDurationMs != 300 || bashStats.AvgDurationMs() != 200 {
		t.Fatalf("unexpected bash stats: %+v", bashStats)
	}

	// Verify 0ms first sample is preserved as MinDurationMs when followed by a slower call.
	t1 := t0.Add(2 * time.Second)
	c.StartTurn("turn-2", t1)
	c.ObserveEvent(ryn.Event{Type: ryn.EventToolStarted, Timestamp: t1, ToolCallID: "z1", ToolName: "fast"})
	c.ObserveEvent(ryn.Event{Type: ryn.EventToolEnded, Timestamp: t1, ToolCallID: "z1", ToolName: "fast", DurationMs: 0})
	c.ObserveEvent(ryn.Event{Type: ryn.EventToolStarted, Timestamp: t1, ToolCallID: "z2", ToolName: "fast"})
	c.ObserveEvent(ryn.Event{Type: ryn.EventToolEnded, Timestamp: t1.Add(50 * time.Millisecond), ToolCallID: "z2", ToolName: "fast", DurationMs: 50})
	tm2 := c.EndTurn(t1.Add(60*time.Millisecond), ryn.StopReasonEndTurn, "")
	fastStats := tm2.ToolStats["fast"]
	if fastStats.Calls != 2 || fastStats.MinDurationMs != 0 || fastStats.MaxDurationMs != 50 {
		t.Fatalf("expected 0ms min preserved (min=0, max=50), got %+v", fastStats)
	}

	c.RecordSteer()
	c.RecordAbort()
	c.RecordCompact()
	c.RecordRetry()
	c.RecordError(ryn.ErrTimeout)

	// Concurrency smoke check under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.Snapshot()
		}()
	}
	wg.Wait()

	snap := c.Snapshot()
	if snap.Turns != 2 || snap.AvgTTFTMs != 75 || snap.SteerCount != 1 || snap.AbortCount != 1 || snap.CompactCount != 1 || snap.RetryCount != 1 {
		t.Fatalf("unexpected session snapshot: %+v", snap)
	}
	if snap.ToolStats["fast"].MinDurationMs != 0 || snap.ToolStats["fast"].MaxDurationMs != 50 {
		t.Fatalf("unexpected session fast tool stats: %+v", snap.ToolStats["fast"])
	}
	if snap.ErrorCounts[ryn.ErrTimeout] != 1 {
		t.Fatalf("expected timeout error count 1, got %+v", snap.ErrorCounts)
	}
	if ratio := snap.TotalUsage.EffectiveContextRatio(); ratio < 0.14 || ratio > 0.16 {
		t.Fatalf("expected context ratio ~0.15, got %v", ratio)
	}
}

func TestGuardrailTracker(t *testing.T) {
	gt := ryn.NewGuardrailTracker(ryn.GuardrailsConfig{
		MaxToolCallsPerTurn:      2,
		ContextUsageWarnRatio:    0.7,
		ContextUsageRecycleRatio: 0.9,
	})

	if sig := gt.OnToolCall(); sig != nil {
		t.Fatalf("call 1 should be allowed, got %+v", sig)
	}
	if sig := gt.OnToolCall(); sig != nil {
		t.Fatalf("call 2 should be allowed, got %+v", sig)
	}
	sig := gt.OnToolCall()
	if sig == nil || !sig.Abort || sig.Code != ryn.ErrBudgetExceeded {
		t.Fatalf("call 3 should exceed budget, got %+v", sig)
	}

	// ResetTurn resets tool budget.
	gt.ResetTurn()
	if sig := gt.OnToolCall(); sig != nil {
		t.Fatalf("after ResetTurn call 1 should be allowed, got %+v", sig)
	}

	// Context warn and recycle fire once each until ResetContext.
	sigs := gt.OnUsage(ryn.Usage{InputTokens: 750, ContextWindowTokens: 1000})
	if len(sigs) != 1 || sigs[0].Kind != ryn.GuardrailContextWarn {
		t.Fatalf("expected 1 warn signal, got %+v", sigs)
	}
	if again := gt.OnUsage(ryn.Usage{InputTokens: 800, ContextWindowTokens: 1000}); len(again) != 0 {
		t.Fatalf("warn should not re-fire, got %+v", again)
	}
	sigs = gt.OnUsage(ryn.Usage{InputTokens: 920, ContextWindowTokens: 1000})
	if len(sigs) != 1 || sigs[0].Kind != ryn.GuardrailContextRecycle {
		t.Fatalf("expected 1 recycle signal, got %+v", sigs)
	}

	gt.ResetContext()
	sigs = gt.OnUsage(ryn.Usage{ContextRatio: 0.95})
	if len(sigs) != 2 {
		t.Fatalf("after ResetContext both warn and recycle should fire, got %+v", sigs)
	}
}
