package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/abcdlsj/ryn"
)

func TestCLIProbeJSONAndHuman(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runCLI(context.Background(), []string{"probe", "--fake", "--json"}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("probe --fake --json exited %d: stderr=%s", code, stderr.String())
	}
	var probes []ryn.ProbeResult
	if err := json.Unmarshal(stdout.Bytes(), &probes); err != nil {
		t.Fatalf("invalid probe JSON: %v\noutput=%s", err, stdout.String())
	}
	if len(probes) != 5 {
		t.Fatalf("expected 5 providers, got %d", len(probes))
	}
	for _, p := range probes {
		if !p.Installed {
			t.Fatalf("expected fake provider %q installed", p.Provider)
		}
	}

	stdout.Reset()
	stderr.Reset()
	code = runCLI(context.Background(), []string{"probe", "--fake"}, nil, &stdout, &stderr)
	if code != 0 || !strings.Contains(stdout.String(), "PROVIDER") || !strings.Contains(stdout.String(), "codex") {
		t.Fatalf("unexpected human probe output (code=%d): %s", code, stdout.String())
	}
}

func TestCLIRunFakeRecordAndInspect(t *testing.T) {
	workDir := t.TempDir()
	recPath := filepath.Join(t.TempDir(), "run.jsonl")

	// 1. Run in --fake --json mode with Flight Recorder.
	var stdout, stderr bytes.Buffer
	code := runCLI(context.Background(), []string{
		"run",
		"--provider", "pi",
		"--workdir", workDir,
		"--model", "fake-model",
		"--record", recPath,
		"--fake",
		"--json",
		"hello cli",
	}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("ryn run --fake --json exited %d: stderr=%s", code, stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) < 3 {
		t.Fatalf("expected NDJSON event lines, got %q", stdout.String())
	}
	var sawCompleted bool
	for _, line := range lines {
		var ev ryn.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("invalid NDJSON event line %q: %v", line, err)
		}
		if ev.Type == ryn.EventTurnCompleted {
			sawCompleted = true
		}
	}
	if !sawCompleted {
		t.Fatalf("expected turn_completed event in NDJSON stream")
	}

	// 2. Inspect recording in human-readable mode.
	stdout.Reset()
	stderr.Reset()
	code = runCLI(context.Background(), []string{"inspect", recPath}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("ryn inspect exited %d: stderr=%s", code, stderr.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "provider=pi") || !strings.Contains(out, "fake_tool") || !strings.Contains(out, "turns=1") {
		t.Fatalf("unexpected inspect output:\n%s", out)
	}

	// 3. Inspect recording in --json mode.
	stdout.Reset()
	stderr.Reset()
	code = runCLI(context.Background(), []string{"inspect", "--json", recPath}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("ryn inspect --json exited %d: stderr=%s", code, stderr.String())
	}
	var sum inspectSummary
	if err := json.Unmarshal(stdout.Bytes(), &sum); err != nil {
		t.Fatalf("invalid inspect JSON: %v", err)
	}
	if sum.TurnCount != 1 || sum.Provider != ryn.ProviderPi || sum.Metrics.ToolCalls != 1 {
		t.Fatalf("unexpected inspect JSON summary: %+v", sum)
	}
}

func TestCLIServeStdioFakeEndToEnd(t *testing.T) {
	in := strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"probe"}` + "\n")
	var stdout, stderr bytes.Buffer
	code := runCLI(context.Background(), []string{"serve", "--stdio", "--fake"}, in, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("ryn serve --stdio --fake exited %d: stderr=%s", code, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("expected clean stderr, got %q", stderr.String())
	}
	var resp struct {
		JSONRPC string            `json:"jsonrpc"`
		ID      int               `json:"id"`
		Result  []ryn.ProbeResult `json:"result"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &resp); err != nil {
		t.Fatalf("invalid serve stdout JSON-RPC frame: %v\nraw=%s", err, stdout.String())
	}
	if resp.JSONRPC != "2.0" || resp.ID != 1 || len(resp.Result) != 5 {
		t.Fatalf("unexpected serve probe response: %+v", resp)
	}

	// Verify serve without --stdio exits with code 2.
	stdout.Reset()
	stderr.Reset()
	if code := runCLI(context.Background(), []string{"serve"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit code 2 without --stdio, got %d", code)
	}
}

func TestCLIHumanRunUsageAndErrorPaths(t *testing.T) {
	var stdout, stderr bytes.Buffer

	// Human-readable run --fake prints text to stdout and summary with model to stderr.
	code := runCLI(context.Background(), []string{
		"run", "--provider", "codex", "--workdir", t.TempDir(), "--fake", "hello human",
	}, nil, &stdout, &stderr)
	if code != 0 || !strings.Contains(stdout.String(), "fake[codex]: ok") || !strings.Contains(stderr.String(), "model=fake-model") {
		t.Fatalf("unexpected human run output: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}

	// Single-provider probe.
	stdout.Reset()
	stderr.Reset()
	if code := runCLI(context.Background(), []string{"probe", "--fake", "--provider", "pi", "--json"}, nil, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), `"pi"`) {
		t.Fatalf("unexpected single probe: code=%d out=%q", code, stdout.String())
	}

	// Usage / error exit codes.
	for _, args := range [][]string{
		{},
		{"unknown-cmd"},
		{"run"},
		{"run", "--provider", "pi"},
		{"inspect"},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := runCLI(context.Background(), args, nil, &stdout, &stderr); code != 2 {
			t.Fatalf("args %v: expected exit 2, got %d", args, code)
		}
	}

	// Inspect nonexistent file returns 1.
	stdout.Reset()
	stderr.Reset()
	if code := runCLI(context.Background(), []string{"inspect", filepath.Join(t.TempDir(), "missing.jsonl")}, nil, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for missing recording, got %d", code)
	}
}
