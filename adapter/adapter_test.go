package adapter_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/adapter"
)

func TestClassifyUpstreamError(t *testing.T) {
	authCases := []string{
		"Not logged in · Please run /login",
		"Missing environment variable: `AICODING_API_KEY`.",
		`402: {"message":"Insufficient Balance","code":"insufficient_balance_error"}`,
		"HTTP 401 Unauthorized",
		"429 Too Many Requests: rate limit exceeded",
		"503 Service Unavailable",
		"dial tcp 127.0.0.1:443: connect: connection refused",
		"Connection error.: other side closed (UND_ERR_SOCKET)",
		"read tcp 10.0.0.1:443: read: ECONNRESET",
		"fetch failed: socket hang up",
		`agent executor error: generating and executing: request failed: Post "https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse": net/http: TLS handshake timeout`,
		`agent executor error: generating and executing: request failed: Post "https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse": EOF`,
		"dial tcp: lookup daily-cloudcode-pa.googleapis.com: no such host",
		"Request timed out.: Connect Timeout Error (attempted address: api.commandcode.ai:443, timeout: 10000ms) (UND_ERR_CONNECT_TIMEOUT)",
		"terminated: Body Timeout Error (UND_ERR_BODY_TIMEOUT)",
		"Connection error.: write EPIPE",
		"gemini-4-neon is currently experiencing high demand, spikes in demand are usually temporary. Please try again later.",
		"unexpected status 403 Forbidden: 个人本周额度已用尽(额度: $2500.00, 已用: $2500.34)",
		"个人本周额度已用尽",
	}
	for _, msg := range authCases {
		if got := adapter.ClassifyUpstreamError(msg); got != ryn.ErrAuthOrUpstream {
			t.Errorf("ClassifyUpstreamError(%q) = %q, want %q", msg, got, ryn.ErrAuthOrUpstream)
		}
	}

	protoCases := []string{
		"",
		"unexpected EOF reading json-rpc response",
		"malformed frame from subprocess",
	}
	for _, msg := range protoCases {
		if got := adapter.ClassifyUpstreamError(msg); got != ryn.ErrProtocolError {
			t.Errorf("ClassifyUpstreamError(%q) = %q, want %q", msg, got, ryn.ErrProtocolError)
		}
	}
}

func TestProbeBinaryAndMustRegister(t *testing.T) {
	caps := ryn.Capabilities{Abort: true}

	// Missing binary.
	res := adapter.ProbeBinary(context.Background(), ryn.ProviderPi, caps, "definitely-missing-ryn-bin-xyz", []string{"--version"})
	if res.Installed || res.Error == "" {
		t.Fatalf("expected missing binary probe result, got %+v", res)
	}

	// Empty binary & prefix.
	emptyRes := adapter.ProbeBinary(context.Background(), ryn.ProviderACP, caps, "", nil)
	if emptyRes.Installed || emptyRes.Error == "" {
		t.Fatalf("expected error for empty binary, got %+v", emptyRes)
	}

	// Working dummy executable script.
	script := filepath.Join(t.TempDir(), "fake-cli.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho 'fake-cli 1.2.3'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	okRes := adapter.ProbeBinary(context.Background(), ryn.ProviderPi, caps, "", []string{"--version"}, script)
	if !okRes.Installed || !strings.Contains(okRes.Version, "1.2.3") || okRes.ResolvedPath == "" {
		t.Fatalf("unexpected working probe result: %+v", okRes)
	}

	// MustRegister panics on nil factory.
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected MustRegister(nil) to panic")
		}
	}()
	adapter.MustRegister(nil)
}

func TestCompactContextPrefersCallerDeadline(t *testing.T) {
	ctx, cancel := adapter.CompactContext(context.Background(), time.Minute)
	defer cancel()
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > time.Minute {
		t.Fatalf("default deadline = %v %v", dl, ok)
	}
	parent, pcancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer pcancel()
	ctx2, cancel2 := adapter.CompactContext(parent, time.Minute)
	defer cancel2()
	if dl, _ := ctx2.Deadline(); time.Until(dl) < 9*time.Minute {
		t.Fatalf("caller deadline should win, got %v", time.Until(dl))
	}
}
