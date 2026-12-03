package ryn_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/abcdlsj/ryn"
	_ "github.com/abcdlsj/ryn/adapter/all"
)

// TestLiveSmokeCLIs runs opt-in real-CLI smoke tests when RYN_LIVE_TESTS=1 is set.
// Default `go test -race ./...` skips this test immediately to stay 100% offline.
func TestLiveSmokeCLIs(t *testing.T) {
	if os.Getenv("RYN_LIVE_TESTS") != "1" {
		t.Skip("skipping live CLI smoke tests (set RYN_LIVE_TESTS=1 to enable)")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	probes := ryn.ProbeAll(ctx)
	installed := make(map[ryn.Provider]bool)
	for _, p := range probes {
		t.Logf("probe %-6s installed=%v version=%q", p.Provider, p.Installed, p.Version)
		installed[p.Provider] = p.Installed
	}

	if installed[ryn.ProviderPi] {
		t.Run("pi_isolated", func(t *testing.T) {
			sess, err := ryn.Open(ctx, ryn.Config{
				Provider:  ryn.ProviderPi,
				WorkDir:   t.TempDir(),
				Isolation: ryn.Isolated(t.TempDir()),
			})
			if err != nil {
				t.Fatalf("open pi: %v", err)
			}
			defer sess.GracefulClose(ctx)

			res, err := sess.RunTurn(ctx, ryn.Turn{Prompt: "Reply with only the word PONG."})
			if err != nil {
				t.Fatalf("pi RunTurn: %v", err)
			}
			if !strings.Contains(strings.ToUpper(res.Text), "PONG") {
				t.Fatalf("unexpected pi response: %q", res.Text)
			}
			if res.Model == "" {
				t.Fatalf("expected pi resolved model to be non-empty")
			}
			t.Logf("pi resolved model=%q usage=%+v", res.Model, res.Usage)
		})
	}

	if installed[ryn.ProviderAgy] {
		t.Run("agy_isolated", func(t *testing.T) {
			sess, err := ryn.Open(ctx, ryn.Config{
				Provider:  ryn.ProviderAgy,
				WorkDir:   t.TempDir(),
				Isolation: ryn.Isolated(t.TempDir()),
			})
			if err != nil {
				t.Fatalf("open agy: %v", err)
			}
			defer sess.GracefulClose(ctx)

			res, err := sess.RunTurn(ctx, ryn.Turn{Prompt: "Reply with only the word PONG."})
			if err != nil {
				t.Fatalf("agy RunTurn: %v", err)
			}
			if !strings.Contains(strings.ToUpper(res.Text), "PONG") {
				t.Fatalf("unexpected agy response: %q", res.Text)
			}
			if res.Model == "" {
				t.Fatalf("expected agy resolved model to be non-empty")
			}
			t.Logf("agy resolved model=%q usage=%+v", res.Model, res.Usage)
		})
	}
}
