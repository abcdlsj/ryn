package adapter_test

import (
	"context"
	"testing"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/adapter"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func TestIsolatedRegistry(t *testing.T) {
	reg := adapter.NewRegistry()
	workDir := t.TempDir()

	caps := ryntest.DefaultFakeCapabilities()
	caps.Effort = false
	fake := ryntest.NewFakeAdapter(ryntest.FakeConfig{
		Provider:     ryn.ProviderACP,
		Capabilities: &caps,
		Turns: []ryntest.ScriptedTurn{
			{Text: "hello from acp"},
		},
	})

	if err := reg.Register(fake); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	gotCaps, ok := reg.Capabilities(ryn.ProviderACP)
	if !ok || gotCaps.Effort {
		t.Fatalf("unexpected capabilities lookup: ok=%v caps=%+v", ok, gotCaps)
	}

	// Refuse-on-open for unsupported effort.
	if _, err := reg.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderACP,
		WorkDir:  workDir,
		Effort:   "high",
	}); !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
		t.Fatalf("expected ErrUnsupportedCapability, got %v", err)
	}

	// Valid open works.
	sess, err := reg.Open(context.Background(), ryn.Config{
		Provider: ryn.ProviderACP,
		WorkDir:  workDir,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer sess.Close()

	res, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "ping"})
	if err != nil || res.Text != "hello from acp" {
		t.Fatalf("unexpected turn result: res=%+v err=%v", res, err)
	}

	// ProbeAll includes all known providers.
	probes := reg.ProbeAll(context.Background())
	if len(probes) != len(ryn.KnownProviders()) {
		t.Fatalf("expected %d probes, got %d", len(ryn.KnownProviders()), len(probes))
	}
}

func TestDefaultRegistrySyncsWithRootRyn(t *testing.T) {
	p := ryn.Provider("sync-test-provider")
	fake := ryntest.NewFakeAdapter(ryntest.FakeConfig{
		Provider: p,
		Turns:    []ryntest.ScriptedTurn{{Text: "synced"}},
	})

	adapter.MustRegister(fake)
	t.Cleanup(func() { adapter.Unregister(p) })

	if _, ok := ryn.LookupAdapter(p); !ok {
		t.Fatalf("expected adapter registered via adapter.MustRegister to be visible in ryn.LookupAdapter")
	}

	sess, err := ryn.Open(context.Background(), ryn.Config{
		Provider: p,
		WorkDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("ryn.Open failed: %v", err)
	}
	defer sess.Close()

	res, err := sess.RunTurn(context.Background(), ryn.Turn{Prompt: "hi"})
	if err != nil || res.Text != "synced" {
		t.Fatalf("unexpected result: res=%+v err=%v", res, err)
	}

	// Bidirectional check: registering directly via ryn.RegisterAdapter is visible in adapter.Default().
	p2 := ryn.Provider("root-first-provider")
	fake2 := ryntest.NewFakeAdapter(ryntest.FakeConfig{
		Provider: p2,
		Turns:    []ryntest.ScriptedTurn{{Text: "from-root"}},
	})
	if err := ryn.RegisterAdapter(fake2); err != nil {
		t.Fatalf("ryn.RegisterAdapter failed: %v", err)
	}
	t.Cleanup(func() { ryn.UnregisterAdapter(p2) })

	if _, ok := adapter.Lookup(p2); !ok {
		t.Fatalf("expected adapter registered via ryn.RegisterAdapter to be visible in adapter.Lookup")
	}
	if _, ok := adapter.Capabilities(p2); !ok {
		t.Fatalf("expected capabilities visible in adapter.Capabilities")
	}
	found := false
	for _, got := range adapter.Providers() {
		if got == p2 {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected %q in adapter.Providers()", p2)
	}
	sess2, err := adapter.Open(context.Background(), ryn.Config{
		Provider: p2,
		WorkDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("adapter.Open failed: %v", err)
	}
	defer sess2.Close()
	res2, err := sess2.RunTurn(context.Background(), ryn.Turn{Prompt: "hi"})
	if err != nil || res2.Text != "from-root" {
		t.Fatalf("unexpected result from adapter.Open: res=%+v err=%v", res2, err)
	}
}
