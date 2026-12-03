package session_test

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/session"
)

func TestMemoryStoreConcurrencyAndImmutability(t *testing.T) {
	store := session.NewMemoryStore()

	if err := store.Put("k1", ryn.SessionRecord{
		ProviderSessionID: "prov-1",
		Fingerprint:       "fp-1",
	}); err != nil {
		t.Fatal(err)
	}

	rec, ok, err := store.Get("k1")
	if err != nil || !ok || rec.ProviderSessionID != "prov-1" {
		t.Fatalf("unexpected Get: rec=%+v ok=%v err=%v", rec, ok, err)
	}
	// Mutating returned pointer must not corrupt stored state.
	rec.ProviderSessionID = "mutated"
	rec2, _, _ := store.Get("k1")
	if rec2.ProviderSessionID != "prov-1" {
		t.Fatalf("stored record mutated externally")
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("key-%d", id%4)
			_ = store.Put(key, ryn.SessionRecord{
				ProviderSessionID: fmt.Sprintf("sid-%d", id),
				Fingerprint:       "fp",
			})
			_, _, _ = store.Get(key)
		}(i)
	}
	wg.Wait()

	if err := store.Delete("k1"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := store.Get("k1"); ok {
		t.Fatalf("expected k1 deleted")
	}
}

func TestFileStoreAtomicPermissionsAndConcurrency(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "sessions.json")
	store, err := session.NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}

	// Missing file returns not-found without error.
	if rec, ok, err := store.Get("missing"); err != nil || ok || rec != nil {
		t.Fatalf("expected missing record, got rec=%+v ok=%v err=%v", rec, ok, err)
	}

	// Concurrent Put/Get/Delete under -race.
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			k := fmt.Sprintf("agent-%d", id)
			if err := store.Put(k, ryn.SessionRecord{
				ProviderSessionID: fmt.Sprintf("thread-%d", id),
				Fingerprint:       fmt.Sprintf("fp-%d", id),
			}); err != nil {
				t.Errorf("Put %s failed: %v", k, err)
			}
			if _, _, err := store.Get(k); err != nil {
				t.Errorf("Get %s failed: %v", k, err)
			}
		}(i)
	}
	wg.Wait()

	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("file perm = %04o, want 0600", perm)
		}
	}

	// Reload from a fresh FileStore instance to verify durability on disk.
	store2, err := session.NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	rec, ok, err := store2.Get("agent-5")
	if err != nil || !ok || rec.ProviderSessionID != "thread-5" || rec.Fingerprint != "fp-5" {
		t.Fatalf("reload mismatch: rec=%+v ok=%v err=%v", rec, ok, err)
	}

	// Delete removes record and persists.
	if err := store2.Delete("agent-5"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store2.Get("agent-5"); err != nil || ok {
		t.Fatalf("expected agent-5 deleted, ok=%v err=%v", ok, err)
	}

	// Corrupt JSON fails explicitly.
	if err := os.WriteFile(path, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store2.Get("agent-1"); err == nil {
		t.Fatalf("expected error on corrupt JSON store")
	}
}

func TestFingerprintSensitivity(t *testing.T) {
	base := session.FingerprintInput{
		Provider:         ryn.ProviderCodex,
		CommandPrefix:    []string{"ak", "bili-codex"},
		Model:            "gpt-5.4",
		Effort:           "high",
		WorkDir:          "/tmp/repo",
		IsolationMode:    ryn.IsolationIsolated,
		SystemPromptHash: session.HashSystemPrompt("You are helpful."),
	}
	fpBase := session.ComputeFingerprint(base)
	if fpBase == "" {
		t.Fatalf("fingerprint must not be empty")
	}

	// Normalization invariance (effort casing, path cleaning, prompt whitespace).
	norm := base
	norm.Effort = " HIGH "
	norm.WorkDir = "/tmp/repo/."
	norm.SystemPromptHash = session.HashSystemPrompt("  You are helpful.\n")
	if got := session.ComputeFingerprint(norm); got != fpBase {
		t.Fatalf("normalized inputs should match base fingerprint: %s != %s", got, fpBase)
	}

	// Changing any single dimension must change the fingerprint.
	variants := []struct {
		name string
		mod  func(*session.FingerprintInput)
	}{
		{"provider", func(i *session.FingerprintInput) { i.Provider = ryn.ProviderClaude }},
		{"command_prefix", func(i *session.FingerprintInput) { i.CommandPrefix = []string{"ak", "other"} }},
		{"model", func(i *session.FingerprintInput) { i.Model = "gpt-5-mini" }},
		{"effort", func(i *session.FingerprintInput) { i.Effort = "low" }},
		{"workdir", func(i *session.FingerprintInput) { i.WorkDir = "/tmp/other" }},
		{"isolation_mode", func(i *session.FingerprintInput) { i.IsolationMode = ryn.IsolationInheritHost }},
		{"system_prompt_hash", func(i *session.FingerprintInput) { i.SystemPromptHash = session.HashSystemPrompt("Different.") }},
	}
	for _, v := range variants {
		cp := base
		v.mod(&cp)
		if got := session.ComputeFingerprint(cp); got == fpBase {
			t.Fatalf("changing %s did not change fingerprint", v.name)
		}
	}

	// FingerprintFromConfig matches ComputeFingerprint.
	cfg := ryn.Config{
		Provider:  ryn.ProviderCodex,
		Command:   []string{"ak", "bili-codex"},
		Model:     "gpt-5.4",
		Effort:    "high",
		WorkDir:   "/tmp/repo",
		Isolation: ryn.Isolated("/tmp/iso"),
	}
	if got := session.FingerprintFromConfig(cfg, "You are helpful."); got != fpBase {
		t.Fatalf("FingerprintFromConfig mismatch: %s != %s", got, fpBase)
	}
}

func TestResolveResumePolicies(t *testing.T) {
	store := session.NewMemoryStore()

	// 1. Missing record under Fallback -> Fresh.
	dec, err := session.ResolveResume(store, ryn.ProviderCodex, "k1", "fp-1", session.ResumeFallback)
	if err != nil || dec.Action != session.ResumeActionFresh {
		t.Fatalf("expected fresh under fallback, got dec=%+v err=%v", dec, err)
	}

	// 2. Missing record under Strict -> ErrResumeFailed.
	_, err = session.ResolveResume(store, ryn.ProviderCodex, "k1", "fp-1", session.ResumeStrict)
	if !ryn.IsCode(err, ryn.ErrResumeFailed) {
		t.Fatalf("expected ErrResumeFailed under strict missing, got %v", err)
	}

	// 3. Save & matching fingerprint -> Use.
	if err := session.Save(store, "k1", "thread-abc", "fp-1"); err != nil {
		t.Fatal(err)
	}
	dec, err = session.ResolveResume(store, ryn.ProviderCodex, "k1", "fp-1", session.ResumeStrict)
	if err != nil || dec.Action != session.ResumeActionUse || dec.ProviderSessionID != "thread-abc" {
		t.Fatalf("expected ResumeActionUse, got dec=%+v err=%v", dec, err)
	}

	// 4. Mismatch under Fallback -> invalidates stale record & Recreate.
	dec, err = session.ResolveResume(store, ryn.ProviderCodex, "k1", "fp-2", session.ResumeFallback)
	if err != nil || dec.Action != session.ResumeActionRecreate || !dec.Invalidated {
		t.Fatalf("expected recreate+invalidated under fallback, got dec=%+v err=%v", dec, err)
	}
	if _, ok, _ := store.Get("k1"); ok {
		t.Fatalf("expected stale record deleted from store on mismatch")
	}

	// 5. Mismatch under Strict -> invalidates stale record & returns ErrResumeFailed.
	if err := session.Save(store, "k1", "thread-old", "fp-2"); err != nil {
		t.Fatal(err)
	}
	dec, err = session.ResolveResume(store, ryn.ProviderCodex, "k1", "fp-3", session.ResumeStrict)
	if !ryn.IsCode(err, ryn.ErrResumeFailed) || !dec.Invalidated {
		t.Fatalf("expected ErrResumeFailed+invalidated under strict mismatch, got dec=%+v err=%v", dec, err)
	}
	if _, ok, _ := store.Get("k1"); ok {
		t.Fatalf("expected stale record deleted from store on strict mismatch")
	}
}
