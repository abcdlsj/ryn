package proc_test

import (
	"bufio"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/abcdlsj/ryn/proc"
)

func TestBuildCommand(t *testing.T) {
	bin, args, err := proc.BuildCommand([]string{"ak", "bili-codex"}, "codex", "app-server", "--stdio")
	if err != nil {
		t.Fatal(err)
	}
	if bin != "ak" || strings.Join(args, " ") != "bili-codex app-server --stdio" {
		t.Fatalf("unexpected command: bin=%q args=%v", bin, args)
	}

	bin, args, err = proc.BuildCommand(nil, "pi", "--mode", "rpc")
	if err != nil {
		t.Fatal(err)
	}
	if bin != "pi" || strings.Join(args, " ") != "--mode rpc" {
		t.Fatalf("unexpected default command: bin=%q args=%v", bin, args)
	}

	if _, _, err := proc.BuildCommand(nil, ""); !errors.Is(err, proc.ErrEmptyCommand) {
		t.Fatalf("expected ErrEmptyCommand, got %v", err)
	}
}

func TestValidateWorkDir(t *testing.T) {
	dir := t.TempDir()
	if err := proc.ValidateWorkDir(dir); err != nil {
		t.Fatalf("expected valid workdir, got %v", err)
	}

	f := filepath.Join(dir, "file.txt")
	if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", filepath.Join(dir, "missing"), f} {
		if err := proc.ValidateWorkDir(bad); !errors.Is(err, proc.ErrWorkDirInvalid) {
			t.Fatalf("dir=%q: expected ErrWorkDirInvalid, got %v", bad, err)
		}
	}
}

func TestSanitizeEnv(t *testing.T) {
	base := []string{
		"PATH=/usr/bin",
		"TERM=xterm-256color",
		"CLAUDECODE=1",
		"CODEX_SANDBOX=seatbelt",
		"CUSTOM_DROP=yes",
		"NOISE_FOO=bar",
	}
	got := proc.SanitizeEnv(base, map[string]string{"RYN_TEST": "ok"}, proc.EnvOptions{
		StripKeys:     []string{"CUSTOM_DROP"},
		StripPrefixes: []string{"NOISE_"},
	})

	envMap := make(map[string]string, len(got))
	for _, kv := range got {
		k, v, _ := strings.Cut(kv, "=")
		envMap[k] = v
	}

	if envMap["TERM"] != "dumb" {
		t.Fatalf("expected TERM=dumb, got %q", envMap["TERM"])
	}
	if envMap["RYN_TEST"] != "ok" {
		t.Fatalf("expected RYN_TEST=ok, got %q", envMap["RYN_TEST"])
	}
	for _, stripped := range []string{"CLAUDECODE", "CODEX_SANDBOX", "CUSTOM_DROP", "NOISE_FOO"} {
		if _, exists := envMap[stripped]; exists {
			t.Fatalf("expected %s to be stripped", stripped)
		}
	}
}

func TestStartAndKillProcessGroup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix process group test")
	}

	dir := t.TempDir()

	// Missing binary returns ErrBinaryNotFound.
	_, err := proc.Start(context.Background(), proc.Spec{
		DefaultBin: "ryn-nonexistent-binary-xyz-12345",
		WorkDir:    dir,
	})
	if !errors.Is(err, proc.ErrBinaryNotFound) {
		t.Fatalf("expected ErrBinaryNotFound, got %v", err)
	}

	// Spawn a shell that starts a grandchild sleep process, prints its PID, and waits.
	p, err := proc.Start(context.Background(), proc.Spec{
		DefaultBin: "sh",
		Args:       []string{"-c", "sleep 30 & echo $!; wait"},
		WorkDir:    dir,
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	if p.PID() <= 0 || p.PGID() != p.PID() {
		t.Fatalf("expected child to lead its own process group: pid=%d pgid=%d", p.PID(), p.PGID())
	}

	line, err := bufio.NewReader(p.Stdout()).ReadString('\n')
	if err != nil {
		_ = p.KillGroup(100 * time.Millisecond)
		t.Fatalf("failed reading grandchild pid: %v", err)
	}
	grandchildPID, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil || grandchildPID <= 0 {
		_ = p.KillGroup(100 * time.Millisecond)
		t.Fatalf("invalid grandchild pid %q: %v", line, err)
	}

	// Kill entire process group and verify both child and grandchild exit cleanly.
	if err := p.KillGroup(200 * time.Millisecond); err != nil {
		t.Fatalf("KillGroup failed: %v", err)
	}

	// Give OS a tiny window to finalize grandchild reaping.
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(grandchildPID, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("grandchild pid %d still alive after KillGroup", grandchildPID)
}

func TestContextCancelKillsProcessGroup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix process group test")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p, err := proc.Start(ctx, proc.Spec{
		DefaultBin: "sh",
		Args:       []string{"-c", "sleep 30 & echo $!; wait"},
		WorkDir:    t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	line, err := bufio.NewReader(p.Stdout()).ReadString('\n')
	if err != nil {
		cancel()
		t.Fatalf("failed reading grandchild pid: %v", err)
	}
	grandchildPID, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil || grandchildPID <= 0 {
		cancel()
		t.Fatalf("invalid grandchild pid %q: %v", line, err)
	}

	// Cancel context and verify both child and grandchild exit via cmd.Cancel.
	cancel()
	_ = p.Wait()

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(grandchildPID, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("grandchild pid %d still alive after context cancel", grandchildPID)
}
