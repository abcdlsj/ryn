package proc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	// ErrEmptyCommand indicates that neither CommandPrefix nor DefaultBin was supplied.
	ErrEmptyCommand = errors.New("proc: empty command")
	// ErrWorkDirInvalid indicates that WorkDir is empty, missing, or not a directory.
	ErrWorkDirInvalid = errors.New("proc: invalid workdir")
	// ErrBinaryNotFound indicates that the resolved command binary was not found on PATH.
	ErrBinaryNotFound = errors.New("proc: binary not found")
)

// DefaultStripEnvKeys are polluting environment variables stripped by default
// when spawning Agent CLI subprocesses.
var DefaultStripEnvKeys = []string{
	"CLAUDECODE",
	"CLAUDE_CODE_ENTRYPOINT",
	"CODEX_SANDBOX",
	"CODEX_SANDBOX_NETWORK_DISABLED",
}

// EnvOptions customizes environment sanitization for subprocesses.
type EnvOptions struct {
	// StripKeys lists additional environment variable names to remove.
	StripKeys []string
	// StripPrefixes lists environment variable prefixes to remove.
	StripPrefixes []string
	// KeepDefaultStrip disables removing DefaultStripEnvKeys when true.
	KeepDefaultStrip bool
	// Term sets the TERM value; defaults to "dumb" when empty.
	Term string
}

// Spec describes a subprocess to start with ryn process hygiene.
type Spec struct {
	// CommandPrefix optionally overrides or wraps the executable (e.g. ["ak", "bili-codex"]).
	CommandPrefix []string
	// DefaultBin is used when CommandPrefix is empty (e.g. "codex").
	DefaultBin string
	// Args are appended after CommandPrefix (or DefaultBin).
	Args []string
	// WorkDir is validated to exist as a directory before exec.
	WorkDir string
	// BaseEnv defaults to os.Environ() when nil.
	BaseEnv []string
	// ExtraEnv are applied after sanitization.
	ExtraEnv map[string]string
	// EnvOptions controls environment sanitization.
	EnvOptions EnvOptions
}

// BuildCommand combines CommandPrefix (or DefaultBin) with trailing args.
func BuildCommand(prefix []string, defaultBin string, args ...string) (string, []string, error) {
	cleanedPrefix := make([]string, 0, len(prefix))
	for _, part := range prefix {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			cleanedPrefix = append(cleanedPrefix, trimmed)
		}
	}

	var bin string
	var fullArgs []string
	if len(cleanedPrefix) > 0 {
		bin = cleanedPrefix[0]
		fullArgs = append(fullArgs, cleanedPrefix[1:]...)
		fullArgs = append(fullArgs, args...)
	} else {
		bin = strings.TrimSpace(defaultBin)
		if bin == "" {
			return "", nil, ErrEmptyCommand
		}
		fullArgs = append(fullArgs, args...)
	}
	return bin, fullArgs, nil
}

// ValidateWorkDir verifies that dir is non-empty, exists, and is a directory.
func ValidateWorkDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return fmt.Errorf("%w: workdir is required", ErrWorkDirInvalid)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrWorkDirInvalid, err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrWorkDirInvalid, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %q is not a directory", ErrWorkDirInvalid, abs)
	}
	return nil
}

// SanitizeEnv builds a deterministic, sanitized subprocess environment.
// By default it sets TERM=dumb, strips DefaultStripEnvKeys and opts.StripKeys/StripPrefixes,
// and overlays extra.
func SanitizeEnv(base []string, extra map[string]string, opts EnvOptions) []string {
	if base == nil {
		base = os.Environ()
	}

	stripSet := make(map[string]struct{}, len(DefaultStripEnvKeys)+len(opts.StripKeys))
	if !opts.KeepDefaultStrip {
		for _, k := range DefaultStripEnvKeys {
			stripSet[k] = struct{}{}
		}
	}
	for _, k := range opts.StripKeys {
		if k != "" {
			stripSet[k] = struct{}{}
		}
	}

	envMap := make(map[string]string, len(base)+len(extra)+1)
	for _, entry := range base {
		k, v, ok := strings.Cut(entry, "=")
		if !ok || k == "" {
			continue
		}
		if _, stripped := stripSet[k]; stripped {
			continue
		}
		if hasAnyPrefix(k, opts.StripPrefixes) {
			continue
		}
		envMap[k] = v
	}

	term := opts.Term
	if term == "" {
		term = "dumb"
	}
	envMap["TERM"] = term

	for k, v := range extra {
		if k == "" {
			continue
		}
		envMap[k] = v
	}

	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+envMap[k])
	}
	return out
}

func hasAnyPrefix(s string, prefixes []string) bool {
	for _, p := range prefixes {
		if p != "" && strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

// Process wraps a running subprocess with process-group isolation and clean teardown.
type Process struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr io.ReadCloser
	pgid   int

	waitOnce sync.Once
	waitErr  error
	done     chan struct{}
}

// Start validates Spec, resolves the binary, configures process-group isolation,
// attaches stdio pipes, and starts the subprocess.
func Start(ctx context.Context, spec Spec) (*Process, error) {
	if err := ValidateWorkDir(spec.WorkDir); err != nil {
		return nil, err
	}
	bin, args, err := BuildCommand(spec.CommandPrefix, spec.DefaultBin, spec.Args...)
	if err != nil {
		return nil, err
	}
	resolved, err := exec.LookPath(bin)
	if err != nil {
		return nil, fmt.Errorf("%w: %q: %v", ErrBinaryNotFound, bin, err)
	}

	cmd := exec.CommandContext(ctx, resolved, args...)
	cmd.Dir = spec.WorkDir
	cmd.Env = SanitizeEnv(spec.BaseEnv, spec.ExtraEnv, spec.EnvOptions)
	configureProcessGroup(cmd)
	cmd.WaitDelay = 2 * time.Second
	cmd.Cancel = func() error {
		return signalProcessGroup(processGroupID(cmd), cmd.Process, true)
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("proc: stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("proc: stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("proc: stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("proc: start %q: %w", bin, err)
	}

	p := &Process{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		stderr: stderr,
		pgid:   processGroupID(cmd),
		done:   make(chan struct{}),
	}

	go func() {
		p.waitOnce.Do(func() {
			p.waitErr = p.cmd.Wait()
			close(p.done)
		})
	}()

	return p, nil
}

// PID returns the OS process ID of the child process.
func (p *Process) PID() int {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

// PGID returns the OS process group ID of the child process.
func (p *Process) PGID() int {
	if p == nil {
		return 0
	}
	return p.pgid
}

// Stdin returns the subprocess stdin pipe.
func (p *Process) Stdin() io.WriteCloser { return p.stdin }

// Stdout returns the subprocess stdout pipe.
func (p *Process) Stdout() io.ReadCloser { return p.stdout }

// Stderr returns the subprocess stderr pipe.
func (p *Process) Stderr() io.ReadCloser { return p.stderr }

// Done returns a channel that is closed once the subprocess has exited and been reaped.
func (p *Process) Done() <-chan struct{} { return p.done }

// Wait blocks until the subprocess exits and returns its exit error.
func (p *Process) Wait() error {
	<-p.done
	return p.waitErr
}

// KillGroup terminates the entire subprocess group cleanly: it closes stdin,
// sends SIGTERM to the group, waits up to grace for exit, and escalates to SIGKILL
// on the entire group if still alive.
func (p *Process) KillGroup(grace time.Duration) error {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	if p.stdin != nil {
		_ = p.stdin.Close()
	}

	select {
	case <-p.done:
		return nil
	default:
	}

	_ = signalProcessGroup(p.pgid, p.cmd.Process, false)

	if grace > 0 {
		timer := time.NewTimer(grace)
		select {
		case <-p.done:
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}

	err := signalProcessGroup(p.pgid, p.cmd.Process, true)
	<-p.done
	return err
}
