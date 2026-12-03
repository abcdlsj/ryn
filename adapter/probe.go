package adapter

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/proc"
)

const defaultProbeTimeout = 5 * time.Second

// ProbeBinary resolves a provider CLI (honoring optional commandPrefix) and
// captures its version string without starting a session.
func ProbeBinary(
	ctx context.Context,
	provider ryn.Provider,
	caps ryn.Capabilities,
	defaultBin string,
	versionArgs []string,
	commandPrefix ...string,
) ryn.ProbeResult {
	res := ryn.ProbeResult{
		Provider:     provider,
		Capabilities: caps,
	}

	bin, args, err := proc.BuildCommand(commandPrefix, defaultBin, versionArgs...)
	if err != nil {
		res.Error = ryn.RedactText(err.Error())
		return res
	}

	resolved, err := exec.LookPath(bin)
	if err != nil {
		res.Error = fmt.Sprintf("binary %q not found on PATH", bin)
		return res
	}
	res.Installed = true
	res.ResolvedPath = resolved

	if len(versionArgs) == 0 {
		return res
	}

	probeCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		probeCtx, cancel = context.WithTimeout(ctx, defaultProbeTimeout)
		defer cancel()
	}

	cmd := exec.CommandContext(probeCtx, resolved, args...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		// Binary exists on PATH even if --version fails or times out.
		if line := firstNonEmptyLine(out.String()); line != "" {
			res.Version = ryn.RedactText(line)
		} else {
			res.Error = ryn.RedactText(err.Error())
		}
		return res
	}
	res.Version = ryn.RedactText(firstNonEmptyLine(out.String()))
	return res
}

func firstNonEmptyLine(s string) string {
	for _, line := range strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
