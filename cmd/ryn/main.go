// Command ryn is the unified diagnostic and stdio RPC CLI for the ryn SDK.
//
// Subcommands:
//
//	ryn probe   [--json] [--provider <p>] [--cmd "<prefix>"] [--fake]
//	ryn run     --provider <pi|claude|codex|agy|acp> [flags] <prompt>
//	ryn inspect [--json] <recording.jsonl>
//	ryn serve   --stdio [--fake]
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/abcdlsj/ryn"
	_ "github.com/abcdlsj/ryn/adapter/all"
	"github.com/abcdlsj/ryn/recorder"
	"github.com/abcdlsj/ryn/server"
	ryntest "github.com/abcdlsj/ryn/testing"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(runCLI(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func runCLI(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	switch args[0] {
	case "probe":
		return runProbe(ctx, args[1:], stdout, stderr)
	case "run":
		return runTurnCmd(ctx, args[1:], stdout, stderr)
	case "inspect":
		return runInspect(ctx, args[1:], stdout, stderr)
	case "serve":
		return runServe(ctx, args[1:], stdin, stdout, stderr)
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "ryn: unknown subcommand %q\n\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `Usage: ryn <command> [flags]

Commands:
  probe    Discover installed Agent CLIs and their capabilities
  run      Execute a turn against a provider CLI
  inspect  Inspect a Flight Recorder .jsonl file offline
  serve    Start the newline-delimited JSON-RPC 2.0 stdio server`)
}

// --- probe ---

func runProbe(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "output JSON array of ProbeResult")
	provider := fs.String("provider", "", "probe a single provider (pi|claude|codex|agy|acp)")
	cmdPrefix := fs.String("cmd", "", "optional command wrapper prefix (e.g. 'ak bili-codex')")
	fake := fs.Bool("fake", false, "use built-in Scripted Fake Runtime")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	var results []ryn.ProbeResult
	prefix := strings.Fields(strings.TrimSpace(*cmdPrefix))
	if *fake {
		if p := strings.TrimSpace(*provider); p != "" {
			results = []ryn.ProbeResult{server.NewDefaultFakeAdapter(ryn.Provider(p)).Probe(ctx, prefix...)}
		} else {
			for _, p := range ryn.KnownProviders() {
				results = append(results, server.NewDefaultFakeAdapter(p).Probe(ctx))
			}
		}
	} else {
		if p := strings.TrimSpace(*provider); p != "" {
			results = []ryn.ProbeResult{ryn.Probe(ctx, ryn.Provider(p), prefix...)}
		} else {
			results = ryn.ProbeAll(ctx)
		}
	}

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(results); err != nil {
			_, _ = fmt.Fprintf(stderr, "ryn probe: encode json: %v\n", err)
			return 1
		}
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "PROVIDER\tINSTALLED\tVERSION\tCAPABILITIES\tPATH / ERROR")
	for _, r := range results {
		status := "no"
		if r.Installed {
			status = "yes"
		}
		ver := r.Version
		if ver == "" {
			ver = "-"
		}
		detail := r.ResolvedPath
		if detail == "" && r.Error != "" {
			detail = ryn.RedactText(r.Error)
		}
		if detail == "" {
			detail = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", r.Provider, status, ver, formatCaps(r.Capabilities), detail)
	}
	_ = tw.Flush()
	return 0
}

func formatCaps(c ryn.Capabilities) string {
	var parts []string
	if c.SystemPromptMode != "" {
		parts = append(parts, "sys="+string(c.SystemPromptMode))
	}
	if c.Resume {
		parts = append(parts, "resume")
	}
	if c.Steer {
		parts = append(parts, "steer")
	}
	if c.Abort {
		parts = append(parts, "abort")
	}
	if c.Compact {
		parts = append(parts, "compact")
	}
	if c.TokenUsage {
		parts = append(parts, "usage")
	}
	if c.Isolation {
		parts = append(parts, "isolation")
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, ",")
}

// --- run ---

func runTurnCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	provider := fs.String("provider", "", "provider name (pi|claude|codex|agy|acp)")
	cmdPrefix := fs.String("cmd", "", "optional command wrapper prefix (e.g. 'ak bili-codex')")
	model := fs.String("model", "", "model identifier")
	effort := fs.String("effort", "", "reasoning effort (low|medium|high|xhigh)")
	workDir := fs.String("workdir", "", "working directory (defaults to cwd)")
	systemPrompt := fs.String("system", "", "system prompt")
	isolateDir := fs.String("isolate", "", "optional isolated state directory")
	recordPath := fs.String("record", "", "optional Flight Recorder .jsonl output path")
	redactPayloads := fs.Bool("redact-payloads", false, "redact payload bodies in Flight Recorder output")
	asJSON := fs.Bool("json", false, "output NDJSON Event stream to stdout")
	fake := fs.Bool("fake", false, "use built-in Scripted Fake Runtime")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if strings.TrimSpace(*provider) == "" {
		_, _ = fmt.Fprintln(stderr, "ryn run: --provider is required")
		return 2
	}
	prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if prompt == "" {
		_, _ = fmt.Fprintln(stderr, "ryn run: <prompt> is required")
		return 2
	}

	wd := strings.TrimSpace(*workDir)
	if wd == "" {
		var err error
		wd, err = os.Getwd()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "ryn run: getwd: %v\n", err)
			return 1
		}
	}

	cfg := ryn.Config{
		Provider: ryn.Provider(strings.TrimSpace(*provider)),
		Command:  strings.Fields(strings.TrimSpace(*cmdPrefix)),
		WorkDir:  wd,
		Model:    strings.TrimSpace(*model),
		Effort:   strings.TrimSpace(*effort),
	}
	if dir := strings.TrimSpace(*isolateDir); dir != "" {
		cfg.Isolation = ryn.Isolated(dir)
	}

	var rec *recorder.Writer
	if rp := strings.TrimSpace(*recordPath); rp != "" {
		w, err := recorder.OpenFile(rp, recorder.Options{
			RedactPayloads: *redactPayloads,
			Header: &recorder.Header{
				Provider: cfg.Provider,
				Model:    cfg.Model,
			},
		})
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "ryn run: open recorder: %s\n", ryn.RedactText(err.Error()))
			return 1
		}
		rec = w
		cfg.Recorder = w
		defer func() { _ = rec.Close() }()
	}

	var (
		sess ryn.Session
		err  error
	)
	if *fake {
		if err = ryn.ValidateConfig(cfg); err == nil {
			fa := server.NewDefaultFakeAdapter(cfg.Provider)
			if err = ryn.ValidateCapabilities(cfg, fa.Capabilities()); err == nil {
				sess, err = fa.Open(ctx, cfg)
			}
		}
	} else {
		sess, err = ryn.Open(ctx, cfg)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ryn run: %s\n", ryn.RedactText(err.Error()))
		return 1
	}
	defer func() {
		gCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = sess.GracefulClose(gCtx)
	}()

	var wroteText bool
	enc := json.NewEncoder(stdout)
	res, runErr := sess.RunTurn(ctx, ryn.Turn{
		SystemPrompt: *systemPrompt,
		Prompt:       prompt,
		OnEvent: func(ev ryn.Event) {
			if *asJSON {
				_ = enc.Encode(ev)
				return
			}
			if ev.Type == ryn.EventTextDelta && ev.Text != "" {
				wroteText = true
				_, _ = io.WriteString(stdout, ev.Text)
			}
		},
	})

	if !*asJSON {
		if wroteText {
			_, _ = io.WriteString(stdout, "\n")
		}
		if res != nil {
			_, _ = fmt.Fprintf(stderr, "[ryn] provider=%s model=%s turn=%s stop=%s duration=%dms ttft=%dms tools=%d tokens=in:%d/out:%d\n",
				res.Provider, nonEmpty(res.Model, "-"), res.TurnID, res.StopReason,
				res.Metrics.DurationMs, res.Metrics.TTFTMs, res.Metrics.ToolCalls,
				res.Usage.InputTokens, res.Usage.OutputTokens)
		}
	}
	if runErr != nil {
		_, _ = fmt.Fprintf(stderr, "ryn run: %s\n", ryn.RedactText(runErr.Error()))
		return 1
	}
	return 0
}

// --- inspect ---

type inspectError struct {
	TurnID    string        `json:"turn_id,omitempty"`
	ErrorCode ryn.ErrorCode `json:"error_code,omitempty"`
	Message   string        `json:"message"`
}

type inspectSummary struct {
	Path           string                     `json:"path"`
	SessionID      string                     `json:"session_id,omitempty"`
	Provider       ryn.Provider               `json:"provider,omitempty"`
	Model          string                     `json:"model,omitempty"`
	RecordedAt     *time.Time                 `json:"recorded_at,omitempty"`
	RedactPayloads bool                       `json:"redact_payloads,omitempty"`
	FrameCount     int                        `json:"frame_count"`
	FramesByDir    map[string]int             `json:"frames_by_dir,omitempty"`
	EventCount     int                        `json:"event_count"`
	EventsByType   map[string]int             `json:"events_by_type,omitempty"`
	TurnCount      int                        `json:"turn_count"`
	Turns          []ryn.TurnMetrics          `json:"turns,omitempty"`
	Metrics        ryn.SessionMetrics         `json:"metrics"`
	ToolStats      map[string]ryn.ToolMetrics `json:"tool_stats,omitempty"`
	Errors         []inspectError             `json:"errors,omitempty"`
}

func runInspect(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "output structured JSON summary")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		_, _ = fmt.Fprintln(stderr, "ryn inspect: usage: ryn inspect [--json] <recording.jsonl>")
		return 2
	}
	path := fs.Arg(0)

	replayRes, err := ryntest.ReplayFile(ctx, path, ryntest.ReplayOptions{})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ryn inspect: %s\n", ryn.RedactText(err.Error()))
		return 1
	}

	summary := inspectSummary{
		Path:         path,
		SessionID:    replayRes.Metrics.SessionID,
		Provider:     replayRes.Metrics.Provider,
		FrameCount:   len(replayRes.Frames),
		FramesByDir:  make(map[string]int),
		EventCount:   len(replayRes.Events),
		EventsByType: make(map[string]int),
		TurnCount:    len(replayRes.Turns),
		Metrics:      replayRes.Metrics,
		ToolStats:    replayRes.Metrics.ToolStats,
	}
	if replayRes.Header != nil {
		if replayRes.Header.SessionID != "" {
			summary.SessionID = replayRes.Header.SessionID
		}
		if replayRes.Header.Provider != "" {
			summary.Provider = replayRes.Header.Provider
		}
		summary.Model = replayRes.Header.Model
		summary.RedactPayloads = replayRes.Header.RedactPayloads
		if !replayRes.Header.RecordedAt.IsZero() {
			ts := replayRes.Header.RecordedAt
			summary.RecordedAt = &ts
		}
	}
	for _, f := range replayRes.Frames {
		summary.FramesByDir[string(f.Direction)]++
	}
	for _, ev := range replayRes.Events {
		summary.EventsByType[string(ev.Type)]++
		if ev.Type == ryn.EventError || (ev.Type == ryn.EventTurnCompleted && ev.ErrorCode != "") {
			msg := ryn.RedactText(ev.Message)
			if msg == "" && ev.ErrorCode != "" {
				msg = string(ev.ErrorCode)
			}
			summary.Errors = append(summary.Errors, inspectError{
				TurnID:    ev.TurnID,
				ErrorCode: ev.ErrorCode,
				Message:   msg,
			})
		}
	}
	for _, tr := range replayRes.Turns {
		summary.Turns = append(summary.Turns, tr.Metrics)
		if summary.Model == "" && tr.Model != "" {
			summary.Model = tr.Model
		}
	}

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(summary); err != nil {
			_, _ = fmt.Fprintf(stderr, "ryn inspect: encode json: %v\n", err)
			return 1
		}
		return 0
	}

	_, _ = fmt.Fprintf(stdout, "Recording: %s\n", summary.Path)
	_, _ = fmt.Fprintf(stdout, "Session:   id=%s provider=%s model=%s redact_payloads=%v\n",
		nonEmpty(summary.SessionID, "-"),
		nonEmpty(string(summary.Provider), "-"),
		nonEmpty(summary.Model, "-"),
		summary.RedactPayloads)
	_, _ = fmt.Fprintf(stdout, "Counts:    turns=%d events=%d frames=%d (in=%d out=%d stderr=%d)\n",
		summary.TurnCount, summary.EventCount, summary.FrameCount,
		summary.FramesByDir[string(ryn.FrameIn)],
		summary.FramesByDir[string(ryn.FrameOut)],
		summary.FramesByDir[string(ryn.FrameStderr)])
	_, _ = fmt.Fprintf(stdout, "Metrics:   duration=%dms avg_ttft=%dms tools=%d (errors=%d) tokens=in:%d/cached:%d/out:%d\n",
		summary.Metrics.TotalDurationMs,
		summary.Metrics.AvgTTFTMs,
		summary.Metrics.ToolCalls,
		summary.Metrics.ToolErrors,
		summary.Metrics.TotalUsage.InputTokens,
		summary.Metrics.TotalUsage.CachedInputTokens,
		summary.Metrics.TotalUsage.OutputTokens)

	if len(summary.EventsByType) > 0 {
		keys := make([]string, 0, len(summary.EventsByType))
		for k := range summary.EventsByType {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var parts []string
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%d", k, summary.EventsByType[k]))
		}
		_, _ = fmt.Fprintf(stdout, "Events:    %s\n", strings.Join(parts, " "))
	}

	if len(summary.ToolStats) > 0 {
		_, _ = fmt.Fprintln(stdout, "\nTool Latency:")
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "TOOL\tCALLS\tERRORS\tAVG_MS\tMIN_MS\tMAX_MS")
		names := make([]string, 0, len(summary.ToolStats))
		for name := range summary.ToolStats {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			st := summary.ToolStats[name]
			_, _ = fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%d\n",
				name, st.Calls, st.Errors, st.AvgDurationMs(), st.MinDurationMs, st.MaxDurationMs)
		}
		_ = tw.Flush()
	}

	if len(summary.Errors) > 0 {
		_, _ = fmt.Fprintln(stdout, "\nErrors:")
		for _, e := range summary.Errors {
			_, _ = fmt.Fprintf(stdout, "  - turn=%s code=%s msg=%s\n",
				nonEmpty(e.TurnID, "-"), nonEmpty(string(e.ErrorCode), "-"), e.Message)
		}
	}
	return 0
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}

// --- serve ---

func runServe(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	stdio := fs.Bool("stdio", false, "serve JSON-RPC 2.0 over stdin/stdout")
	fake := fs.Bool("fake", false, "mount Scripted Fake Runtime for all providers")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if !*stdio {
		_, _ = fmt.Fprintln(stderr, "ryn serve: --stdio is required")
		return 2
	}

	srv := server.New(server.Options{
		In:     stdin,
		Out:    stdout,
		ErrOut: stderr,
		Fake:   *fake,
	})
	if err := srv.Serve(ctx); err != nil {
		_, _ = fmt.Fprintf(stderr, "ryn serve: %s\n", ryn.RedactText(err.Error()))
		return 1
	}
	return 0
}
