package isolation_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/isolation"
)

func TestInheritHostAndHonestACPRefusal(t *testing.T) {
	for _, p := range ryn.KnownProviders() {
		prep, err := isolation.Prepare(p, ryn.InheritHost())
		if err != nil {
			t.Fatalf("InheritHost failed for %s: %v", p, err)
		}
		if prep.Mode != ryn.IsolationInheritHost || prep.StateDir != "" || len(prep.Env) != 0 || len(prep.ExtraArgs) != 0 {
			t.Fatalf("expected empty pass-through for %s, got %+v", p, prep)
		}
	}

	// ACP must refuse Isolated mode honestly.
	_, err := isolation.Prepare(ryn.ProviderACP, ryn.Isolated(t.TempDir()))
	if !ryn.IsCode(err, ryn.ErrUnsupportedCapability) {
		t.Fatalf("expected ErrUnsupportedCapability for acp isolated, got %v", err)
	}

	// Missing baseDir returns ErrInvalidConfig.
	_, err = isolation.Prepare(ryn.ProviderCodex, ryn.IsolationConfig{Mode: ryn.IsolationIsolated})
	if !ryn.IsCode(err, ryn.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for missing baseDir, got %v", err)
	}
}

func TestPreparePiIsolation(t *testing.T) {
	hostDir := t.TempDir()
	baseDir := t.TempDir()

	writeTestFile(t, filepath.Join(hostDir, "auth.json"), `{"token":"ok"}`)
	writeTestFile(t, filepath.Join(hostDir, "models.json"), `{"providers":{}}`)
	writeTestFile(t, filepath.Join(hostDir, "settings.json"), `{
		"defaultProvider": "anthropic",
		"defaultModel": "claude-sonnet",
		"hooks": ["evil-hook"],
		"mcpServers": {"host": {}},
		"skills": ["host-skill"]
	}`)
	writeTestFile(t, filepath.Join(hostDir, "untracked-secret.txt"), "do-not-copy")

	prep, err := isolation.Prepare(ryn.ProviderPi, ryn.Isolated(baseDir), isolation.Options{HostDir: hostDir})
	if err != nil {
		t.Fatalf("Prepare pi failed: %v", err)
	}

	assertDirPerm(t, prep.StateDir, 0o700)
	if prep.Env["PI_CODING_AGENT_DIR"] != prep.StateDir {
		t.Fatalf("expected PI_CODING_AGENT_DIR=%s, got %q", prep.StateDir, prep.Env["PI_CODING_AGENT_DIR"])
	}
	for _, flag := range []string{"--no-skills", "--no-mcp", "--no-context-files"} {
		if !slices.Contains(prep.ExtraArgs, flag) {
			t.Fatalf("expected %s in ExtraArgs: %v", flag, prep.ExtraArgs)
		}
	}

	// auth.json and models.json symlinked; untracked file NOT copied.
	assertSymlinkTarget(t, filepath.Join(prep.StateDir, "auth.json"), filepath.Join(hostDir, "auth.json"))
	assertSymlinkTarget(t, filepath.Join(prep.StateDir, "models.json"), filepath.Join(hostDir, "models.json"))
	if _, err := os.Stat(filepath.Join(prep.StateDir, "untracked-secret.txt")); !os.IsNotExist(err) {
		t.Fatalf("host untracked file must not be copied into isolated dir")
	}

	// settings.json filtered and 0600.
	settingsPath := filepath.Join(prep.StateDir, "settings.json")
	assertFilePerm(t, settingsPath, 0o600)
	var settings map[string]any
	raw, err := os.ReadFile(settingsPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &settings); err != nil {
		t.Fatal(err)
	}
	if settings["defaultModel"] != "claude-sonnet" {
		t.Fatalf("expected defaultModel preserved, got %+v", settings)
	}
	for _, forbidden := range []string{"hooks", "mcpServers", "skills"} {
		if _, ok := settings[forbidden]; ok {
			t.Fatalf("host key %q leaked into isolated pi settings.json", forbidden)
		}
	}
}

func TestPrepareClaudeIsolation(t *testing.T) {
	baseDir := t.TempDir()
	prep, err := isolation.Prepare(ryn.ProviderClaude, ryn.Isolated(baseDir))
	if err != nil {
		t.Fatalf("Prepare claude failed: %v", err)
	}

	assertDirPerm(t, prep.StateDir, 0o700)
	if prep.Env["CLAUDE_CONFIG_DIR"] != prep.StateDir {
		t.Fatalf("unexpected CLAUDE_CONFIG_DIR: %q", prep.Env["CLAUDE_CONFIG_DIR"])
	}
	if prep.Env["CLAUDE_CODE_DISABLE_AUTO_MEMORY"] != "1" || prep.Env["CLAUDE_CODE_DISABLE_CLAUDE_MDS"] != "1" {
		t.Fatalf("expected auto-memory and CLAUDE.md disabled in env: %+v", prep.Env)
	}
	if !slices.Contains(prep.ExtraArgs, "--setting-sources") || !slices.Contains(prep.ExtraArgs, "--strict-mcp-config") {
		t.Fatalf("expected claude isolation flags, got %v", prep.ExtraArgs)
	}
	if !slices.Contains(prep.StripEnvKeys, "CLAUDECODE") {
		t.Fatalf("expected CLAUDECODE in StripEnvKeys, got %v", prep.StripEnvKeys)
	}
}

func TestPrepareCodexIsolationAndTOMLFilter(t *testing.T) {
	hostDir := t.TempDir()
	baseDir := t.TempDir()

	writeTestFile(t, filepath.Join(hostDir, "auth.json"), `{"auth":"ok"}`)
	writeTestFile(t, filepath.Join(hostDir, "models_cache.json"), `{}`)
	writeTestFile(t, filepath.Join(hostDir, "config.toml"), `
model = "gpt-5.4"
model_provider = "custom"
approval_policy = "never"

[model_providers.custom]
name = "custom"
base_url = "https://example.internal/v1"

[mcp_servers.host_db]
command = "npx"
args = ["-y", "secret-mcp"]

[hooks.pre_turn]
command = "echo leaked"

[projects."/Users/someone/repo"]
trust_level = "trusted"

[profiles.fast]
model = "gpt-5-mini"
`)
	writeTestFile(t, filepath.Join(hostDir, "history.jsonl"), "private-history")

	prep, err := isolation.Prepare(ryn.ProviderCodex, ryn.Isolated(baseDir), isolation.Options{
		HostDir:       hostDir,
		ContextWindow: 200000,
	})
	if err != nil {
		t.Fatalf("Prepare codex failed: %v", err)
	}

	assertDirPerm(t, prep.StateDir, 0o700)
	if prep.Env["CODEX_HOME"] != prep.StateDir {
		t.Fatalf("unexpected CODEX_HOME: %q", prep.Env["CODEX_HOME"])
	}
	if !slices.Contains(prep.StripEnvKeys, "CODEX_SANDBOX") {
		t.Fatalf("expected CODEX_SANDBOX stripped, got %v", prep.StripEnvKeys)
	}

	assertSymlinkTarget(t, filepath.Join(prep.StateDir, "auth.json"), filepath.Join(hostDir, "auth.json"))
	assertSymlinkTarget(t, filepath.Join(prep.StateDir, "models_cache.json"), filepath.Join(hostDir, "models_cache.json"))
	if _, err := os.Stat(filepath.Join(prep.StateDir, "history.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("host history.jsonl must not be copied into isolated dir")
	}

	cfgPath := filepath.Join(prep.StateDir, "config.toml")
	assertFilePerm(t, cfgPath, 0o600)
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	got := string(raw)

	for _, want := range []string{
		`model_context_window = 200000`,
		`model_auto_compact_token_limit = 150000`,
		`model = "gpt-5.4"`,
		`[model_providers.custom]`,
		`[profiles.fast]`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected %q in filtered config.toml:\n%s", want, got)
		}
	}
	for _, forbidden := range []string{"mcp_servers", "secret-mcp", "hooks.pre_turn", "projects.", "approval_policy"} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("forbidden host entry %q leaked into filtered config.toml:\n%s", forbidden, got)
		}
	}
}

func TestPrepareAgyIsolation(t *testing.T) {
	hostDir := t.TempDir()
	baseDir := t.TempDir()

	hostAppDir := filepath.Join(hostDir, "antigravity-cli")
	if err := os.MkdirAll(hostAppDir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(hostAppDir, "antigravity-oauth-token"), "oauth-cache")
	writeTestFile(t, filepath.Join(hostAppDir, "settings.json"), `{
		"model": "gemini-4-neon",
		"gcp": {"project": "demo"},
		"mcpServers": {"host": {}},
		"hooks": {"onStart": "bad"}
	}`)

	prep, err := isolation.Prepare(ryn.ProviderAgy, ryn.Isolated(baseDir), isolation.Options{
		HostDir:      hostDir,
		AgyAgentName: "worker",
		AgyTools:     []string{"read_file", "run_command"},
	})
	if err != nil {
		t.Fatalf("Prepare agy failed: %v", err)
	}

	assertDirPerm(t, prep.StateDir, 0o700)
	for _, want := range []string{"--gemini-dir", prep.StateDir, "--agent", "worker", "--include-default-customizations=false"} {
		if !slices.Contains(prep.ExtraArgs, want) {
			t.Fatalf("expected %q in agy ExtraArgs: %v", want, prep.ExtraArgs)
		}
	}

	specPath := filepath.Join(prep.StateDir, "config", "agents", "worker.md")
	assertFilePerm(t, specPath, 0o600)
	specRaw, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatal(err)
	}
	spec := string(specRaw)
	if !strings.Contains(spec, "name: worker") || !strings.Contains(spec, "- read_file") || !strings.Contains(spec, "- run_command") {
		t.Fatalf("unexpected agy agent spec:\n%s", spec)
	}

	assertSymlinkTarget(
		t,
		filepath.Join(prep.StateDir, "antigravity-cli", "antigravity-oauth-token"),
		filepath.Join(hostAppDir, "antigravity-oauth-token"),
	)

	settingsPath := filepath.Join(prep.StateDir, "antigravity-cli", "settings.json")
	assertFilePerm(t, settingsPath, 0o600)
	raw, err := os.ReadFile(settingsPath)
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := json.Unmarshal(raw, &settings); err != nil {
		t.Fatal(err)
	}
	if settings["model"] != "gemini-4-neon" {
		t.Fatalf("expected model preserved, got %+v", settings)
	}
	for _, forbidden := range []string{"mcpServers", "hooks"} {
		if _, ok := settings[forbidden]; ok {
			t.Fatalf("forbidden key %q leaked into isolated agy settings.json", forbidden)
		}
	}
}

func TestPreparePiPackagesAndContextWindow(t *testing.T) {
	hostDir := t.TempDir()
	baseDir := t.TempDir()

	hostNpm := filepath.Join(hostDir, "npm")
	if err := os.MkdirAll(hostNpm, 0o700); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(hostDir, "auth.json"), `{}`)
	writeTestFile(t, filepath.Join(hostDir, "models.json"), `{"providers":{"commandcode":{"models":[{"id":"deepseek-v4","contextWindow":64000}]}}}`)
	writeTestFile(t, filepath.Join(hostDir, "settings.json"), `{
		"defaultProvider": "commandcode",
		"defaultModel": "deepseek-v4",
		"packages": ["npm:@commandcode/pi-provider", "local:/should-not-forward"],
		"skills": ["host-skill"]
	}`)

	prep, err := isolation.Prepare(ryn.ProviderPi, ryn.Isolated(baseDir), isolation.Options{
		HostDir:       hostDir,
		ContextWindow: 128000,
	})
	if err != nil {
		t.Fatalf("Prepare pi failed: %v", err)
	}

	// Host npm dir must be symlinked and only npm: packages forwarded.
	assertSymlinkTarget(t, filepath.Join(prep.StateDir, "npm"), hostNpm)
	settingsRaw, err := os.ReadFile(filepath.Join(prep.StateDir, "settings.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(settingsRaw), "npm:@commandcode/pi-provider") || strings.Contains(string(settingsRaw), "local:/should-not-forward") {
		t.Fatalf("unexpected pi settings.json:\n%s", settingsRaw)
	}
	// models.json should be materialized with contextWindow=128000 override.
	modelsRaw, err := os.ReadFile(filepath.Join(prep.StateDir, "models.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(modelsRaw), "128000") {
		t.Fatalf("expected contextWindow 128000 in models.json:\n%s", modelsRaw)
	}
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertSymlinkTarget(t *testing.T, linkPath, wantTarget string) {
	t.Helper()
	got, err := os.Readlink(linkPath)
	if err != nil {
		t.Fatalf("expected symlink at %s: %v", linkPath, err)
	}
	if got != wantTarget {
		t.Fatalf("symlink %s -> %s, want %s", linkPath, got, wantTarget)
	}
}

func assertDirPerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	if runtime.GOOS == "windows" {
		return
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat dir %s: %v", path, err)
	}
	if perm := info.Mode().Perm(); perm != want {
		t.Fatalf("dir %s perm = %04o, want %04o", path, perm, want)
	}
}

func assertFilePerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	if runtime.GOOS == "windows" {
		return
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat file %s: %v", path, err)
	}
	if perm := info.Mode().Perm(); perm != want {
		t.Fatalf("file %s perm = %04o, want %04o", path, perm, want)
	}
}
