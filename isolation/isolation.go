package isolation

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/abcdlsj/ryn"
)

// DefaultAgyAgentName is the default isolated custom agent profile name for agy.
const DefaultAgyAgentName = "ryn"

// DefaultAgyTools is the default lean coding tool allowlist for isolated agy sessions.
var DefaultAgyTools = []string{
	"read_file",
	"write_file",
	"edit_file",
	"run_command",
	"manage_task",
	"search_web",
}

// PreparedIsolation holds the resolved environment variables, extra CLI flags,
// environment keys to strip, and isolated state directory for a subprocess.
type PreparedIsolation struct {
	Provider     ryn.Provider
	Mode         ryn.IsolationMode
	StateDir     string
	Env          map[string]string
	ExtraArgs    []string
	StripEnvKeys []string
}

// Options customizes isolation preparation (all fields are optional).
type Options struct {
	// HostDir overrides the host provider config directory (for tests or custom setups).
	HostDir string
	// AgyAgentName overrides the custom --agent name for isolated agy sessions.
	AgyAgentName string
	// AgyTools overrides the tool allowlist written into the isolated agy agent spec.
	AgyTools []string
	// ContextWindow optionally writes model_context_window and auto-compact limits for codex.
	ContextWindow int
}

// Prepare computes and materializes host isolation for provider according to cfg.
//
// In InheritHost mode, Prepare returns an empty pass-through PreparedIsolation.
// In Isolated mode, Prepare creates a 0700 state directory under cfg.BaseDir,
// syncs only allowlisted auth/model config (never copying entire host directories),
// and returns the exact Env, ExtraArgs, and StripEnvKeys for the provider.
// For ProviderACP, Isolated mode is refused honestly with ErrUnsupportedCapability.
func Prepare(provider ryn.Provider, cfg ryn.IsolationConfig, opts ...Options) (*PreparedIsolation, error) {
	if !provider.Valid() {
		return nil, ryn.NewError(ryn.ErrInvalidConfig, "", "isolation", "provider is required")
	}

	mode := cfg.EffectiveMode()
	switch mode {
	case ryn.IsolationInheritHost:
		return &PreparedIsolation{
			Provider: provider,
			Mode:     ryn.IsolationInheritHost,
		}, nil
	case ryn.IsolationIsolated:
		// Continue below.
	default:
		return nil, ryn.NewError(ryn.ErrInvalidConfig, provider, "isolation", fmt.Sprintf("invalid isolation mode %q", cfg.Mode))
	}

	if provider == ryn.ProviderACP {
		return nil, ryn.NewError(ryn.ErrUnsupportedCapability, provider, "isolation", "generic acp provider does not support host isolation")
	}

	baseDir := strings.TrimSpace(cfg.BaseDir)
	if baseDir == "" {
		return nil, ryn.NewError(ryn.ErrInvalidConfig, provider, "isolation", "isolation base_dir is required when mode is isolated")
	}

	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}

	stateDir := filepath.Join(filepath.Clean(baseDir), string(provider))
	if err := ensurePrivateDir(stateDir); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, provider, "isolation", "failed to create isolated state dir", err)
	}

	switch provider {
	case ryn.ProviderPi:
		return preparePi(stateDir, opt)
	case ryn.ProviderClaude:
		return prepareClaude(stateDir)
	case ryn.ProviderCodex:
		return prepareCodex(stateDir, opt)
	case ryn.ProviderAgy:
		return prepareAgy(stateDir, opt)
	default:
		return nil, ryn.NewError(ryn.ErrUnsupportedCapability, provider, "isolation", fmt.Sprintf("provider %q does not support host isolation", provider))
	}
}

var piAllowedSettingsKeys = []string{
	"defaultProvider",
	"defaultModel",
	"defaultThinkingLevel",
	"transport",
	"compaction",
}

func preparePi(stateDir string, opt Options) (*PreparedIsolation, error) {
	hostDir := resolveHostDir(opt.HostDir, "PI_CODING_AGENT_DIR", ".pi", "agent")
	if hostDir != "" && !sameDir(hostDir, stateDir) {
		for _, name := range []string{"auth.json", "models.json"} {
			if err := syncFileSymlink(filepath.Join(hostDir, name), filepath.Join(stateDir, name)); err != nil {
				return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "sync pi host file "+name, err)
			}
		}
		if err := filterJSONFile(
			filepath.Join(hostDir, "settings.json"),
			filepath.Join(stateDir, "settings.json"),
			piAllowedSettingsKeys,
		); err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "filter pi settings.json", err)
		}
	}

	return &PreparedIsolation{
		Provider: ryn.ProviderPi,
		Mode:     ryn.IsolationIsolated,
		StateDir: stateDir,
		Env: map[string]string{
			"PI_CODING_AGENT_DIR": stateDir,
		},
		ExtraArgs: []string{
			"--no-skills",
			"--no-prompt-templates",
			"--no-themes",
			"--no-context-files",
			"--no-mcp",
		},
	}, nil
}

func prepareClaude(stateDir string) (*PreparedIsolation, error) {
	// Keep CLAUDE_CONFIG_DIR clean of host hooks, skills, plugins, and CLAUDE.md.
	return &PreparedIsolation{
		Provider: ryn.ProviderClaude,
		Mode:     ryn.IsolationIsolated,
		StateDir: stateDir,
		Env: map[string]string{
			"CLAUDE_CONFIG_DIR":               stateDir,
			"CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
			"CLAUDE_CODE_DISABLE_CLAUDE_MDS":  "1",
		},
		ExtraArgs: []string{
			"--setting-sources", "",
			"--strict-mcp-config",
		},
		StripEnvKeys: []string{
			"CLAUDECODE",
			"CLAUDE_CODE_ENTRYPOINT",
		},
	}, nil
}

func prepareCodex(stateDir string, opt Options) (*PreparedIsolation, error) {
	hostDir := resolveHostDir(opt.HostDir, "CODEX_HOME", ".codex")
	if hostDir != "" && !sameDir(hostDir, stateDir) {
		for _, name := range []string{"auth.json", "models_cache.json"} {
			if err := syncFileSymlink(filepath.Join(hostDir, name), filepath.Join(stateDir, name)); err != nil {
				return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderCodex, "isolation", "sync codex host file "+name, err)
			}
		}
		if err := syncCodexConfig(
			filepath.Join(hostDir, "config.toml"),
			filepath.Join(stateDir, "config.toml"),
			opt.ContextWindow,
		); err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderCodex, "isolation", "filter codex config.toml", err)
		}
	} else if opt.ContextWindow > 0 {
		if err := syncCodexConfig("", filepath.Join(stateDir, "config.toml"), opt.ContextWindow); err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderCodex, "isolation", "write codex config.toml", err)
		}
	}

	return &PreparedIsolation{
		Provider: ryn.ProviderCodex,
		Mode:     ryn.IsolationIsolated,
		StateDir: stateDir,
		Env: map[string]string{
			"CODEX_HOME": stateDir,
		},
		StripEnvKeys: []string{
			"CODEX_SANDBOX",
			"CODEX_SANDBOX_NETWORK_DISABLED",
		},
	}, nil
}

var agyAllowedSettingsKeys = []string{
	"model",
	"modelProvider",
	"customModelsConfig",
	"gcp",
	"useG1Credits",
}

func prepareAgy(stateDir string, opt Options) (*PreparedIsolation, error) {
	appDir := filepath.Join(stateDir, "antigravity-cli")
	agentsDir := filepath.Join(stateDir, "config", "agents")
	if err := ensurePrivateDir(appDir); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderAgy, "isolation", "create agy app dir", err)
	}
	if err := ensurePrivateDir(agentsDir); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderAgy, "isolation", "create agy agents dir", err)
	}

	agentName := strings.TrimSpace(opt.AgyAgentName)
	if agentName == "" {
		agentName = DefaultAgyAgentName
	}
	tools := opt.AgyTools
	if len(tools) == 0 {
		tools = DefaultAgyTools
	}
	spec := buildAgyAgentSpec(agentName, tools)
	if err := writeFileAtomic(filepath.Join(agentsDir, agentName+".md"), []byte(spec), 0o600); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderAgy, "isolation", "write agy agent spec", err)
	}

	hostDir := resolveHostDir(opt.HostDir, "GEMINI_DIR", ".gemini")
	if hostDir != "" && !sameDir(hostDir, stateDir) {
		hostAppDir := filepath.Join(hostDir, "antigravity-cli")
		if err := syncFileSymlink(
			filepath.Join(hostAppDir, "antigravity-oauth-token"),
			filepath.Join(appDir, "antigravity-oauth-token"),
		); err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderAgy, "isolation", "sync agy oauth token", err)
		}
		if err := filterJSONFile(
			filepath.Join(hostAppDir, "settings.json"),
			filepath.Join(appDir, "settings.json"),
			agyAllowedSettingsKeys,
		); err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderAgy, "isolation", "filter agy settings.json", err)
		}
	}

	return &PreparedIsolation{
		Provider: ryn.ProviderAgy,
		Mode:     ryn.IsolationIsolated,
		StateDir: stateDir,
		ExtraArgs: []string{
			"--gemini-dir", stateDir,
			"--include-default-customizations=false",
			"--agent", agentName,
			"--disable-telemetry",
		},
	}, nil
}

func buildAgyAgentSpec(name string, tools []string) string {
	var b strings.Builder
	b.WriteString("---\n")
	b.WriteString("name: ")
	b.WriteString(name)
	b.WriteString("\n")
	b.WriteString("description: Isolated ryn agent profile\n")
	b.WriteString("tools:\n")
	for _, tool := range tools {
		t := strings.TrimSpace(tool)
		if t == "" {
			continue
		}
		b.WriteString("  - ")
		b.WriteString(t)
		b.WriteString("\n")
	}
	b.WriteString("mainAgent: true\n")
	b.WriteString("subagent: false\n")
	b.WriteString("---\n")
	return b.String()
}

func ensurePrivateDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return os.Chmod(dir, 0o700)
}

func resolveHostDir(override, envKey string, homeSubPath ...string) string {
	if strings.TrimSpace(override) != "" {
		return filepath.Clean(override)
	}
	if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
		return filepath.Clean(v)
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	parts := append([]string{home}, homeSubPath...)
	return filepath.Join(parts...)
}

func sameDir(a, b string) bool {
	ca, errA := filepath.Abs(a)
	cb, errB := filepath.Abs(b)
	if errA != nil || errB != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	return ca == cb
}

func filterJSONFile(srcPath, dstPath string, allowedKeys []string) error {
	raw, err := os.ReadFile(srcPath)
	if os.IsNotExist(err) {
		return removeIfExists(dstPath)
	}
	if err != nil {
		return err
	}
	var src map[string]any
	if err := json.Unmarshal(raw, &src); err != nil {
		// Malformed host settings should not silently leak into isolated dir.
		return removeIfExists(dstPath)
	}
	filtered := make(map[string]any, len(allowedKeys))
	for _, k := range allowedKeys {
		if v, ok := src[k]; ok {
			filtered[k] = v
		}
	}
	if len(filtered) == 0 {
		return removeIfExists(dstPath)
	}
	out, err := json.MarshalIndent(filtered, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(dstPath, append(out, '\n'), 0o600)
}

func syncFileSymlink(srcPath, dstPath string) error {
	if abs, err := filepath.Abs(srcPath); err == nil {
		srcPath = abs
	}
	info, err := os.Stat(srcPath)
	if err != nil {
		if os.IsNotExist(err) {
			if fi, lerr := os.Lstat(dstPath); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
				return removeIfExists(dstPath)
			}
			return nil
		}
		return err
	}
	if info.IsDir() {
		return nil
	}
	if target, err := os.Readlink(dstPath); err == nil && target == srcPath {
		return nil
	}
	dir := filepath.Dir(dstPath)
	tmpFile, err := os.CreateTemp(dir, ".ryn-link-*")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	_ = os.Remove(tmpPath)

	if err := os.Symlink(srcPath, tmpPath); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".ryn-tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
