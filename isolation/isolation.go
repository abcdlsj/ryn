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
	// PiPackages optionally overrides the npm: plugin packages loaded by isolated pi sessions.
	// When empty, npm: packages from host settings.json are inherited so host default provider
	// plugins continue to resolve.
	PiPackages []string
	// ContextWindow optionally writes context window overrides for codex (config.toml) and pi (models.json).
	ContextWindow int
	// MCPServers optionally writes an explicit allowlist of MCP servers into the isolated runtime directory.
	MCPServers []ryn.MCPServer
	// SkillDirs optionally symlinks explicit skill directories into the isolated runtime directory.
	SkillDirs []string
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
		return prepareClaude(stateDir, opt)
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
		if err := syncFileSymlink(filepath.Join(hostDir, "auth.json"), filepath.Join(stateDir, "auth.json")); err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "sync pi host file auth.json", err)
		}
		if err := syncPiModels(hostDir, stateDir, opt.ContextWindow); err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "sync pi host file models.json", err)
		}
		packages, err := resolvePiPackages(filepath.Join(hostDir, "settings.json"), opt.PiPackages)
		if err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "resolve pi packages", err)
		}
		npmDst := filepath.Join(stateDir, "npm")
		if len(packages) > 0 {
			if err := syncDirSymlink(filepath.Join(hostDir, "npm"), npmDst); err != nil {
				return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "sync pi npm dir", err)
			}
		} else if fi, lerr := os.Lstat(npmDst); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
			if err := removeIfExists(npmDst); err != nil {
				return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "clean pi npm symlink", err)
			}
		}
		if err := syncPiSettings(
			filepath.Join(hostDir, "settings.json"),
			filepath.Join(stateDir, "settings.json"),
			packages,
		); err != nil {
			return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "filter pi settings.json", err)
		}
	}

	if err := syncSkillSymlinks(filepath.Join(stateDir, "skills"), opt.SkillDirs); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "sync pi skills", err)
	}
	if err := writeStandardMCPConfig(filepath.Join(stateDir, "mcp.json"), opt.MCPServers); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderPi, "isolation", "write pi mcp.json", err)
	}

	extraArgs := []string{
		"--no-prompt-templates",
		"--no-themes",
		"--no-context-files",
	}
	if len(opt.SkillDirs) == 0 {
		extraArgs = append(extraArgs, "--no-skills")
	}
	if len(ryn.EnabledMCPServers(opt.MCPServers)) == 0 {
		extraArgs = append(extraArgs, "--no-mcp")
	}

	return &PreparedIsolation{
		Provider: ryn.ProviderPi,
		Mode:     ryn.IsolationIsolated,
		StateDir: stateDir,
		Env: map[string]string{
			"PI_CODING_AGENT_DIR": stateDir,
		},
		ExtraArgs: extraArgs,
	}, nil
}

func resolvePiPackages(hostSettings string, explicit []string) ([]string, error) {
	if len(explicit) > 0 {
		var out []string
		for _, p := range explicit {
			if strings.HasPrefix(p, "npm:") && len(p) > len("npm:") {
				out = append(out, p)
			}
		}
		return out, nil
	}
	raw, err := os.ReadFile(hostSettings)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var src struct {
		Packages []any `json:"packages"`
	}
	if json.Unmarshal(raw, &src) != nil {
		return nil, nil
	}
	var out []string
	for _, p := range src.Packages {
		if s, ok := p.(string); ok && strings.HasPrefix(s, "npm:") && len(s) > len("npm:") {
			out = append(out, s)
		}
	}
	return out, nil
}

func syncPiSettings(srcPath, dstPath string, packages []string) error {
	filtered := make(map[string]any, len(piAllowedSettingsKeys)+1)
	raw, err := os.ReadFile(srcPath)
	switch {
	case err == nil:
		var src map[string]any
		if json.Unmarshal(raw, &src) == nil {
			for _, k := range piAllowedSettingsKeys {
				if v, ok := src[k]; ok {
					filtered[k] = v
				}
			}
		}
	case os.IsNotExist(err):
	default:
		return err
	}
	if len(packages) > 0 {
		filtered["packages"] = packages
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

func syncPiModels(hostDir, stateDir string, contextWindow int) error {
	src, dst := filepath.Join(hostDir, "models.json"), filepath.Join(stateDir, "models.json")
	if contextWindow <= 0 {
		if fi, err := os.Lstat(dst); err == nil && fi.Mode()&os.ModeSymlink == 0 {
			if err := removeIfExists(dst); err != nil {
				return err
			}
		}
		return syncFileSymlink(src, dst)
	}
	var settings struct {
		DefaultProvider string `json:"defaultProvider"`
		DefaultModel    string `json:"defaultModel"`
	}
	if raw, err := os.ReadFile(filepath.Join(hostDir, "settings.json")); err == nil {
		_ = json.Unmarshal(raw, &settings)
	}
	if settings.DefaultProvider == "" || settings.DefaultModel == "" {
		return syncFileSymlink(src, dst)
	}
	doc := map[string]any{}
	if raw, err := os.ReadFile(src); err == nil {
		_ = json.Unmarshal(raw, &doc)
	} else if !os.IsNotExist(err) {
		return err
	}
	providers, _ := doc["providers"].(map[string]any)
	if providers == nil {
		providers = map[string]any{}
		doc["providers"] = providers
	}
	prov, _ := providers[settings.DefaultProvider].(map[string]any)
	if prov == nil {
		prov = map[string]any{}
		providers[settings.DefaultProvider] = prov
	}
	inline := false
	if models, ok := prov["models"].([]any); ok {
		for _, m := range models {
			if entry, ok := m.(map[string]any); ok && entry["id"] == settings.DefaultModel {
				entry["contextWindow"] = contextWindow
				inline = true
			}
		}
	}
	if !inline {
		overrides, _ := prov["modelOverrides"].(map[string]any)
		if overrides == nil {
			overrides = map[string]any{}
			prov["modelOverrides"] = overrides
		}
		entry, _ := overrides[settings.DefaultModel].(map[string]any)
		if entry == nil {
			entry = map[string]any{}
			overrides[settings.DefaultModel] = entry
		}
		entry["contextWindow"] = contextWindow
	}
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := removeIfExists(dst); err != nil {
		return err
	}
	return writeFileAtomic(dst, append(out, '\n'), 0o600)
}

func prepareClaude(stateDir string, opt Options) (*PreparedIsolation, error) {
	// Keep CLAUDE_CONFIG_DIR clean of host hooks, plugins, and CLAUDE.md.
	if err := syncSkillSymlinks(filepath.Join(stateDir, "skills"), opt.SkillDirs); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderClaude, "isolation", "sync claude skills", err)
	}
	mcpPath := filepath.Join(stateDir, "mcp-config.json")
	if err := writeStandardMCPConfig(mcpPath, opt.MCPServers); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderClaude, "isolation", "write claude mcp-config.json", err)
	}

	settingSources := ""
	if len(opt.SkillDirs) > 0 {
		// stateDir is isolated and only contains our allowlisted skills/, no host settings/hooks/CLAUDE.md.
		settingSources = "user"
	}
	extraArgs := []string{
		"--setting-sources", settingSources,
		"--strict-mcp-config",
	}
	if len(ryn.EnabledMCPServers(opt.MCPServers)) > 0 {
		extraArgs = append(extraArgs, "--mcp-config", mcpPath)
	}

	return &PreparedIsolation{
		Provider: ryn.ProviderClaude,
		Mode:     ryn.IsolationIsolated,
		StateDir: stateDir,
		Env: map[string]string{
			"CLAUDE_CONFIG_DIR":               stateDir,
			"CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
			"CLAUDE_CODE_DISABLE_CLAUDE_MDS":  "1",
		},
		ExtraArgs: extraArgs,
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

	if err := syncSkillSymlinks(filepath.Join(stateDir, "skills"), opt.SkillDirs); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderCodex, "isolation", "sync codex skills", err)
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

	if err := syncSkillSymlinks(filepath.Join(stateDir, "config", "skills"), opt.SkillDirs); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderAgy, "isolation", "sync agy skills", err)
	}
	if err := writeStandardMCPConfig(filepath.Join(stateDir, "config", "mcp_config.json"), opt.MCPServers); err != nil {
		return nil, ryn.WrapError(ryn.ErrInvalidConfig, ryn.ProviderAgy, "isolation", "write agy mcp_config.json", err)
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

func syncDirSymlink(srcPath, dstPath string) error {
	if abs, err := filepath.Abs(srcPath); err == nil {
		srcPath = abs
	}
	info, err := os.Stat(srcPath)
	if err != nil || !info.IsDir() {
		return nil
	}
	if target, err := os.Readlink(dstPath); err == nil && target == srcPath {
		return nil
	}
	if err := removeIfExists(dstPath); err != nil {
		return err
	}
	dir := filepath.Dir(dstPath)
	tmpFile, err := os.CreateTemp(dir, ".ryn-dirlink-*")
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
