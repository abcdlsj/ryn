package isolation_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/abcdlsj/ryn"
	"github.com/abcdlsj/ryn/isolation"
)

func TestPrepareMCPAndSkillsAcrossProviders(t *testing.T) {
	skillRoot := filepath.Join(t.TempDir(), "my-skill")
	if err := os.MkdirAll(skillRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillRoot, "SKILL.md"), []byte("---\nname: my-skill\n---\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mcpServers := []ryn.MCPServer{
		{Name: "fs", Command: "npx", Args: []string{"-y", "@modelcontextprotocol/server-filesystem"}},
		{Name: "api", URL: "https://example.com/mcp", Headers: map[string]string{"Authorization": "Bearer test"}},
	}

	baseDir := t.TempDir()
	hostDir := t.TempDir()
	isoCfg := ryn.Isolated(baseDir)

	// 1. Claude: --setting-sources user, --strict-mcp-config, --mcp-config <path>, skills symlinked.
	claudePrep, err := isolation.Prepare(ryn.ProviderClaude, isoCfg, isolation.Options{
		HostDir:    hostDir,
		MCPServers: mcpServers,
		SkillDirs:  []string{skillRoot},
	})
	if err != nil {
		t.Fatalf("prepare claude: %v", err)
	}
	if !slices.Contains(claudePrep.ExtraArgs, "user") || !slices.Contains(claudePrep.ExtraArgs, "--mcp-config") {
		t.Errorf("unexpected claude extra args: %v", claudePrep.ExtraArgs)
	}
	assertJSONHasMCPServers(t, filepath.Join(claudePrep.StateDir, "mcp-config.json"), "fs", "api")
	assertSkillSymlink(t, filepath.Join(claudePrep.StateDir, "skills", "my-skill"))

	// 2. Pi: --no-skills and --no-mcp omitted, mcp.json written, skills symlinked.
	piPrep, err := isolation.Prepare(ryn.ProviderPi, isoCfg, isolation.Options{
		HostDir:    hostDir,
		MCPServers: mcpServers,
		SkillDirs:  []string{skillRoot},
	})
	if err != nil {
		t.Fatalf("prepare pi: %v", err)
	}
	if slices.Contains(piPrep.ExtraArgs, "--no-skills") || slices.Contains(piPrep.ExtraArgs, "--no-mcp") {
		t.Errorf("expected pi --no-skills/--no-mcp omitted when configured, got: %v", piPrep.ExtraArgs)
	}
	assertJSONHasMCPServers(t, filepath.Join(piPrep.StateDir, "mcp.json"), "fs", "api")
	assertSkillSymlink(t, filepath.Join(piPrep.StateDir, "skills", "my-skill"))

	// 3. Codex: skills symlinked under CODEX_HOME/skills.
	codexPrep, err := isolation.Prepare(ryn.ProviderCodex, isoCfg, isolation.Options{
		HostDir:   hostDir,
		SkillDirs: []string{skillRoot},
	})
	if err != nil {
		t.Fatalf("prepare codex: %v", err)
	}
	assertSkillSymlink(t, filepath.Join(codexPrep.StateDir, "skills", "my-skill"))

	// 4. Agy: config/mcp_config.json written and config/skills symlinked.
	agyPrep, err := isolation.Prepare(ryn.ProviderAgy, isoCfg, isolation.Options{
		HostDir:    hostDir,
		MCPServers: mcpServers,
		SkillDirs:  []string{skillRoot},
	})
	if err != nil {
		t.Fatalf("prepare agy: %v", err)
	}
	assertJSONHasMCPServers(t, filepath.Join(agyPrep.StateDir, "config", "mcp_config.json"), "fs", "api")
	assertSkillSymlink(t, filepath.Join(agyPrep.StateDir, "config", "skills", "my-skill"))

	// 5. Re-preparing with empty MCP/Skills removes stale files and restores --no-skills/--no-mcp.
	piClean, err := isolation.Prepare(ryn.ProviderPi, isoCfg, isolation.Options{HostDir: hostDir})
	if err != nil {
		t.Fatalf("prepare clean pi: %v", err)
	}
	if !slices.Contains(piClean.ExtraArgs, "--no-skills") || !slices.Contains(piClean.ExtraArgs, "--no-mcp") {
		t.Errorf("expected clean pi to restore --no-skills/--no-mcp, got: %v", piClean.ExtraArgs)
	}
	if _, err := os.Stat(filepath.Join(piClean.StateDir, "mcp.json")); !os.IsNotExist(err) {
		t.Errorf("expected stale pi mcp.json removed")
	}
}

func assertJSONHasMCPServers(t *testing.T, path string, wantNames ...string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var doc struct {
		MCPServers map[string]map[string]any `json:"mcpServers"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	for _, name := range wantNames {
		if _, ok := doc.MCPServers[name]; !ok {
			t.Errorf("%s missing mcp server %q; got %+v", path, name, doc.MCPServers)
		}
	}
}

func assertSkillSymlink(t *testing.T, path string) {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		t.Errorf("expected %s to be a symlink", path)
	}
}
