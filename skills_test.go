package ryn_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/abcdlsj/ryn"
)

func TestDiscoverSkills(t *testing.T) {
	root := t.TempDir()

	// Parent dir with two skills.
	parent := filepath.Join(root, "skills")
	s1 := filepath.Join(parent, "code-review")
	s2 := filepath.Join(parent, "deploy")
	if err := os.MkdirAll(s1, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(s2, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s1, "SKILL.md"), []byte("---\nname: code-review\ndescription: >\n  Review pull requests\n  for bugs.\n---\n# Body\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s2, "SKILL.md"), []byte("# No frontmatter\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Standalone skill directory.
	solo := filepath.Join(root, "solo-skill")
	if err := os.MkdirAll(solo, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(solo, "SKILL.md"), []byte("---\nname: solo\ndescription: \"One-off skill\"\n---\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	got, err := ryn.DiscoverSkills([]string{parent, solo, filepath.Join(solo, "SKILL.md"), filepath.Join(root, "missing")}, "configured")
	if err != nil {
		t.Fatalf("DiscoverSkills error: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 deduplicated skills, got %d: %+v", len(got), got)
	}
	if got[0].Name != "code-review" || got[0].Description != "Review pull requests for bugs." {
		t.Errorf("unexpected skill[0]: %+v", got[0])
	}
	if got[1].Name != "deploy" || got[1].Description != "" {
		t.Errorf("unexpected skill[1]: %+v", got[1])
	}
	if got[2].Name != "solo" || got[2].Description != "One-off skill" {
		t.Errorf("unexpected skill[2]: %+v", got[2])
	}
}

func TestValidateConfigAndCapabilitiesMCPAndSkills(t *testing.T) {
	wd := t.TempDir()
	disabled := false

	// Disabled invalid server is ignored.
	cfg := ryn.Config{
		Provider: ryn.ProviderCodex,
		WorkDir:  wd,
		MCPServers: []ryn.MCPServer{
			{Name: "disabled-one", Enabled: &disabled},
			{Name: "github", Command: "npx", Args: []string{"-y", "@modelcontextprotocol/server-github"}},
			{Name: "remote", URL: "http://127.0.0.1:8080/mcp"},
		},
		SkillDirs: []string{wd},
	}
	if err := ryn.ValidateConfig(cfg); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}

	// Duplicate enabled MCP server name fails.
	dupCfg := cfg
	dupCfg.MCPServers = append(dupCfg.MCPServers, ryn.MCPServer{Name: "github", Command: "echo"})
	if err := ryn.ValidateConfig(dupCfg); ryn.CodeOf(err) != ryn.ErrInvalidConfig {
		t.Fatalf("expected ErrInvalidConfig for duplicate MCP server, got: %v", err)
	}

	// Missing command for stdio fails.
	badStdio := ryn.Config{
		Provider:   ryn.ProviderCodex,
		WorkDir:    wd,
		MCPServers: []ryn.MCPServer{{Name: "broken"}},
	}
	if err := ryn.ValidateConfig(badStdio); ryn.CodeOf(err) != ryn.ErrInvalidConfig {
		t.Fatalf("expected ErrInvalidConfig for missing command, got: %v", err)
	}

	// Refuse-on-Open: adapter without MCP / Skills support refuses.
	limitedCaps := ryn.Capabilities{Isolation: true}
	if err := ryn.ValidateCapabilities(cfg, limitedCaps); ryn.CodeOf(err) != ryn.ErrUnsupportedCapability {
		t.Fatalf("expected ErrUnsupportedCapability for MCP, got: %v", err)
	}
	mcpOnlyCaps := ryn.Capabilities{
		Isolation:     true,
		MCPTransports: []ryn.MCPTransport{ryn.MCPTransportStdio, ryn.MCPTransportHTTP},
		Skills:        false,
	}
	if err := ryn.ValidateCapabilities(cfg, mcpOnlyCaps); ryn.CodeOf(err) != ryn.ErrUnsupportedCapability {
		t.Fatalf("expected ErrUnsupportedCapability for Skills, got: %v", err)
	}
	fullCaps := ryn.Capabilities{
		Isolation:     true,
		MCPTransports: []ryn.MCPTransport{ryn.MCPTransportStdio, ryn.MCPTransportHTTP},
		Skills:        true,
	}
	if err := ryn.ValidateCapabilities(cfg, fullCaps); err != nil {
		t.Fatalf("expected fullCaps to accept cfg, got: %v", err)
	}
	withTools := cfg
	withTools.DisallowedTools = []string{"CronCreate"}
	if err := ryn.ValidateCapabilities(withTools, fullCaps); ryn.CodeOf(err) != ryn.ErrUnsupportedCapability {
		t.Fatalf("expected ErrUnsupportedCapability for DisallowedTools, got: %v", err)
	}
	fullCaps.DisallowedTools = true
	if err := ryn.ValidateCapabilities(withTools, fullCaps); err != nil {
		t.Fatalf("expected DisallowedTools capability to accept cfg, got: %v", err)
	}
}
