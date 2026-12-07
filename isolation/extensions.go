package isolation

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/abcdlsj/ryn"
)

// syncSkillSymlinks materializes only the allowlisted skills under dstSkillsDir
// using symlinks to each discovered skill directory (<dstSkillsDir>/<name> -> <absSkillDir>).
// When skillDirs is empty, any stale dstSkillsDir is removed.
func syncSkillSymlinks(dstSkillsDir string, skillDirs []string) error {
	if err := os.RemoveAll(dstSkillsDir); err != nil && !os.IsNotExist(err) {
		return err
	}
	if len(skillDirs) == 0 {
		return nil
	}

	skills, err := ryn.DiscoverSkills(skillDirs, "configured")
	if err != nil {
		return err
	}
	if len(skills) == 0 {
		return nil
	}
	if err := ensurePrivateDir(dstSkillsDir); err != nil {
		return err
	}

	usedNames := make(map[string]int, len(skills))
	for _, sk := range skills {
		srcDir := sk.Path
		if abs, err := filepath.Abs(srcDir); err == nil {
			srcDir = abs
		}
		base := sanitizeSkillDirName(filepath.Base(srcDir))
		if base == "" {
			base = sanitizeSkillDirName(sk.Name)
		}
		if base == "" {
			base = "skill"
		}
		linkName := base
		if n := usedNames[base]; n > 0 {
			linkName = fmt.Sprintf("%s-%d", base, n+1)
		}
		usedNames[base]++

		if err := os.Symlink(srcDir, filepath.Join(dstSkillsDir, linkName)); err != nil {
			return err
		}
	}
	return nil
}

func sanitizeSkillDirName(name string) string {
	name = strings.TrimSpace(name)
	name = strings.ReplaceAll(name, string(filepath.Separator), "-")
	name = strings.ReplaceAll(name, "/", "-")
	if name == "." || name == ".." {
		return ""
	}
	return name
}

// writeStandardMCPConfig writes a standard {"mcpServers": {...}} JSON config file
// atomically with 0600 permissions, or removes dstPath when no enabled servers exist.
func writeStandardMCPConfig(dstPath string, servers []ryn.MCPServer) error {
	enabled := ryn.EnabledMCPServers(servers)
	if len(enabled) == 0 {
		return removeIfExists(dstPath)
	}
	if err := ensurePrivateDir(filepath.Dir(dstPath)); err != nil {
		return err
	}
	mcpMap := make(map[string]any, len(enabled))
	for _, srv := range enabled {
		name := strings.TrimSpace(srv.Name)
		if name == "" {
			continue
		}
		entry := make(map[string]any)
		switch srv.EffectiveTransport() {
		case ryn.MCPTransportHTTP:
			entry["type"] = "http"
			entry["url"] = strings.TrimSpace(srv.URL)
			if len(srv.Headers) > 0 {
				entry["headers"] = srv.Headers
			}
		default:
			entry["command"] = strings.TrimSpace(srv.Command)
			if len(srv.Args) > 0 {
				entry["args"] = srv.Args
			}
			if len(srv.Env) > 0 {
				entry["env"] = srv.Env
			}
			if strings.TrimSpace(srv.Cwd) != "" {
				entry["cwd"] = strings.TrimSpace(srv.Cwd)
			}
		}
		mcpMap[name] = entry
	}
	if len(mcpMap) == 0 {
		return removeIfExists(dstPath)
	}
	doc := map[string]any{"mcpServers": mcpMap}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(dstPath, append(raw, '\n'), 0o600)
}
