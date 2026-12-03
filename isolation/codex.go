package isolation

import (
	"fmt"
	"os"
	"slices"
	"strings"
)

const codexAutoCompactRatio = 0.75

var codexWindowKeys = []string{
	"model_context_window",
	"model_auto_compact_token_limit",
}

var codexAllowedTopKeys = map[string]bool{
	"model":                          true,
	"model_provider":                 true,
	"model_reasoning_effort":         true,
	"model_reasoning_summary":        true,
	"model_verbosity":                true,
	"cli_auth_credentials_store":     true,
	"chatgpt_base_url":               true,
	"profile":                        true,
	"model_catalog_json":             true,
	"model_context_window":           true,
	"model_auto_compact_token_limit": true,
}

func syncCodexConfig(srcPath, dstPath string, contextWindow int) error {
	var raw []byte
	if srcPath != "" {
		var err error
		raw, err = os.ReadFile(srcPath)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	filtered := FilterCodexConfigTOML(string(raw))
	if contextWindow > 0 {
		filtered = withCodexContextWindow(filtered, contextWindow)
	}
	if strings.TrimSpace(filtered) == "" {
		return removeIfExists(dstPath)
	}
	return writeFileAtomic(dstPath, []byte(filtered), 0o600)
}

// FilterCodexConfigTOML keeps only allowlisted top-level keys and
// [model_providers.*] / [profiles.*] tables so host MCP servers, hooks,
// plugins, and project rules are never inherited into isolated sessions.
func FilterCodexConfigTOML(content string) string {
	lines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")
	var out []string
	section := ""
	keepSection := false

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if header, ok := parseTOMLTableHeader(trimmed); ok {
			section = header
			keepSection = isAllowedCodexSection(section)
			if keepSection {
				if len(out) > 0 && out[len(out)-1] != "" {
					out = append(out, "")
				}
				out = append(out, line)
			}
			continue
		}
		if section == "" {
			if key, ok := parseTOMLKey(trimmed); ok && codexAllowedTopKeys[key] {
				out = append(out, line)
			}
			continue
		}
		if keepSection {
			out = append(out, line)
		}
	}
	for len(out) > 0 && strings.TrimSpace(out[len(out)-1]) == "" {
		out = out[:len(out)-1]
	}
	if len(out) == 0 {
		return ""
	}
	return strings.Join(out, "\n") + "\n"
}

func withCodexContextWindow(content string, contextWindow int) string {
	var kept []string
	for _, line := range strings.Split(content, "\n") {
		if key, ok := parseTOMLKey(strings.TrimSpace(line)); ok && slices.Contains(codexWindowKeys, key) {
			continue
		}
		kept = append(kept, line)
	}
	limit := int(float64(contextWindow) * codexAutoCompactRatio)
	if limit <= 0 {
		limit = contextWindow
	}
	head := fmt.Sprintf("model_context_window = %d\nmodel_auto_compact_token_limit = %d\n", contextWindow, limit)
	rest := strings.TrimLeft(strings.Join(kept, "\n"), "\n")
	if rest == "" {
		return head
	}
	return head + rest
}

func parseTOMLTableHeader(trimmed string) (string, bool) {
	if !strings.HasPrefix(trimmed, "[") {
		return "", false
	}
	s := strings.TrimSpace(stripTOMLComment(trimmed))
	if strings.HasPrefix(s, "[[") && strings.HasSuffix(s, "]]") {
		return strings.TrimSpace(s[2 : len(s)-2]), true
	}
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		return strings.TrimSpace(s[1 : len(s)-1]), true
	}
	return "", false
}

func stripTOMLComment(line string) string {
	inSingle, inDouble, escaped := false, false, false
	for i := 0; i < len(line); i++ {
		c := line[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble && c == '\\' {
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == '#' && !inSingle && !inDouble {
			return line[:i]
		}
	}
	return line
}

func isAllowedCodexSection(section string) bool {
	root := section
	if idx := strings.IndexByte(section, '.'); idx >= 0 {
		root = section[:idx]
	}
	root = strings.Trim(strings.TrimSpace(root), `"'`)
	return root == "model_providers" || root == "profiles"
}

func parseTOMLKey(trimmed string) (string, bool) {
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return "", false
	}
	eq := strings.IndexByte(trimmed, '=')
	if eq <= 0 {
		return "", false
	}
	key := strings.TrimSpace(trimmed[:eq])
	key = strings.Trim(key, `"'`)
	return key, key != ""
}
