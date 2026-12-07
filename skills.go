package ryn

import (
	"bufio"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// DiscoverSkills scans each path in dirs for SKILL.md skill definitions.
// Each entry may be:
//   - a SKILL.md file directly,
//   - a single skill directory containing SKILL.md, or
//   - a parent directory containing child skill directories (<child>/SKILL.md).
func DiscoverSkills(dirs []string, source string) ([]SkillInfo, error) {
	seen := make(map[string]struct{})
	var out []SkillInfo

	addSkill := func(skillMDPath string) {
		abs, err := filepath.Abs(skillMDPath)
		if err != nil {
			abs = filepath.Clean(skillMDPath)
		}
		if _, dup := seen[abs]; dup {
			return
		}
		seen[abs] = struct{}{}
		name, desc := parseSkillFrontmatter(abs)
		if name == "" {
			name = filepath.Base(filepath.Dir(abs))
		}
		out = append(out, SkillInfo{
			Name:        name,
			Description: desc,
			Path:        filepath.Dir(abs),
			Source:      source,
		})
	}

	for _, rawDir := range dirs {
		p := strings.TrimSpace(rawDir)
		if p == "" {
			continue
		}
		info, err := os.Stat(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		if !info.IsDir() {
			if strings.EqualFold(filepath.Base(p), "SKILL.md") {
				addSkill(p)
			}
			continue
		}

		// Case 1: directory itself is a skill (contains SKILL.md).
		direct := filepath.Join(p, "SKILL.md")
		if fi, err := os.Stat(direct); err == nil && !fi.IsDir() {
			addSkill(direct)
			continue
		}

		// Case 2: parent directory containing <child>/SKILL.md subdirectories.
		entries, err := os.ReadDir(p)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			childPath := filepath.Join(p, entry.Name())
			childInfo, err := os.Stat(childPath)
			if err != nil || !childInfo.IsDir() {
				continue
			}
			candidate := filepath.Join(childPath, "SKILL.md")
			if fi, err := os.Stat(candidate); err == nil && !fi.IsDir() {
				addSkill(candidate)
			}
		}
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Path < out[j].Path
	})
	return out, nil
}

func parseSkillFrontmatter(path string) (name, description string) {
	f, err := os.Open(path)
	if err != nil {
		return "", ""
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	if !scanner.Scan() || strings.TrimSpace(scanner.Text()) != "---" {
		return "", ""
	}

	var currentKey string
	var descLines []string
	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)
		if trimmed == "---" {
			break
		}
		// Continuation line for folded/block scalar description.
		if currentKey == "description" && (strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t")) {
			if trimmed != "" {
				descLines = append(descLines, trimmed)
			}
			continue
		}
		currentKey = ""
		idx := strings.IndexByte(line, ':')
		if idx <= 0 {
			continue
		}
		k := strings.TrimSpace(line[:idx])
		v := strings.TrimSpace(line[idx+1:])
		v = strings.Trim(v, `"'`)
		switch k {
		case "name":
			if v != "" {
				name = v
			}
		case "description":
			currentKey = "description"
			if v != "" && v != "|" && v != ">" && v != "|-" && v != ">-" {
				descLines = append(descLines, v)
			}
		}
	}
	if len(descLines) > 0 {
		description = strings.Join(descLines, " ")
	}
	return name, description
}
