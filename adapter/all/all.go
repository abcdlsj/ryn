// Package all registers all built-in ryn provider adapters (pi, claude, codex,
// agy, and generic acp) via blank import.
package all

import (
	_ "github.com/abcdlsj/ryn/adapter/acp"
	_ "github.com/abcdlsj/ryn/adapter/agy"
	_ "github.com/abcdlsj/ryn/adapter/claude"
	_ "github.com/abcdlsj/ryn/adapter/codex"
	_ "github.com/abcdlsj/ryn/adapter/pi"
)
