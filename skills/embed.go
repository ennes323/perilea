package skills

import "embed"

// PerileaFS embeds the canonical perilea agent skill directory.
//
//go:embed perilea
var PerileaFS embed.FS
