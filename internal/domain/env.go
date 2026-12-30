package domain

import (
	"fmt"
	"slices"
	"strings"
)

// IsAgentEnvVar reports whether daemons and runs should drop an inherited agent variable.
// Only runs also drop inherited PERILEA_* variables.
func IsAgentEnvVar(name string) bool {
	return name == "CLAUDECODE" ||
		strings.HasPrefix(name, "T3CODE_") ||
		strings.HasPrefix(name, "CLAUDE_CODE_") ||
		strings.HasPrefix(name, "CODEX_") ||
		strings.HasPrefix(name, "ANTIGRAVITY_") ||
		strings.HasPrefix(name, "NOEMA_")
}

// EnvVarToken is the shell-safe part of a dataset or reference variable.
func EnvVarToken(name string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' {
			return r
		}
		return '_'
	}, strings.ToUpper(name))
}

func ValidateEnvNames(kind string, names []string) error {
	seen := make(map[string]string, len(names))
	names = slices.Clone(names)
	slices.Sort(names)
	for _, name := range names {
		if strings.TrimSpace(name) == "" || strings.ContainsAny(name, "=\x00") {
			return fmt.Errorf("%w: invalid %s name %q", ErrInvalidArgument, kind, name)
		}
		token := EnvVarToken(name)
		if prev, ok := seen[token]; ok {
			return fmt.Errorf("%w: %s names %q and %q both map to %s", ErrInvalidArgument, kind, prev, name, token)
		}
		seen[token] = name
	}
	return nil
}

func ValidateDatasetNames(datasets []DatasetSpec) error {
	names := make([]string, len(datasets))
	for i, d := range datasets {
		names[i] = d.Name
	}
	return ValidateEnvNames("dataset", names)
}
