package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
)

type SkillFileInfo struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type SkillInstallTarget struct {
	Target string          `json:"target"`
	Path   string          `json:"path"`
	Status string          `json:"status"` // installed | updated | unchanged | would-install | would-update
	Files  []SkillFileInfo `json:"files"`
}

type SkillInstallResult struct {
	DryRun  bool                 `json:"dry_run,omitempty"`
	Targets []SkillInstallTarget `json:"targets"`
}

var skillUserHomeDir = os.UserHomeDir

func skillCommand(skillFS fs.FS) *cobra.Command {
	var targets []string
	var dir string
	var dryRun bool
	install := &cobra.Command{
		Use:   "install",
		Short: "Install or update the bundled perilea agent skill",
		Long: "Install the bundled perilea skill into detected coding-agent skill directories " +
			"(Antigravity, Codex, and .agents) or into explicit targets.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if skillFS == nil {
				return fmt.Errorf("bundled skill assets are unavailable")
			}
			if cmd.Flags().Changed("dir") && cmd.Flags().Changed("target") {
				return invalidArg("--dir cannot be combined with --target")
			}
			if cmd.Flags().Changed("dir") && strings.TrimSpace(dir) == "" {
				return fmt.Errorf("%w: --dir must be a nonempty path", domain.ErrInvalidArgument)
			}
			home, err := skillUserHomeDir()
			if err != nil {
				return fmt.Errorf("resolve user home directory: %w", err)
			}
			res, err := installBundledSkill(skillFS, home, targets, dir, dryRun)
			if err != nil {
				return err
			}
			if asJSON, _ := cmd.Flags().GetBool("json"); asJSON {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(res)
			}
			return writeSkillInstall(cmd.OutOrStdout(), res)
		},
	}
	install.Flags().StringSliceVar(&targets, "target", []string{"auto"}, "Install targets (auto, all, antigravity, codex, agents)")
	install.Flags().StringVar(&dir, "dir", "", "Install into <dir>/perilea or directly into a directory named perilea after ownership checks")
	install.Flags().BoolVar(&dryRun, "dry-run", false, "Preview skill installation without writing files")

	skill := &cobra.Command{Use: "skill", Short: "Manage the bundled perilea agent skill"}
	skill.AddCommand(install)
	return skill
}

func writeSkillInstall(out io.Writer, res SkillInstallResult) error {
	for _, t := range res.Targets {
		if _, err := fmt.Fprintf(out, "%s\t%s\t%s\n", t.Target, t.Status, t.Path); err != nil {
			return err
		}
	}
	return nil
}

type skillTargetSpec struct {
	name      string
	probeRoot string
	destDir   string
}

func resolveSkillTargets(home string, requested []string, customDir string) ([]skillTargetSpec, error) {
	if strings.TrimSpace(customDir) != "" {
		abs, err := filepath.Abs(customDir)
		if err != nil {
			return nil, err
		}
		dest := abs
		if filepath.Base(dest) != "perilea" {
			dest = filepath.Join(dest, "perilea")
		}
		return []skillTargetSpec{{name: "custom", destDir: dest}}, nil
	}

	known := []skillTargetSpec{
		{name: "antigravity", probeRoot: filepath.Join(home, ".gemini", "config"), destDir: filepath.Join(home, ".gemini", "config", "skills", "perilea")},
		{name: "codex", probeRoot: filepath.Join(home, ".codex"), destDir: filepath.Join(home, ".codex", "skills", "perilea")},
		{name: "agents", probeRoot: filepath.Join(home, ".agents"), destDir: filepath.Join(home, ".agents", "skills", "perilea")},
	}
	byName := make(map[string]skillTargetSpec, len(known))
	for _, spec := range known {
		byName[spec.name] = spec
	}

	if len(requested) == 0 {
		requested = []string{"auto"}
	}
	var out []skillTargetSpec
	seen := make(map[string]bool)
	add := func(spec skillTargetSpec) {
		if !seen[spec.name] {
			seen[spec.name] = true
			out = append(out, spec)
		}
	}
	for _, raw := range requested {
		name := strings.ToLower(strings.TrimSpace(raw))
		switch name {
		case "auto":
			matched := false
			for _, spec := range known {
				if info, err := os.Stat(spec.probeRoot); err == nil && info.IsDir() {
					add(spec)
					matched = true
				}
			}
			if !matched {
				add(byName["agents"])
			}
		case "all":
			for _, spec := range known {
				add(spec)
			}
		default:
			spec, ok := byName[name]
			if !ok {
				return nil, invalidArg("unknown skill target %q (expected auto, all, antigravity, codex, or agents)", raw)
			}
			add(spec)
		}
	}
	return out, nil
}

type embeddedSkillFile struct {
	rel  string
	data []byte
	sha  string
}

func collectBundledSkillFiles(skillFS fs.FS) ([]embeddedSkillFile, error) {
	sub, err := fs.Sub(skillFS, "perilea")
	if err != nil {
		return nil, fmt.Errorf("open bundled perilea skill: %w", err)
	}
	var files []embeddedSkillFile
	err = fs.WalkDir(sub, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if strings.HasPrefix(d.Name(), "._") {
			return nil
		}
		data, err := fs.ReadFile(sub, path)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		files = append(files, embeddedSkillFile{
			rel:  path,
			data: data,
			sha:  hex.EncodeToString(sum[:]),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("bundled perilea skill contains no files")
	}
	slices.SortFunc(files, func(a, b embeddedSkillFile) int {
		return strings.Compare(a.rel, b.rel)
	})
	return files, nil
}

func installBundledSkill(skillFS fs.FS, home string, targets []string, customDir string, dryRun bool) (SkillInstallResult, error) {
	files, err := collectBundledSkillFiles(skillFS)
	if err != nil {
		return SkillInstallResult{}, err
	}
	specs, err := resolveSkillTargets(home, targets, customDir)
	if err != nil {
		return SkillInstallResult{}, err
	}
	expected := make(map[string]embeddedSkillFile, len(files))
	fileInfos := make([]SkillFileInfo, 0, len(files))
	for _, f := range files {
		expected[f.rel] = f
		fileInfos = append(fileInfos, SkillFileInfo{Path: f.rel, SHA256: f.sha})
	}

	// Preflight all targets before changing any of them.
	for _, spec := range specs {
		if err := verifySkillDir(spec.destDir, expected); err != nil {
			return SkillInstallResult{}, fmt.Errorf("refusing skill install in %q: %w", spec.destDir, err)
		}
	}
	// Sync the marker like a bundled file, without advertising it as an asset.
	sum := sha256.Sum256([]byte(skillOwner))
	marker := embeddedSkillFile{skillMarker, []byte(skillOwner), hex.EncodeToString(sum[:])}
	files = append(files, marker)
	expected[skillMarker] = marker

	res := SkillInstallResult{DryRun: dryRun, Targets: make([]SkillInstallTarget, 0, len(specs))}
	for _, spec := range specs {
		status, err := syncSkillDir(spec.destDir, files, expected, dryRun)
		if err != nil {
			return SkillInstallResult{}, fmt.Errorf("install skill to %s (%s): %w", spec.name, spec.destDir, err)
		}
		res.Targets = append(res.Targets, SkillInstallTarget{
			Target: spec.name,
			Path:   spec.destDir,
			Status: status,
			Files:  fileInfos,
		})
	}
	return res, nil
}

const skillMarker = ".perilea-skill-managed"
const skillOwner = "perilea-skill/1\n"

func verifySkillDir(dir string, expected map[string]embeddedSkillFile) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("expected a directory, not a file or symlink")
	}

	marker := filepath.Join(dir, skillMarker)
	info, err = os.Lstat(marker)
	managed := err == nil
	if managed {
		if !info.Mode().IsRegular() {
			return errors.New("invalid ownership marker")
		}
		data, err := os.ReadFile(marker)
		if err != nil {
			return err
		}
		if string(data) != skillOwner {
			return errors.New("invalid ownership marker")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	empty := true
	err = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == dir {
			return err
		}
		empty = false
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if entry.IsDir() {
			if managed {
				return nil
			}
			for name := range expected {
				if strings.HasPrefix(name, rel+"/") {
					return nil
				}
			}
		} else if _, known := expected[rel]; entry.Type().IsRegular() && (managed || known) {
			return nil
		}
		return fmt.Errorf("unexpected entry %q; choose an empty skill directory", rel)
	})
	if err != nil || empty || managed {
		return err
	}
	data, err := os.ReadFile(filepath.Join(dir, "SKILL.md"))
	if err != nil {
		return err
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if strings.TrimSpace(lines[0]) == "# perilea" {
		return nil
	}
	if strings.TrimSpace(lines[0]) == "---" {
		name := ""
		for _, line := range lines[1:] {
			line = strings.TrimSuffix(line, "\r")
			if line == "---" {
				if name == "perilea" {
					return nil
				}
				break
			}
			if value, ok := strings.CutPrefix(line, "name:"); ok {
				if name != "" {
					break
				}
				name = strings.TrimSpace(value)
			}
		}
	}
	return errors.New("SKILL.md does not identify the perilea skill; choose an empty directory")
}

func syncSkillDir(destDir string, files []embeddedSkillFile, expected map[string]embeddedSkillFile, dryRun bool) (string, error) {
	existed := false
	mode := os.FileMode(0755)
	if info, err := os.Stat(destDir); err == nil {
		if !info.IsDir() {
			return "", fmt.Errorf("destination %q exists and is not a directory", destDir)
		}
		mode = info.Mode().Perm()
		existed = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	changed := !existed
	for _, f := range files {
		dstPath := filepath.Join(destDir, filepath.FromSlash(f.rel))
		cur, err := os.ReadFile(dstPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				changed = true
				continue
			}
			return "", err
		}
		sum := sha256.Sum256(cur)
		if hex.EncodeToString(sum[:]) != f.sha {
			changed = true
		}
	}

	var stale []string
	empty := true
	if existed {
		err := filepath.WalkDir(destDir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if path != destDir {
				empty = false
			}
			if d.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(destDir, path)
			if err != nil {
				return err
			}
			relSlash := filepath.ToSlash(rel)
			if _, ok := expected[relSlash]; !ok {
				stale = append(stale, path)
				changed = true
			}
			return nil
		})
		if err != nil {
			return "", err
		}
	}

	if !changed {
		return "unchanged", nil
	}
	if dryRun {
		if existed {
			return "would-update", nil
		}
		return "would-install", nil
	}

	// Publish a new skill and its ownership marker together. Interrupted
	// writes in the sibling directory cannot block a subsequent install.
	writeDir := destDir
	if empty {
		parent := filepath.Dir(destDir)
		if err := os.MkdirAll(parent, 0755); err != nil {
			return "", err
		}
		stage, err := os.MkdirTemp(parent, ".perilea-skill-*")
		if err != nil {
			return "", err
		}
		defer os.RemoveAll(stage)
		writeDir = stage
	}
	for _, f := range files {
		dstPath := filepath.Join(writeDir, filepath.FromSlash(f.rel))
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			return "", err
		}
		if err := writeFileAtomic(dstPath, f.data, 0o644); err != nil {
			return "", err
		}
	}
	for _, p := range stale {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	if empty {
		// POSIX rename replaces an empty directory atomically, but fails
		// if a concurrent installer has populated it. os.Rename rejects
		// existing directories even when empty.
		if err := os.Chmod(writeDir, mode); err != nil {
			return "", err
		}
		if err := syscall.Rename(writeDir, destDir); err != nil {
			return "", err
		}
	}
	if existed {
		return "updated", nil
	}
	return "installed", nil
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".perilea-tmp-*")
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
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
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
