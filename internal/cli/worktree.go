package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

// gitIdentity names a worktree by its canonical top-level directory and the
// canonical Git common directory shared by every worktree of one repository.
type gitIdentity struct {
	toplevel  string
	commonDir string
}

type experimentReader interface {
	GetExperiment(ctx context.Context, nameOrID string) (domain.Experiment, error)
}

// resolveRepoPath returns the repo_path to send for a smoke run or a working
// tree snapshot. An explicit path wins and becomes absolute because the Hub
// resolves it from its own directory. Without one and with detect set, a
// current directory inside a linked worktree of the experiment repository is
// selected. A discovery error must not silently select another worktree.
// A failed experiment lookup other than "not found" is returned: the request
// would otherwise silently read the experiment repository path.
func resolveRepoPath(ctx context.Context, client experimentReader, experiment, explicit string, detect bool) (string, error) {
	if explicit != "" {
		return filepath.Abs(explicit)
	}
	if !detect {
		return "", nil
	}
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	local, err := inspectGitDir(ctx, cwd)
	if errors.Is(err, errOutsideGit) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	exp, err := client.GetExperiment(ctx, experiment)
	if errors.Is(err, domain.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	// The Hub's experiment path may not exist on this host.
	if _, err := os.Stat(exp.RepoPath); errors.Is(err, os.ErrNotExist) {
		return "", nil
	} else if err != nil {
		return "", err
	}
	// Git already verified the local root and common directory above.
	if exp.RepoPath == local.toplevel {
		return "", nil
	}
	experimentRepo, err := inspectGitDir(ctx, exp.RepoPath)
	if errors.Is(err, errOutsideGit) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if experimentRepo.commonDir != local.commonDir || experimentRepo.toplevel == local.toplevel {
		return "", nil
	}
	return local.toplevel, nil
}

var errOutsideGit = errors.New("outside a Git repository")

func inspectGitDir(ctx context.Context, dir string) (gitIdentity, error) {
	// Two queries, each printing one path, so a newline inside a path is never split.
	toplevel, err := gitPath(ctx, dir, "--show-toplevel")
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 128 {
			message := strings.TrimSpace(string(exit.Stderr))
			if message == "fatal: not a git repository (or any of the parent directories): .git" ||
				strings.HasPrefix(message, "fatal: not a git repository (or any parent up to mount point ") ||
				message == "fatal: this operation must be run in a work tree" {
				return gitIdentity{}, errOutsideGit
			}
		}
		return gitIdentity{}, err
	}
	commonDir, err := gitPath(ctx, dir, "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return gitIdentity{}, err
	}
	return gitIdentity{toplevel: toplevel, commonDir: commonDir}, nil
}

// gitPath drops inherited Git variables, as the Hub's Git commands do, so the
// CLI and the Hub find the same repository.
func gitPath(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir, "rev-parse"}, args...)...)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "GIT_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_OPTIONAL_LOCKS=0", "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return "", fmt.Errorf("git rev-parse %s in %q: %w: %s", strings.Join(args, " "), dir, err, strings.TrimSpace(string(exit.Stderr)))
		}
		return "", err
	}
	path := strings.TrimSuffix(string(out), "\n")
	if path == "" {
		return "", fmt.Errorf("git rev-parse %s in %q returned an empty path", strings.Join(args, " "), dir)
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(dir, path)
	}
	return filepath.EvalSymlinks(path)
}

func canonicalPath(base, path string) string {
	if !filepath.IsAbs(path) {
		path = filepath.Join(base, path)
	}
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	return filepath.Clean(path)
}
