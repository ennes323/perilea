package syncer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

var ErrUVMissing = errors.New("uv not found")

func FindUV() (string, error) {
	candidates := []string{"uv"}
	if home, err := os.UserHomeDir(); err == nil {
		candidates = append(candidates, filepath.Join(home, ".local", "bin", "uv"), filepath.Join(home, ".cargo", "bin", "uv"))
	}
	for _, candidate := range candidates {
		path, err := exec.LookPath(candidate)
		if err != nil {
			continue
		}
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
			return filepath.Abs(path)
		}
	}
	return "", fmt.Errorf("%w: searched PATH, $HOME/.local/bin/uv, and $HOME/.cargo/bin/uv", ErrUVMissing)
}

func ToolVersions(ctx context.Context) (uvVersion, rsyncVersion string) {
	rsync := make(chan string, 1)
	go func() { rsync <- toolVersion(ctx, "rsync") }()
	if uv, err := FindUV(); err == nil {
		uvVersion = toolVersion(ctx, uv)
	}
	return uvVersion, <-rsync
}

func toolVersion(ctx context.Context, binary string) string {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "--version")
	cmd.WaitDelay = 100 * time.Millisecond
	output, err := cmd.Output()
	if err != nil {
		return ""
	}
	for line := range strings.SplitSeq(string(output), "\n") {
		if version := strings.TrimSpace(line); version != "" {
			return version
		}
	}
	return ""
}
