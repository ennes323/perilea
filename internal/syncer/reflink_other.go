//go:build !darwin && !linux

package syncer

import (
	"context"
	"os"
	"syscall"
)

func cloneOrCopyFile(ctx context.Context, source *os.File, dest *os.Root, _ *os.File, name string, mode os.FileMode) error {
	return writeRegular(ctx, dest, name, source, mode)
}

func tryCloneFile(_, _ *os.File, _ string) (bool, error) {
	return false, nil
}

func changeTimeNS(_ *syscall.Stat_t) int64 {
	return 0
}
