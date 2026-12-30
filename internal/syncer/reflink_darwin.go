package syncer

import (
	"context"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func cloneOrCopyFile(ctx context.Context, source *os.File, dest *os.Root, destDir *os.File, name string, mode os.FileMode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cloned, err := tryCloneFile(source, destDir, name)
	if err != nil {
		return err
	}
	if cloned {
		return dest.Chmod(name, mode)
	}
	return writeRegular(ctx, dest, name, source, mode)
}

func tryCloneFile(source, destDir *os.File, name string) (bool, error) {
	// Use clonefile's descriptor form to stay inside the two opened roots.
	err := unix.Fclonefileat(int(source.Fd()), int(destDir.Fd()), name, unix.CLONE_NOFOLLOW|unix.CLONE_NOOWNERCOPY)
	switch err {
	case nil:
		return true, nil
	case unix.EXDEV, unix.ENOTSUP, unix.EOPNOTSUPP, unix.EINVAL, unix.ENOSYS:
		return false, nil
	default:
		return false, err
	}
}

func changeTimeNS(stat *syscall.Stat_t) int64 {
	return stat.Ctimespec.Nano()
}
