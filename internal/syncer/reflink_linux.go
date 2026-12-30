package syncer

import (
	"context"
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func cloneOrCopyFile(ctx context.Context, source *os.File, dest *os.Root, _ *os.File, name string, mode os.FileMode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := dest.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	srcFD, dstFD := int(source.Fd()), int(file.Fd())
	if cloneErr := unix.IoctlFileClone(dstFD, srcFD); cloneErr != nil {
		err = copyFileRange(ctx, source, file, srcFD, dstFD)
	}
	if err == nil {
		err = file.Chmod(mode)
	}
	return errors.Join(err, file.Close())
}

func tryCloneFile(source, destDir *os.File, name string) (bool, error) {
	fd, err := unix.Openat(int(destDir.Fd()), name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0600)
	if err != nil {
		return false, err
	}
	err = unix.IoctlFileClone(fd, int(source.Fd()))
	if closeErr := unix.Close(fd); closeErr != nil {
		return false, errors.Join(err, closeErr)
	}
	switch err {
	case nil:
		return true, nil
	case unix.EXDEV, unix.EOPNOTSUPP, unix.EINVAL, unix.ENOSYS, unix.EPERM, unix.ENOTTY:
		return false, unix.Unlinkat(int(destDir.Fd()), name, 0)
	default:
		return false, err
	}
}

func copyFileRange(ctx context.Context, source, dest *os.File, srcFD, dstFD int) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := unix.CopyFileRange(srcFD, nil, dstFD, nil, 1<<20, 0)
		switch err {
		case nil:
			if n > 0 {
				continue
			}
		case unix.EINTR:
			continue
		case unix.EXDEV, unix.EOPNOTSUPP, unix.EINVAL, unix.ENOSYS, unix.EPERM:
		default:
			return err
		}
		// Both offsets advance together, so a partial kernel copy can continue in userspace.
		_, err = copyContext(ctx, dest, source)
		return err
	}
}

func changeTimeNS(stat *syscall.Stat_t) int64 {
	return stat.Ctim.Nano()
}
