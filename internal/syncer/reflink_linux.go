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
