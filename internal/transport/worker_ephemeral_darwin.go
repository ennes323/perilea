package transport

import (
	"io/fs"
	"syscall"
)

func distBinaryChangeTime(info fs.FileInfo) int64 {
	return info.Sys().(*syscall.Stat_t).Ctimespec.Nano()
}
