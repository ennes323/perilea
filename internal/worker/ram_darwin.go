package worker

import (
	"context"
	"encoding/binary"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func hostRAM(ctx context.Context) (available, total int64, known bool) {
	if data, err := syscall.Sysctl("hw.memsize"); err == nil {
		// Sysctl removes one trailing NUL even from binary values.
		var raw [8]byte
		copy(raw[:], data)
		total = int64(binary.NativeEndian.Uint64(raw[:]) / (1 << 20))
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, "/usr/bin/vm_stat").Output()
	if err != nil {
		return 0, total, false
	}
	var pages int64
	for line := range strings.SplitSeq(string(data), "\n") {
		key, value, _ := strings.Cut(line, ":")
		switch key {
		case "Pages free", "Pages inactive", "Pages speculative":
			count, err := strconv.ParseInt(strings.Trim(strings.TrimSpace(value), "."), 10, 64)
			if err == nil && count >= 0 {
				known = true
				pages += count
			}
		}
	}
	return pages * int64(os.Getpagesize()) / (1 << 20), total, known
}
