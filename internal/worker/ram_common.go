package worker

import (
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"
)

// linuxRAM accepts a filesystem rooted at / so non-Linux tests can exercise
// the same procfs and cgroup parsing as the live probe.
func linuxRAM(root fs.FS) (available, total int64, known bool) {
	info, _ := fs.ReadFile(root, "proc/meminfo")
	for line := range strings.SplitSeq(string(info), "\n") {
		f := strings.Fields(line)
		if len(f) != 3 || f[2] != "kB" {
			continue
		}
		kib, err := strconv.ParseUint(f[1], 10, 63)
		if err != nil {
			continue
		}
		switch f[0] {
		case "MemAvailable:":
			available, known = int64(kib>>10), true
		case "MemTotal:":
			total = int64(kib >> 10)
		}
	}
	read := func(file string) (int64, bool) {
		data, err := fs.ReadFile(root, file)
		if err != nil {
			return 0, false
		}
		n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 63)
		return int64(n), err == nil
	}
	var capMiB int64 = 1 << 62
	groups, _ := fs.ReadFile(root, "proc/self/cgroup")
	for line := range strings.SplitSeq(string(groups), "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 || !strings.HasPrefix(parts[2], "/") {
			continue
		}
		base, limitFile, usageFile := "sys/fs/cgroup", "memory.max", "memory.current"
		v1 := slices.Contains(strings.Split(parts[1], ","), "memory")
		if v1 {
			base += "/memory"
			limitFile, usageFile = "memory.limit_in_bytes", "memory.usage_in_bytes"
		} else if parts[0] != "0" || parts[1] != "" {
			continue
		}
		// A parent may be tighter than the leaf due to sibling memory use.
		for dir := path.Join(base, path.Clean(parts[2])); ; dir = path.Dir(dir) {
			limit, finite := read(path.Join(dir, limitFile))
			if finite && limit < 1<<62 { // v1 unlimited is LONG_MAX rounded down to pages.
				capMiB = min(capMiB, limit>>20)
				if total > 0 {
					total = min(total, limit>>20)
				}
				if used, ok := read(path.Join(dir, usageFile)); ok {
					stat, _ := fs.ReadFile(root, path.Join(dir, "memory.stat"))
					effectiveUsed := max(used-reclaimableFile(stat, v1), 0)
					free := max(limit-effectiveUsed, 0) >> 20
					if !known || free < available {
						available, known = free, true
					}
				}
			}
			if dir == base {
				break
			}
		}
	}
	available = min(available, capMiB)
	return
}

func reclaimableFile(stat []byte, v1 bool) int64 {
	var localInactive, localActive uint64
	var totalInactive, totalActive uint64
	var hasTotal bool
	for line := range strings.SplitSeq(string(stat), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		n, err := strconv.ParseUint(fields[1], 10, 63)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "inactive_file":
			localInactive = n
		case "active_file":
			localActive = n
		case "total_inactive_file":
			totalInactive, hasTotal = n, true
		case "total_active_file":
			totalActive, hasTotal = n, true
		}
	}
	var sum uint64
	if v1 && hasTotal {
		sum = totalInactive + totalActive
	} else {
		sum = localInactive + localActive
	}
	if sum > 1<<62 {
		return 1 << 62
	}
	return int64(sum)
}
