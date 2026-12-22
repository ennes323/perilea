package syncer

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	"github.com/ennes323/perilea/internal/domain"
)

type RsyncJob struct {
	RsyncBinary  string
	SourceDir    string
	FilesFrom    string
	Target       string
	DestDir      string
	LinkDest     string
	RemoteShell  []string
	LockFile     string
	NoOwnerGroup bool
}

type RsyncStats struct {
	FilesTransferred int64
	BytesTransferred int64
}

var rsyncRemoteDir = regexp.MustCompile(`^[A-Za-z0-9._/+@-]+$`)

func RsyncPush(ctx context.Context, job RsyncJob) (RsyncStats, error) {
	stats := RsyncStats{FilesTransferred: -1, BytesTransferred: -1}
	if err := domain.ValidateSSHTarget(job.Target); err != nil {
		return stats, err
	}
	if !validRsyncRemoteDir(job.DestDir) {
		return stats, fmt.Errorf("%w: invalid rsync destination %q", domain.ErrInvalidArgument, job.DestDir)
	}
	if job.LinkDest != "" && !validRsyncRemoteDir(job.LinkDest) {
		return stats, fmt.Errorf("%w: invalid rsync link destination %q", domain.ErrInvalidArgument, job.LinkDest)
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}

	binary := job.RsyncBinary
	if binary == "" {
		binary = "rsync"
	}
	archive := "--archive"
	if job.NoOwnerGroup {
		archive = "-Dlprt"
	}
	args := []string{archive, "--partial", "--stats", "--timeout=300"}
	if job.LinkDest != "" {
		args = append(args, "--link-dest="+job.LinkDest)
	}
	args = append(args, "--files-from="+job.FilesFrom, "-e", strings.Join(job.RemoteShell, " "),
		strings.TrimRight(job.SourceDir, "/")+"/", job.Target+":"+strings.TrimRight(job.DestDir, "/")+"/")
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = append(cmd.Environ(), "LC_ALL=C")
	if job.LockFile != "" {
		lock, err := os.OpenFile(job.LockFile, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
		if err != nil {
			return stats, fmt.Errorf("open rsync lock: %w", err)
		}
		defer lock.Close()
		if err := lockExclusiveContext(ctx, lock); err != nil {
			if ctx.Err() != nil {
				return stats, ctx.Err()
			}
			return stats, fmt.Errorf("acquire rsync lock: %w", err)
		}
		// Close our descriptor without unlocking so an orphaned rsync retains the lock.
		cmd.ExtraFiles = []*os.File{lock}
	}

	var stderr rsyncStderrTail
	cmd.Stderr = &stderr
	stdout, err := cmd.Output()
	if err != nil {
		return stats, fmt.Errorf("rsync push to %s: %w: %s", job.Target, err, strings.TrimSpace(stderr.buffer.String()))
	}
	return parseRsyncStats(string(stdout)), nil
}

func validRsyncRemoteDir(dir string) bool {
	return path.IsAbs(dir) && path.Clean(dir) == dir && rsyncRemoteDir.MatchString(dir)
}

type rsyncStderrTail struct {
	buffer bytes.Buffer
}

func (tail *rsyncStderrTail) Write(data []byte) (int, error) {
	const limit = 8 << 10
	count := len(data)
	if count >= limit {
		tail.buffer.Reset()
		data = data[count-limit:]
	} else if excess := tail.buffer.Len() + count - limit; excess > 0 {
		tail.buffer.Next(excess)
	}
	_, _ = tail.buffer.Write(data)
	return count, nil
}

func parseRsyncStats(output string) RsyncStats {
	stats := RsyncStats{FilesTransferred: -1, BytesTransferred: -1}
	for line := range strings.SplitSeq(output, "\n") {
		label, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch label {
		case "Number of regular files transferred", "Number of files transferred":
			stats.FilesTransferred = parseRsyncNumber(value, false)
		case "Total transferred file size":
			stats.BytesTransferred = parseRsyncNumber(value, true)
		}
	}
	return stats
}

var rsyncNumber = regexp.MustCompile(`^([0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)([.][0-9]+)?(?: +(bytes|B|[KMGT]i?B))?$`)

// Scaled displays are approximate. Use SI for KB and IEC for KiB, truncating
// fractional bytes only after exact decimal scaling.
func parseRsyncNumber(value string, size bool) int64 {
	m := rsyncNumber.FindStringSubmatch(strings.TrimSpace(value))
	if m == nil || (!size && m[3] != "") {
		return -1
	}
	digits := strings.ReplaceAll(m[1], ",", "")
	if m[3] == "" || m[3] == "bytes" || m[3] == "B" {
		if m[2] != "" {
			return -1
		}
		n, err := strconv.ParseInt(digits, 10, 64)
		if err != nil {
			return -1
		}
		return n
	}
	scale := int64(1000)
	if strings.HasSuffix(m[3], "iB") {
		scale = 1024
	}
	factor := int64(1)
	for i := 0; i <= strings.IndexByte("KMGT", m[3][0]); i++ {
		factor *= scale
	}
	n, ok := new(big.Rat).SetString(digits + m[2])
	if !ok {
		return -1
	}
	n.Mul(n, big.NewRat(factor, 1))
	if n.Cmp(big.NewRat(1<<63-1, 1)) > 0 {
		return -1
	}
	return new(big.Int).Quo(n.Num(), n.Denom()).Int64()
}
