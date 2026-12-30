package transport

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
)

type RemotePlatform struct {
	GOOS   string
	GOARCH string
}

type distBinaryStamp struct {
	size, mtime, ctime int64
}

type distBinaryDigest struct {
	stamp distBinaryStamp
	sha   string
}

// Keep one digest per path. A replacement can preserve mtime but changes ctime.
var distBinaryDigests sync.Map

var distPlatformToken = regexp.MustCompile(`^[a-z0-9]+$`)

func ResolveDistBinary(distDir, hubHome, goos, goarch string) (string, error) {
	if !distPlatformToken.MatchString(goos) || !distPlatformToken.MatchString(goarch) {
		return "", fmt.Errorf("%w: invalid distribution platform %q/%q", domain.ErrInvalidArgument, goos, goarch)
	}
	name := "perilea-" + goos + "-" + goarch
	var paths []string
	if distDir != "" {
		paths = append(paths, filepath.Join(distDir, name))
	}
	if hubHome != "" {
		paths = append(paths, filepath.Join(hubHome, "dist", name))
	}
	paths = append(paths, filepath.Join("dist", name))
	for _, path := range paths {
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
			return path, nil
		}
	}
	return "", fmt.Errorf("%w: distribution binary not found; searched %q", domain.ErrPrecondition, paths)
}

func DetectRemotePlatform(ctx context.Context, opts SSHOptions) (RemotePlatform, error) {
	if err := domain.ValidateSSHTarget(opts.Target); err != nil {
		return RemotePlatform{}, err
	}
	output, err := runEphemeralSSH(ctx, opts, "uname -s && uname -m", nil)
	if err != nil {
		return RemotePlatform{}, err
	}
	fields := strings.Fields(string(output))
	if len(fields) != 2 {
		return RemotePlatform{}, fmt.Errorf("%w: expected remote OS and architecture, got %q", domain.ErrPrecondition, output)
	}
	var platform RemotePlatform
	switch fields[0] {
	case "Linux":
		platform.GOOS = "linux"
	case "Darwin":
		platform.GOOS = "darwin"
	default:
		return RemotePlatform{}, fmt.Errorf("%w: unsupported remote OS %q", domain.ErrPrecondition, fields[0])
	}
	switch fields[1] {
	case "x86_64", "amd64":
		platform.GOARCH = "amd64"
	case "aarch64", "arm64":
		platform.GOARCH = "arm64"
	default:
		return RemotePlatform{}, fmt.Errorf("%w: unsupported remote architecture %q", domain.ErrPrecondition, fields[1])
	}
	return platform, nil
}

func DeployAndStartEphemeral(ctx context.Context, opts SSHOptions, binaryPath string) error {
	if err := validateEphemeralSSH(opts); err != nil {
		return err
	}
	source, cleanup, expectedSHA, err := openDistBinary(binaryPath)
	if err != nil {
		return err
	}
	defer cleanup()
	command := ephemeralShellCommand(deployEphemeralScript, opts.WorkRoot, ".perilea-"+domain.NewULID(), expectedSHA)
	return deployEphemeralSSH(ctx, opts, command, source)
}

func deployEphemeralSSH(ctx context.Context, opts SSHOptions, command string, source io.Reader) error {
	cmd, stderr := ephemeralSSHCommand(ctx, opts, command)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer stdout.Close()
	if err := cmd.Start(); err != nil {
		return ephemeralSSHError(ctx, err, stderr)
	}

	reply := bufio.NewReader(stdout)
	mode, transferErr := reply.ReadSlice('\n')
	if transferErr == nil {
		switch string(mode) {
		case "cached\n":
		case "raw\n":
			_, transferErr = copyStream(stdin, source)
		case "gzip\n":
			compressed, _ := gzip.NewWriterLevel(stdin, gzip.BestSpeed)
			_, err := copyStream(compressed, source)
			transferErr = errors.Join(err, compressed.Close())
		default:
			transferErr = fmt.Errorf("unexpected distribution upload mode %q", mode)
		}
	}
	_ = stdin.Close()
	if transferErr == bufio.ErrBufferFull {
		_ = stdout.Close()
	} else {
		_, _ = io.Copy(io.Discard, reply)
	}
	if err := cmd.Wait(); err != nil {
		return ephemeralSSHError(ctx, err, stderr)
	}
	if transferErr != nil {
		return fmt.Errorf("transfer distribution binary: %w", transferErr)
	}
	return nil
}

const deployEphemeralScript = `
umask 077
r=$1
tmp="$r/bin/$2"
expected=$3
bootstrap_error() {
    printf 'preflight bootstrap: %s\n' "$1" >&2
    exit 1
}
writable_root() {
    bootstrap_error "choose a writable work root: $r"
}
command -v rsync >/dev/null 2>&1 || bootstrap_error 'install rsync on the non-interactive SSH PATH'
if command -v sha256sum >/dev/null 2>&1; then
    hash_binary() { sha256sum "$1"; }
elif command -v shasum >/dev/null 2>&1; then
    hash_binary() { shasum -a 256 "$1"; }
elif command -v python3 >/dev/null 2>&1; then
    hash_binary() { python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$1"; }
else
    bootstrap_error 'install a SHA-256 tool on the non-interactive SSH PATH: sha256sum, shasum or python3'
fi
created=0
if [ -e "$r" ]; then
    if [ ! -d "$r" ] || [ ! -f "$r/.ephemeral" ]; then
        bootstrap_error 'ephemeral work root already exists without .ephemeral marker'
    fi
else
    mkdir -p -- "$(dirname -- "$r")" || writable_root
    mkdir -- "$r" || writable_root
    created=1
fi
rollback() {
    rm -f -- "$tmp"
    if [ "$created" -eq 1 ]; then
        rm -f -- "$r/bin/perilea" "$r/.ephemeral"
        rmdir -- "$r/bin" "$r" 2>/dev/null || :
    fi
}
trap rollback 0
trap 'exit 1' HUP INT TERM
if [ "$created" -eq 1 ]; then
    printf 'ephemeral\n' > "$r/.ephemeral" || writable_root
fi
mkdir -p -- "$r/bin" || writable_root
# Check the actual installation directory, including a noexec mount, before
# announcing a transfer mode. Permission bits alone cannot prove exec works.
printf '#!/bin/sh\nexit 0\n' > "$tmp" || writable_root
chmod -- 0700 "$tmp" && "$tmp" </dev/null || bootstrap_error "choose an executable work root (check noexec): $r"
rm -f -- "$tmp" || writable_root
sha_mismatch() {
    printf '%s\n' 'distribution binary SHA-256 mismatch' >&2
    exit 1
}
bin="$r/bin/perilea"
if [ -d "$bin" ]; then
    printf '%s\n' 'distribution binary destination is a directory' >&2
    exit 1
fi
actual=
if [ -f "$bin" ] && [ ! -L "$bin" ]; then
    actual=$(hash_binary "$bin") || sha_mismatch
fi
if [ "${actual%% *}" = "$expected" ]; then
    chmod -- 0700 "$bin"
    printf 'cached\n'
else
    if command -v gzip >/dev/null 2>&1; then
        printf 'gzip\n'
        gzip -dc > "$tmp" || sha_mismatch
    else
        printf 'raw\n'
        cat > "$tmp" || sha_mismatch
    fi
    actual=$(hash_binary "$tmp") || sha_mismatch
    [ "${actual%% *}" = "$expected" ] || sha_mismatch
    chmod -- 0700 "$tmp"
    mv -f -- "$tmp" "$bin"
fi
trap - 0 HUP INT TERM
if command -v setsid >/dev/null 2>&1; then
    setsid "$r/bin/perilea" worker start --root "$r" </dev/null >>"$r/worker.log" 2>&1 &
else
    nohup "$r/bin/perilea" worker start --root "$r" </dev/null >>"$r/worker.log" 2>&1 &
fi
`

func TeardownEphemeral(ctx context.Context, opts SSHOptions) error {
	if err := validateEphemeralSSH(opts); err != nil {
		return err
	}
	_, err := runEphemeralSSH(ctx, opts, ephemeralShellCommand(teardownEphemeralScript, opts.WorkRoot), nil)
	return err
}

const teardownEphemeralScript = `
r=$1
[ -d "$r" ] || exit 0
if [ ! -f "$r/.ephemeral" ]; then
    printf '%s\n' 'ephemeral marker missing' >&2
    exit 1
fi

is_worker() {
    worker="$r/bin/perilea worker start --root $r"
    if [ -r "/proc/$1/cmdline" ]; then
        args=$(tr '\0' ' ' < "/proc/$1/cmdline" 2>/dev/null) || return 1
        args=${args% }
    else
        args=$(ps -ww -p "$1" -o args= 2>/dev/null) || return 1
    fi
    case "$args" in
        "$worker"|"/bin/sh $worker") return 0 ;;
    esac
    return 1
}

worker_exited() {
    # Include this shell so a failed process query cannot look like an absent PID.
    # A zombie has exited even though kill -0 can still succeed.
    states=$(ps -p "$$,$1" -o pid= -o stat=) || return 1
    printf '%s\n' "$states" | awk -v shell="$$" -v worker="$1" '
        $1 == shell { found = 1 }
        $1 == worker && $2 !~ /^Z/ { alive = 1 }
        END { exit (!found || alive) }
    '
}

# A second Worker can be reachable through an unrecognized SSH alias.
# Do not follow symlinks or inspect the outer Worker's own marker and lock.
check_nested_roots() {
    find "$r" -mindepth 2 \
        \( -type d \( -path "$r/cache/trees" -o -path "$r/cache/blobs" -o \
            -path "$r/cache/envs" -o -path "$r/cache/datasets" \) -prune \) -o \
        \( -type d -path "$r/runs/*/*" \( -name work -o -name out -o -name weights -o -name refs \) \
            -exec /bin/sh -c '
                run=${2%/*}
                [ "${run%/*}" = "$1/runs" ] || exit 1
                for meta in "$run/spec.json" "$run/state.json"; do
                    if [ ! -L "$meta" ] && [ -f "$meta" ]; then exit 0; fi
                done
                exit 1
            ' sh "$r" {} \; -prune \) -o \
        \( -type f \( -name worker.lock -o -name .ephemeral \) -exec /bin/sh -ec '
            refused() {
                printf "nested Worker root or unverifiable lock: %s\\n" "$dir" >&2
                exit 1
            }
            unlocked() {
                if command -v flock >/dev/null 2>&1; then
                    flock -n 8
                elif command -v python3 >/dev/null 2>&1; then
                    python3 -c "import fcntl; fcntl.flock(8, fcntl.LOCK_EX | fcntl.LOCK_NB)"
                else
                    return 1
                fi
            }
            for p do
                dir=${p%/*}
                [ ! -L "$p" ] && [ -f "$p" ] || refused
                case "$p" in
                    */worker.lock)
                        if [ -d "$dir/runs" ] || [ -e "$dir/worker.sock" ]; then refused; fi
                        unlocked 8<"$p" || refused
                        ;;
                    */.ephemeral)
                        if [ -d "$dir/bin" ] || [ -f "$dir/worker.lock" ] || [ -d "$dir/runs" ]; then
                            size=$(wc -c <"$p") || refused
                            if [ "$size" -eq 9 ] || [ "$size" -eq 10 ]; then
                                marker=$(cat <"$p") || refused
                                if [ "$marker" = ephemeral ]; then refused; fi
                            fi
                        fi
                        ;;
                esac
            done
        ' sh {} + \) || exit 1
}
check_nested_roots

if [ -f "$r/worker.pid" ]; then
    pid=$(cat -- "$r/worker.pid")
    case "$pid" in
        ''|0*|*[!0-9]*) ;;
        *)
            if is_worker "$pid"; then
                kill -TERM "$pid" 2>/dev/null || :
                if sleep 0.00 2>/dev/null; then
                    delay=0.05
                    term_checks=100
                    kill_checks=20
                else
                    delay=1
                    term_checks=5
                    kill_checks=1
                fi
                while [ "$term_checks" -gt 0 ] && is_worker "$pid"; do
                    sleep "$delay"
                    term_checks=$((term_checks - 1))
                done
                if is_worker "$pid" && kill -KILL "$pid" 2>/dev/null; then
                    while [ "$kill_checks" -gt 0 ] && is_worker "$pid"; do
                        sleep "$delay"
                        kill_checks=$((kill_checks - 1))
                    done
                fi
                if ! worker_exited "$pid"; then
                    printf 'cannot confirm Worker exit for PID %s\n' "$pid" >&2
                    exit 1
                fi
            fi
            ;;
    esac
fi
# A missing or stale PID is not proof of exit. Hold the same flock as
# Worker.New through cleanup, including when a Worker was signalled.
lock_error() {
    printf '%s\n' 'cannot establish worker.lock quiescence' >&2
    exit 1
}
umask 077
[ ! -L "$r/worker.lock" ] && { [ ! -e "$r/worker.lock" ] || [ -f "$r/worker.lock" ]; } || lock_error
exec 9<>"$r/worker.lock"
if command -v flock >/dev/null 2>&1; then
    flock -n 9 || lock_error
elif command -v python3 >/dev/null 2>&1; then
    python3 -c 'import fcntl; fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)' || lock_error
else
    lock_error
fi
check_nested_roots
find "$r" -mindepth 1 -maxdepth 1 ! -name '.ephemeral' ! -name 'worker.lock' -exec rm -rf -- {} +
# Restore the marker only in the original directory, even if its path is replaced.
cd "$r"
restore_marker() {
    if [ ! -f .ephemeral ]; then
        (set -C; printf 'ephemeral\n' > .ephemeral)
    fi
}
trap restore_marker 0
trap 'exit 1' HUP INT TERM
rm -f worker.lock .ephemeral
rmdir "$r"
trap - 0 HUP INT TERM
`

func validateEphemeralSSH(opts SSHOptions) error {
	if err := domain.ValidateSSHTarget(opts.Target); err != nil {
		return err
	}
	return domain.ValidateEphemeralWorkRoot(opts.WorkRoot)
}

func ephemeralShellCommand(script string, args ...string) string {
	command := "sh -ec '" + strings.ReplaceAll(script, "'", "'\\''") + "' sh"
	// The arguments are a validated work root and, for deploy, a generated filename and hex digest.
	for _, arg := range args {
		command += " '" + arg + "'"
	}
	return command
}

func runEphemeralSSH(ctx context.Context, opts SSHOptions, command string, stdin io.Reader) ([]byte, error) {
	cmd, stderr := ephemeralSSHCommand(ctx, opts, command)
	cmd.Stdin = stdin
	stdout, err := cmd.Output()
	if err != nil {
		return nil, ephemeralSSHError(ctx, err, stderr)
	}
	return stdout, nil
}

func ephemeralSSHCommand(ctx context.Context, opts SSHOptions, command string) (*exec.Cmd, *sshStderrTail) {
	binary := opts.SSHBinary
	if binary == "" {
		binary = "ssh"
	}
	args := append(SSHOptionArgs(), "-T", "--", opts.Target, command)
	cmd := exec.CommandContext(ctx, binary, args...)
	stderr := new(sshStderrTail)
	cmd.Stderr = stderr
	cmd.WaitDelay = sshCloseGrace
	return cmd, stderr
}

func ephemeralSSHError(ctx context.Context, err error, stderr *sshStderrTail) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return classifySSHError(err, stderr.String())
}
