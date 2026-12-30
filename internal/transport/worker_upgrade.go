package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

// UpgradePersistentWorker atomically installs binaryPath into <work_root>/bin/perilea
// (verifying SHA-256) and restarts the remote Worker service without stopping running shims.
func UpgradePersistentWorker(ctx context.Context, opts SSHOptions, binaryPath string) error {
	return upgradePersistentWorker(ctx, opts, binaryPath, 2*time.Minute, 20*time.Second)
}

func upgradeUploadContext(ctx context.Context, transfer, restart time.Duration) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining < transfer+restart {
			// Reserve restart time without consuming more than half of a
			// short caller deadline. Both phases still respect the parent.
			transfer = min(transfer, remaining-min(restart, remaining/2))
		}
	}
	return context.WithTimeout(ctx, transfer)
}

func upgradePersistentWorker(ctx context.Context, opts SSHOptions, binaryPath string, transfer, restart time.Duration) error {
	if err := domain.ValidateSSHTarget(opts.Target); err != nil {
		return err
	}
	if err := domain.ValidateRemoteWorkRoot(opts.WorkRoot); err != nil {
		return err
	}
	uploadCtx, cancelUpload := upgradeUploadContext(ctx, transfer, restart)
	defer cancelUpload()
	source, cleanup, expectedSHA, err := openDistBinary(binaryPath)
	if err != nil {
		return err
	}
	defer cleanup()
	args := []string{opts.WorkRoot, ".perilea-" + domain.NewULID(), expectedSHA}
	if err := deployEphemeralSSH(uploadCtx, opts, ephemeralShellCommand(upgradeUploadScript, args...), source); err != nil {
		return err
	}
	cancelUpload()
	restartCtx, cancelRestart := context.WithTimeout(ctx, restart)
	defer cancelRestart()
	_, err = runEphemeralSSH(restartCtx, opts, ephemeralShellCommand(upgradePersistentScript, args...), nil)
	if err != nil {
		// If SSH failed before the remote trap was installed, the uploaded
		// file still belongs to this attempt. Never sweep other upgrades.
		cleanupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		command := ephemeralShellCommand(`rm -f -- "$1/bin/$2"`, args[0], args[1])
		_, _ = runEphemeralSSH(cleanupCtx, opts, command, nil)
	}
	return err
}

func openDistBinary(binaryPath string) (io.Reader, func(), string, error) {
	// Open without blocking so a FIFO can be rejected by Stat.
	binary, err := os.OpenFile(binaryPath, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, "", fmt.Errorf("open distribution binary: %w", err)
	}
	info, err := binary.Stat()
	if err != nil {
		_ = binary.Close()
		return nil, nil, "", fmt.Errorf("stat distribution binary: %w", err)
	}
	if !info.Mode().IsRegular() {
		_ = binary.Close()
		return nil, nil, "", fmt.Errorf("%w: distribution binary %q is not a regular file", domain.ErrInvalidArgument, binaryPath)
	}
	stamp := distBinaryStamp{info.Size(), info.ModTime().UnixNano(), distBinaryChangeTime(info)}
	var source io.Reader = binary
	cleanup := func() { _ = binary.Close() }
	digest, _ := distBinaryDigests.Load(binaryPath)
	cached, ok := digest.(distBinaryDigest)
	if !ok || cached.stamp != stamp {
		data, err := io.ReadAll(binary)
		_ = binary.Close()
		if err != nil {
			return nil, nil, "", fmt.Errorf("read distribution binary: %w", err)
		}
		cached = distBinaryDigest{stamp: stamp, sha: fmt.Sprintf("%x", sha256.Sum256(data))}
		distBinaryDigests.Store(binaryPath, cached)
		source = bytes.NewReader(data)
		cleanup = func() {}
	}
	return source, cleanup, cached.sha, nil
}

const upgradePrelude = `
umask 077
r=$1
tmp="$r/bin/$2"
expected=$3
mkdir -p -- "$r/bin"
local_tmp=
trap 'rm -f -- "$tmp"; if [ -n "$local_tmp" ]; then rm -f -- "$local_tmp"; fi' 0
trap 'exit 1' HUP INT TERM
if command -v sha256sum >/dev/null 2>&1; then
    hash_binary() { sha256sum "$1"; }
elif command -v shasum >/dev/null 2>&1; then
    hash_binary() { shasum -a 256 "$1"; }
elif command -v python3 >/dev/null 2>&1; then
    hash_binary() { python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$1"; }
else
    printf '%s\n' 'no SHA-256 tool available' >&2
    exit 1
fi
sha_mismatch() {
    printf '%s\n' 'distribution binary SHA-256 mismatch' >&2
    exit 1
}
bin="$r/bin/perilea"
if [ -d "$bin" ]; then
    printf '%s\n' 'distribution binary destination is a directory' >&2
    exit 1
fi
`

const upgradeUploadScript = upgradePrelude + `
actual=
if [ -f "$bin" ] && [ ! -L "$bin" ]; then
    actual=$(hash_binary "$bin") || sha_mismatch
fi
if [ "${actual%% *}" = "$expected" ]; then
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
fi

# Only the separate restart command may change a managed binary.
trap - 0 HUP INT TERM
`

const upgradePersistentScript = upgradePrelude + `
# Revalidate the exact file handed off between SSH sessions.
source="$tmp"
if [ ! -e "$tmp" ]; then source="$bin"; fi
[ -f "$source" ] && [ ! -L "$source" ] || sha_mismatch
actual=$(hash_binary "$source") || sha_mismatch
[ "${actual%% *}" = "$expected" ] || sha_mismatch

# Check the live unit or lock just before
# changing either executable, including on a cache hit.
local_bin="$HOME/.local/bin/perilea"
refuse() {
    printf 'preflight upgrade: %s\n' "$1" >&2
    exit 1
}
unit_property() {
    systemctl --user show perilea-worker.service --property="$1" --value </dev/null
}
managed_path() {
    # Compare directory entries, not inodes. Renaming over a symlink or
    # hard link does not update another name for its old target.
    case "$1" in /*/perilea) ;; *) return 1 ;; esac
    dir=$(cd -P "${1%/*}" && pwd -P) || return 1
    [ "$dir" = "$(cd -P "$r/bin" && pwd -P)" ] && return 0
    [ -f "$local_bin" ] && [ ! -L "$local_bin" ] &&
        [ "$dir" = "$(cd -P "$HOME/.local/bin" && pwd -P)" ]
}
check_service() {
    fix="reinstall perilea-worker.service from $bin or a regular $local_bin"
    mode=$(unit_property KillMode) || refuse "cannot query KillMode; $fix with KillMode=process"
    mode=$(printf '%s\n' "$mode" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
    [ "$mode" = process ] || refuse "KillMode=$mode; $fix with KillMode=process"
    start=$(unit_property ExecStart) || refuse "cannot query ExecStart; $fix"
    case "$start" in
        *'
'*|*'} ; {'*) refuse "ambiguous ExecStart=$start; $fix" ;;
        '{ path='*' ; argv[]='*' }')
            path=${start#'{ path='}
            path=${path%%' ; argv[]='*} ;;
        *) path=$start ;;
    esac
    case "$path" in
        \"*\") path=${path#\"}; path=${path%\"} ;;
        \'*\') path=${path#\'}; path=${path%\'} ;;
    esac
    managed_path "$path" || refuse "unmanaged ExecStart=$path; $fix"
    argv=${start#*' ; argv[]='}
    argv=${argv%%' ; '*}
    case "$argv" in
        "$path worker start --root "*|"$path worker start --root="*) root=${argv#"$path worker start --root"?} ;;
        *) refuse "unverified ExecStart=$start; $fix" ;;
    esac
    case "$root" in
        *[[:space:]]*) refuse "ambiguous ExecStart=$start; $fix" ;;
        /*) [ -d "$root" ] && [ "$root" -ef "$r" ] || refuse "wrong root in ExecStart=$start; $fix" ;;
        *) refuse "invalid root in ExecStart=$start; $fix" ;;
    esac
}

# 75 means contention. Other errors must never authorize signaling.
lock_free() (
    exec 9<>"$r/worker.lock"
    if command -v flock >/dev/null 2>&1; then
        flock -n -E 75 9
    else
        python3 -c 'import fcntl, sys
try:
    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit(75)'
    fi
)
owns_lock() {
    if [ -d "/proc/$pid/fd" ]; then
        for fd in /proc/"$pid"/fd/*; do
            [ "$fd" -ef "$r/worker.lock" ] || continue
            grep -Eq "^lock:.* FLOCK +ADVISORY +WRITE +$pid " "/proc/$pid/fdinfo/${fd##*/}" && return 0
        done
        return 1
    fi
    # Darwin lsof leaves the lock-mode field blank. Require the PID to
    # be the only opener of this file and confirm it still conflicts.
    holders=$(lsof -t "$r/worker.lock") || return 1
    [ "$holders" = "$pid" ] || return 1
    if lock_free; then return 1; else [ "$?" -eq 75 ]; fi
}
check_worker() {
    uncertain="cannot verify worker.pid as the Worker holding $r/worker.lock; inspect the detached Worker"
    pid=$(cat "$r/worker.pid") || refuse "$uncertain"
    case "$pid" in ''|0*|*[!0-9]*) refuse "$uncertain" ;; esac
    root=$(cd -P "$r" && pwd -P) || refuse "$uncertain"
    if [ -d "/proc/$pid" ]; then
        # Preserve argument boundaries and check the running executable.
        for exe in "$bin" "$local_bin" "$root/bin/perilea"; do
            [ "/proc/$pid/exe" -ef "$exe" ] || continue
            for arg in "$r" "$root"; do
                if printf '%s\000' "$exe" worker start --root "$arg" | cmp -s - "/proc/$pid/cmdline"; then
                    owns_lock || refuse "$uncertain"
                    return 0
                fi
            done
        done
        refuse "$uncertain"
    fi
    args=$(ps -ww -p "$pid" -o args=) || refuse "$uncertain"
    for exe in "$bin" "$local_bin" "$root/bin/perilea"; do
        case "$args" in
            "$exe worker start --root $r"|"$exe worker start --root $root")
                lsof -a -p "$pid" -d txt "$exe" >/dev/null || refuse "$uncertain"
                owns_lock || refuse "$uncertain"
                return 0 ;;
        esac
    done
    refuse "$uncertain"
}

# A failed query alone can mean a temporarily inaccessible user manager.
no_user_manager() {
    [ ! -d /run/systemd/system ] && [ -r /proc/1/comm ] || return 1
    IFS= read -r init < /proc/1/comm || return 1
    case "$init" in ""|systemd) return 1 ;; esac
    case "${XDG_CONFIG_HOME:-}" in
      /*) config_home=$XDG_CONFIG_HOME ;;
      *) config_home="${HOME:+$HOME/.config}" ;;
    esac
    case "$config_home" in /*) ;; *) return 1;; esac
    [ -z "${DBUS_SESSION_BUS_ADDRESS:-}" ] && [ ! -e "$runtime/bus" ] &&
        [ ! -e "$runtime/systemd/private" ] || return 1
    for dir in "$config_home/systemd/user" "$runtime/systemd/user" /etc/systemd/user /usr/local/lib/systemd/user /usr/lib/systemd/user; do
        unit="$dir/perilea-worker.service"
        [ ! -e "$unit" ] && [ ! -L "$unit" ] || return 1
    done
}

state=not-found
pid=
case "$(uname -s)" in
Linux)
    case "${XDG_RUNTIME_DIR:-}" in
      /*) runtime=$XDG_RUNTIME_DIR ;;
      *)
        unset XDG_RUNTIME_DIR
        runtime="/run/user/$(id -u)"
        if [ -d "$runtime" ] && [ ! -L "$runtime" ] &&
           [ "$(stat -c "%u:%a" "$runtime" 2>/dev/null)" = "$(id -u):700" ]; then
          export XDG_RUNTIME_DIR="$runtime"
        fi ;;
    esac
    if ! command -v systemctl >/dev/null 2>&1 || ! state=$(unit_property LoadState); then
        no_user_manager || refuse "cannot determine systemd user manager status; check the user bus"
        state=not-found
    fi ;;
Darwin) : ;;
*) refuse "cannot determine remote OS" ;;
esac
case "$state" in
    loaded) check_service ;;
    not-found)
        if lock_free; then :; else
            [ "$?" -eq 75 ] || refuse "cannot probe worker.lock; check flock or python3 and root permissions"
            check_worker
        fi ;;
    *) refuse "unexpected systemd LoadState=$state; inspect or reinstall perilea-worker.service" ;;
esac

# Prepare both copies before changing either name. Keep cleanup armed
# through both renames, including the cached-proxy case.
if [ -f "$local_bin" ] && [ ! -L "$local_bin" ]; then
    local_tmp="$HOME/.local/bin/.perilea-upgrade.$2"
    cp -f -- "$source" "$local_tmp"
    chmod -- 0755 "$local_tmp"
fi
chmod -- 0755 "$source"
if [ "$source" = "$tmp" ]; then mv -f -- "$tmp" "$bin"; fi
if [ -n "$local_tmp" ]; then mv -f -- "$local_tmp" "$local_bin"; fi
trap - 0 HUP INT TERM

if [ "$state" = loaded ]; then
    systemctl --user restart perilea-worker.service
    exit 0
fi
if [ -n "$pid" ]; then
    # Recheck ownership after the binary copies. Wait for the lock, since
    # the process can remain a zombie after releasing it.
    date +%s >/dev/null || refuse "cannot time detached Worker shutdown"
    owns_lock || refuse "$uncertain"
    kill -TERM "$pid" || refuse "cannot stop Worker $pid"
    # Worker shutdown can use ten seconds. Bound the wait by elapsed
    # time even with an expensive flock probe or integer-only sleep.
    deadline=$(($(date +%s) + 16))
    until lock_free; do
        [ "$?" -eq 75 ] && [ "$(date +%s)" -lt "$deadline" ] || refuse "worker.lock did not become available"
        sleep 0.05 2>/dev/null || sleep 1
    done
fi
if command -v setsid >/dev/null 2>&1; then
    setsid "$bin" worker start --root "$r" </dev/null >>"$r/worker.log" 2>&1 &
else
    nohup "$bin" worker start --root "$r" </dev/null >>"$r/worker.log" 2>&1 &
fi
`
