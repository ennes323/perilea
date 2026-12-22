# Deployment and Operations Guide

This runbook covers deploying **Perilea** on a persistent Hub host and one or more Linux GPU Worker hosts (persistent or ephemeral), upgrading binaries without killing running training jobs, and diagnosing common host issues.

---

## 1. Prerequisites

### Hub Host
- **OS**: Linux (recommended for persistent Hub + local Worker) or macOS (local development).
- **Git 2.34+**: Required for `git fetch --no-write-fetch-head`. Older distro Git (for example Ubuntu 18.04's Git 2.17) will fail snapshot/fetch operations. If the host OS ships older Git, install a newer Git binary in a custom prefix or run the Hub inside a container/toolchain environment that provides Git 2.34+.
- **Tools**: `rsync`, `ssh` client configured for passwordless `BatchMode=yes` access to every remote Worker host.
- **Repository location**: Experiment source repos (`experiments.repo_path`) live on the Hub host.

### Non-interactive SSH checklist for persistent and ephemeral Workers

Check the account and SSH alias the Hub uses. Login shell settings can differ from the environment available to a non-interactive command.

- **Required** for remote deployment and upgrades are `rsync`, one SHA-256 tool (`sha256sum`, `shasum` or `python3`), and a writable work root that permits execution under `bin/`. Check for `noexec`, especially on `/tmp`. Ephemeral bootstrap tests these prerequisites before upload or startup and reports failures as `preflight bootstrap`. Leave a new ephemeral root absent so bootstrap can create and mark it.
- **GPU nodes** need `nvidia-smi` and a working driver visible to the Worker account.
- **Optional** at registration, `uv` is required for experiments that use uv environments.

```sh
ssh -T -o BatchMode=yes gpu-server-2 '
  command -v rsync && rsync --version &&
  (command -v sha256sum || command -v shasum || command -v python3)
'
# For GPU nodes
ssh -T -o BatchMode=yes gpu-server-2 'nvidia-smi -L'
# For uv environments
ssh -T -o BatchMode=yes gpu-server-2 'uv --version'
```

### Persistent Linux Worker Hosts (Local and Remote)
- **systemd user manager with lingering enabled**:
  ```sh
  loginctl show-user "$USER" -p Linger
  # Must output: Linger=yes
  # If Linger=no, run once as an admin / sudoer:
  sudo loginctl enable-linger "$USER"
  ```
  `perilea worker install` refuses to run when `Linger=no` so training jobs are not killed on SSH logout.
- **Persistent remote binary**. SSH uses executable `<work-root>/bin/perilea` first, then searches the non-interactive `PATH`. When installing to `~/.local/bin/perilea`, include that directory in the SSH environment and check the path from the Hub.

---

## 2. Build Release Binaries

From the `perilea` repository:

```sh
VERSION=$(git describe --tags --always --dirty 2>/dev/null || git rev-parse --short HEAD)
VERSION="$VERSION" ./scripts/build-dist.sh linux/amd64
```

Pass multiple targets if you run mixed architectures (for example `linux/amd64 linux/arm64 darwin/arm64`). Verify the build:

```sh
shasum -a 256 dist/perilea-linux-amd64
```

Keep `dist/perilea-<os>-<arch>` on the Hub host (under `~/.perilea/hub/dist` or a directory pointed to by `PERILEA_DIST_DIR` / `--dist-dir`) if you plan to launch ephemeral remote Workers.

---

## 3. Deploy the Hub Host

Use dedicated Hub and Worker roots. Perilea restricts these directories to the owner (`0700`) and private files such as the ledger, Worker PID and lock to `0600`. Shared roots such as `$HOME` and `/tmp` are refused. Use a separate subdirectory for each service. Both explicit installers require `Linger=yes`. An absolute `XDG_CONFIG_HOME` replaces the default configuration directory for user units.

### 3.1 Install the Binary

For a first installation, put `$HOME/.local/bin` first on PATH. Use the atomic replacement procedure in section 7 for upgrades.

```sh
export PATH="$HOME/.local/bin:$PATH"
mkdir -p ~/.local/bin
install -m 0755 dist/perilea-linux-amd64 ~/.local/bin/perilea
perilea --version
```

### 3.2 Install and Start the Local Worker Service

If the Hub host also executes runs (recommended — required for `scope: plan` fan-in report steps):

```sh
perilea worker install --root "$HOME/.perilea/worker" --json
```

What `perilea worker install` does:
- Verifies `systemd --user` is reachable and `Linger=yes`.
- Writes `~/.config/systemd/user/perilea-worker.service` with `KillMode=process` and the installer's absolute `PATH` entries.
- Enables and starts the service idempotently (refuses to overwrite an existing unit with different settings).

Check the service:

```sh
systemctl --user status perilea-worker.service
```

### 3.3 Install and Start the Hub Service

`perilea hub install` writes `~/.config/systemd/user/perilea-hub.service` with `KillMode=process` and the installer's `PATH`, then enables and starts it. It refuses to replace a unit that differs. Run it from a shell whose `PATH` contains Git 2.34+, `uv`, `rsync`, and `ssh`.

```sh
umask 077
mkdir -p ~/.perilea/hub/dist
cp dist/perilea-linux-amd64 ~/.perilea/hub/dist/perilea-linux-amd64
perilea hub install --dist-dir "$HOME/.perilea/hub/dist" --json
```

Alternatively, `perilea up` starts both services and registers the local node. On systemd it installs missing units and reuses installed units after checking their fragment paths, effective `ExecStart` binary, service roots and effective `KillMode=process`. An explicit `--dist-dir` must match the installed Hub setting. Omit it to retain that setting even if your shell PATH has changed. `up --restart` restarts both verified services. Explicit `hub install` and `worker install` still require matching unit contents. Without systemd, `up` can use detached processes. Check its reported mode.

Verify the Hub socket and register the local Worker:

```sh
perilea health
perilea node register "$(hostname -s)" --mode local --work-root "$HOME/.perilea/worker"
perilea status
```

---

## 4. Add a Persistent Remote GPU Worker

On the **remote GPU host** (for example `gpu-server-2`):

1. Copy the binary and ensure non-interactive SSH can find it:
   ```sh
   # From the Hub or workstation in Bash. mktemp creates a private 0700 directory.
   stage=$(ssh -T gpu-server-2 'umask 077 && mktemp -d /tmp/perilea.XXXXXXXX') &&
   [[ $stage =~ ^/tmp/perilea[.][[:alnum:]]{8}$ ]] &&
   scp dist/perilea-linux-amd64 "gpu-server-2:$stage/perilea" &&
   ssh -T gpu-server-2 "
     mkdir -p \"\$HOME/.local/bin\" &&
     install -m 0755 '$stage/perilea' \"\$HOME/.local/bin/perilea\" &&
     rm '$stage/perilea' && rmdir '$stage'
   "
   ```
   Test non-interactive `PATH` from the Hub host:
   ```sh
   ssh -o BatchMode=yes gpu-server-2 'command -v perilea && perilea --version'
   ```
   If the command resolves to another binary or fails, correct the SSH account’s non-interactive `PATH` or install directly under `<work-root>/bin/perilea` and use that absolute path in step 2.

2. Confirm `Linger=yes` and install the Worker service on the remote host (run inside a shell whose `PATH` includes `uv`, `rsync`, `nvidia-smi`, and `perilea` so `worker install` captures them into the unit):
   ```sh
   ssh gpu-server-2 '
     loginctl show-user "$USER" -p Linger &&
     "$HOME/.local/bin/perilea" worker install --root "$HOME/.perilea/worker" --json
   '
   ```

3. Register the remote node from the **Hub host**:
   ```sh
   REMOTE_ROOT=$(ssh -o BatchMode=yes gpu-server-2 'printf %s "$HOME/.perilea/worker"')
   perilea node register gpu-server-2 \
     --mode persistent \
     --ssh-target gpu-server-2 \
     --work-root "$REMOTE_ROOT"
   ```

4. Check registration and GPU counts. Use the SSH checklist for tool detection and section 7 for live versions:
   ```sh
   perilea node list
   perilea status
   ```
5. For a node with shared GPUs and little system RAM, measure the peak RAM of one run. Then set the limit before you submit shared runs (`0` removes it):
   ```sh
   perilea node update gpu-server-2 --max-gpu-runs 2
   ```

---

## 5. Ephemeral Remote GPU Workers (Optional)

For short-lived cloud/rented GPU instances where you do not want to install systemd units:

1. Complete the non-interactive SSH checklist in section 1. Ensure `perilea-<os>-<arch>` for the remote target exists in the Hub's `--dist-dir` (`~/.perilea/hub/dist` or `PERILEA_DIST_DIR`).
2. Register the ephemeral node (Hub uploads and SHA-256 verifies the binary and starts a detached Worker automatically):
   ```sh
   perilea node register cloud-a100 --mode ephemeral --ssh-target ubuntu@203.0.113.10
   ```
3. When finished, drain, collect artifacts, and clean up the remote directory safely:
   ```sh
   perilea node teardown cloud-a100 --policy pull_best
   ```
   `pull_best` (default) selects pinned artifacts and logical basenames containing “best” case-insensitively, regardless of score. Even `none` retains requirements for active downstream inputs and core outputs of successful runs. Other remote-only copies can be lost.

   (`--policy` supports `pull_best`, `pull_all`, `pull_pinned`, or `none`. Teardown refuses to remove the node if active runs remain or artifact collection fails.)

---

## 6. Connecting Clients and MCP

- **Local CLI on Hub host**: `perilea status` uses `~/.perilea/hub/hub.sock` automatically (override with `PERILEA_HOME` or `--hub-home`).
- **Remote CLI from laptop**: run `ssh <hub-host> perilea <cmd> --json`.
  - Note: `perilea checkout` and `perilea artifact fetch --out` write to the host where the `perilea` CLI runs.
- **MCP over stdio**: Prefer the local Unix socket or SSH. `perilea mcp --hub http://...` sends Hub traffic in cleartext without built-in authentication. Never expose that endpoint on an untrusted network.
  - Local agent on Hub host: command `perilea mcp`
  - Remote MCP client (e.g., laptop IDE/agent): command `ssh <hub-host> perilea mcp`

---

## 7. Upgrades and rollback

The independent Worker shim can survive a daemon restart with effective `KillMode=process`. Check overrides before restarting either service. Schedule a maintenance window for incompatible changes.

**Datasets containing symlinks** now get new computed manifest hashes because the hash includes the entry kind (`symlink:`). Symlink-free datasets keep the same hashes. Upgrade Workers alongside the Hub and resubmit any pre-upgrade queued run referencing a symlinked dataset. Stop new submissions during the transition.

### 7.1 Back Up the Hub First

```sh
perilea backup --out "$HOME/perilea-backup-$(date +%Y%m%d-%H%M%S).tar.gz" --json
```

The archive holds a consistent copy of `hub.db`, a `code.bundle` of the code store when it has refs, and `manifest.json`.

Ledger schema v3 is a one-way migration. The first start of a Hub with schema v3 migrates the ledger once. After that start, a v2 binary refuses to open the ledger. Take the backup before that first start. A post-migration backup cannot restore v2. Preserve needed outputs separately and verify the backup covers required code refs, including temporary smoke refs that may be collected.

Keep a copy of the current binary. You need it to go back:

```sh
install -m 0755 "$(command -v perilea)" "$HOME/perilea-previous"
```

### 7.2 Upgrade the Hub, Then Persistent Workers

For the Linux amd64 installation above, use the same executable path as the installed units. Stage each file on its destination filesystem before renaming. Repeat the distribution update for each Worker platform with its matching build. For a Hub without a local Worker, restart just its verified Hub unit instead of running `up`.

```sh
set -eu
replace_binary() (
  stage=$(mktemp -d "$(dirname "$2")/perilea.XXXXXXXX")
  install -m 0755 "$1" "$stage/perilea"
  mv "$stage/perilea" "$2"
  rmdir "$stage"
)
replace_binary dist/perilea-linux-amd64 "$HOME/.local/bin/perilea"
replace_binary dist/perilea-linux-amd64 "$HOME/.perilea/hub/dist/perilea-linux-amd64"
perilea up --restart --json
perilea node upgrade --all --json
perilea skill install
```

Remote upgrades manage `<work-root>/bin/perilea` and an existing regular `~/.local/bin/perilea` that is not a symlink. Before replacing either binary or restarting the service, the Hub checks the loaded unit’s effective `KillMode=process` and `ExecStart`. An independent `/usr/local/bin/perilea` in `ExecStart` causes refusal even if the SSH proxy already reports the desired version. Inspect the unit and its overrides, correct the effective settings or reinstall from a managed path, then retry. The installer refuses to overwrite a different unit. Avoid restarting a unit with unsafe kill settings while runs are active.

If the systemd user manager cannot be queried, restore access to the user bus before retrying. With no `systemctl` or a confirmed absent unit, detached upgrades need `flock` or Python 3 to probe `worker.lock`. A free lock makes a stale `worker.pid` irrelevant. A held lock requires proof of the Worker command, root and lock ownership through Linux procfs or `ps` and `lsof`. Investigate any identity failure before retrying.

Check the SSH proxy and the running systemd Worker separately on Linux. Substitute the registered work root for the example below. The second command runs the version subcommand against the executable of the service’s current main process, even if its on-disk file has been replaced.

```sh
# SSH proxy selected by the Hub
ssh -T -o BatchMode=yes gpu-server-2 '
  r="$HOME/.perilea/worker"
  if [ -x "$r/bin/perilea" ]; then exec "$r/bin/perilea" version; fi
  exec perilea version
'
# Service configuration and live Worker executable
ssh -T -o BatchMode=yes gpu-server-2 '
  systemctl --user show perilea-worker.service -p KillMode -p ExecStart &&
  pid=$(systemctl --user show perilea-worker.service -p MainPID --value) &&
  [ "$pid" -gt 0 ] && "/proc/$pid/exe" version
'
```

A node upgrade fails when the restarted Worker reports a version that differs from the Hub version. Check the `ExecStart` path of `perilea-worker.service` on that node and the binary in the Hub's `dist` directory. `perilea node upgrade --all` tries every non-retired persistent remote node even when one fails, prints the successful results, and exits with a nonzero status and each failed node's error. With `--json`, the failed nodes are in `failures`. Resolve any failures before updating skills.

Check Hub version with `health`, node names and state with `node list`, and GPU counts and active runs with `status`. These commands do not establish the running Worker version. Use the live process check above.

```sh
perilea health
perilea node list
perilea status
```

To go back from a v3 ledger to the v2 backup:

1. Suspend submissions, reconcile active runs and verify effective kill modes. Stop the Hub with `systemctl --user stop perilea-hub.service`. For detached services use `perilea down` and confirm both daemons stopped.
2. Restore the previous binaries using the helper above in the same shell, including matching builds for other platforms.
   ```sh
   replace_binary "$HOME/perilea-previous" "$HOME/.local/bin/perilea"
   replace_binary "$HOME/perilea-previous" "$HOME/.perilea/hub/dist/perilea-linux-amd64"
   ```
3. Move the v3 ledger files aside. Then put the `hub.db` of the backup in their place. Set `BACKUP` to the path of the archive that you made before the upgrade:
   ```sh
   HUB_HOME="$HOME/.perilea/hub"
   mkdir "$HUB_HOME/ledger-v3"
   for f in hub.db hub.db-wal hub.db-shm; do
     [ ! -e "$HUB_HOME/$f" ] || mv "$HUB_HOME/$f" "$HUB_HOME/ledger-v3/"
   done
   tar -xzf "$BACKUP" -C "$HUB_HOME" hub.db
   ```
4. Verify the existing `code.git` still contains all required refs. Restore missing code from `code.bundle` if available and verify artifacts separately.
5. Restart the restored services. For the two installed units above use `systemctl --user restart perilea-worker.service perilea-hub.service`. For detached services use `perilea up`. Restore matching remote Worker binaries using the previous version’s supported upgrade procedure and verify live versions.

Ledger rows written after the backup are gone. The old ledger does not know the runs that started after the backup.

---

## 8. Troubleshooting

| Symptom | Likely Cause | Fix |
| :--- | :--- | :--- |
| `git fetch --no-write-fetch-head` fails on Hub | Hub host Git is older than 2.34 (e.g., 2.17) | Install Git 2.34+, run `systemctl --user edit perilea-hub.service`, set `[Service]` `Environment=PATH=...` with its `bin` first, and restart the unit (or run Hub in a container with Git 2.34+). Explicit installs refuse differing unit contents. `up` reuses verified units and requires effective `KillMode=process` |
| `perilea worker install` fails with linger error | `Linger=no` for current user | Run `sudo loginctl enable-linger "$USER"` and re-run `perilea worker install` |
| Remote node preflight fails (`perilea: command not found`) | Non-interactive SSH does not load `~/.bashrc` | Install `<work-root>/bin/perilea` or ensure non-interactive `PATH` includes `~/.local/bin` |
| `uv` or `nvidia-smi` missing inside runs/probes | `systemd --user` unit captured an incomplete `PATH` or lacks CUDA library paths | Check `systemctl --user cat perilea-worker.service`; set `Environment=PATH=...` / `LD_LIBRARY_PATH` with `systemctl --user edit perilea-worker.service` if needed, then restart |
| GPU node shows 0 GPUs unexpectedly | `nvidia-smi` failed or `--query-compute-apps` errored (Worker hides GPUs conservatively on query failure) | Run `nvidia-smi --query-gpu=index,uuid --format=csv,noheader` and `nvidia-smi --query-compute-apps=gpu_uuid,pid --format=csv,noheader` as the worker user to inspect NVML health |
| Co-scheduled GPU runs OOM when using `gpu_memory_mib` | `gpu_memory_mib` is accounting-based reservation, not hardware VRAM enforcement | Leave `gpu_memory_mib` unset (exclusive mode) for long/unprofiled training; use sharing only with conservative VRAM headroom (e.g., eval, smoke, profiled jobs) |
| Disk filling up on Worker or Hub | Old scratch runs, superseded attempts, or unpinned checkpoints | Filters intersect. Supply a positive age, `--smoke` or `--superseded`. Preview `perilea gc --smoke --older-than 14d --dry-run` and `perilea gc --superseded --older-than 14d --dry-run` separately, pin key checkpoints via `perilea artifact pin <run>:<name>`, then run without `--dry-run` |
