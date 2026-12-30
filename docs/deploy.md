# Deployment and Operations Guide

Runbook for deploying **Perilea** on a Hub host and 1–N Linux GPU Worker hosts (local, persistent, or ephemeral), performing zero-downtime upgrades without killing running training jobs, and diagnosing host issues.

> **Using a coding agent?** Once `perilea skill install` has been run, your agent also carries a condensed operations reference (`skills/perilea/references/ops-and-deploy.md`) and can execute preflight checks, worker registration, backups, and upgrades for you.

---

## 1. Prerequisites

### Hub Host
- **OS**: Linux (recommended for persistent Hub + local Worker) or macOS (local development).
- **Git 2.34+**: Required for `git fetch --no-write-fetch-head`. Older distro Git (e.g., Ubuntu 18.04's Git 2.17) fails snapshot/fetch operations; install a newer Git prefix or run the Hub in a container/toolchain with Git 2.34+.
- **Tools**: `rsync`, passwordless `ssh` (`BatchMode=yes`) to every remote Worker host.
- **Repositories**: Experiment source repos (`experiments.repo_path`) live on the Hub host.

### Non-Interactive SSH Checklist (Persistent & Ephemeral Remote Workers)

Verify the exact SSH account and alias the Hub uses (login-shell profiles often differ from non-interactive SSH):

- **Required**: `rsync`, one SHA-256 tool (`sha256sum`, `shasum`, or `python3`), and a writable work root that permits execution under `bin/` (check for `noexec`, especially on `/tmp`).
  - Leave a new ephemeral work root absent so bootstrap can create and mark it; preflight failures report as `preflight bootstrap`.
  - Ephemeral teardown of an existing root also requires `flock` or `python3` (with `fcntl`) to probe `worker.lock` safely before removing the root.
- **GPU nodes**: `nvidia-smi` and a healthy driver visible to the Worker account.
- **Optional at registration**: `uv` (required for experiments using managed uv environments).

```sh
ssh -T -o BatchMode=yes gpu-server-2 '
  command -v rsync && rsync --version &&
  (command -v sha256sum || command -v shasum || command -v python3)
'
# GPU nodes
ssh -T -o BatchMode=yes gpu-server-2 'nvidia-smi -L'
# uv environments
ssh -T -o BatchMode=yes gpu-server-2 'uv --version'
```

### Persistent Linux Worker Hosts (Local and Remote)
- **`systemd --user` with lingering enabled**:
  ```sh
  loginctl show-user "$USER" -p Linger
  # Must output: Linger=yes
  # If Linger=no, run once as sudoer/admin:
  sudo loginctl enable-linger "$USER"
  ```
  `perilea worker install` refuses to run when `Linger=no` so training jobs are never killed on SSH logout.
- **Remote binary lookup order**: SSH uses executable `<work-root>/bin/perilea` first, then searches non-interactive `PATH`. If installing to `~/.local/bin/perilea`, ensure non-interactive SSH sees it.

---

## 2. Build Release Binaries

From the Perilea source directory:

```sh
VERSION=$(git describe --tags --always --dirty 2>/dev/null || git rev-parse --short HEAD)
VERSION="$VERSION" ./scripts/build-dist.sh linux/amd64
```

Pass multiple targets for mixed architectures (e.g., `linux/amd64 linux/arm64 darwin/arm64`). Verify with:

```sh
shasum -a 256 dist/perilea-linux-amd64
```

Keep `dist/perilea-<os>-<arch>` in the Hub's `--dist-dir` (`~/.perilea/hub/dist` or `PERILEA_DIST_DIR`) for remote upgrades and ephemeral GPU workers.

---

## 3. Deploy the Hub Host

> **Permissions & XDG guards**: Use dedicated Hub and Worker subdirectories (shared roots such as `$HOME` and `/tmp` are refused). Perilea enforces `0700` on roots and `0600` on private files (`hub.db`, Worker PID/lock). Both explicit installers require `Linger=yes`. Relative `XDG_CONFIG_HOME` / `XDG_RUNTIME_DIR` values are ignored; defaults are `$HOME/.config` for user units and `/run/user/<uid>` (only when user-owned with mode `0700`).

### 3.1 Install Binary and Stage Distribution Dir

For a first install (for upgrades, use the atomic replacement flow in [Section 7](#7-zero-downtime-upgrades-and-rollback)):

```sh
export PATH="$HOME/.local/bin:$PATH"
mkdir -p ~/.local/bin
install -m 0755 dist/perilea-linux-amd64 ~/.local/bin/perilea
perilea --version

umask 077
mkdir -p ~/.perilea/hub/dist
cp dist/perilea-linux-amd64 ~/.perilea/hub/dist/perilea-linux-amd64
```

### 3.2 Start Hub and Local Worker

Having a local Worker on the Hub host is recommended (and required for `scope: plan` fan-in report steps).

**Option A — Single command (`perilea up`)**:

```sh
perilea up --dist-dir "$HOME/.perilea/hub/dist" --json
perilea health
perilea status
```

On Linux with `systemd --user`, `perilea up` installs missing units and reuses verified existing units (checking fragment path, effective `ExecStart`, roots, and `KillMode=process`). Omit `--dist-dir` on later restarts (`perilea up --restart`) to retain the installed setting even if shell `PATH` changed. Without systemd, `up` falls back to detached processes (check its reported mode).

**Option B — Explicit `systemd --user` installers**:

Run from a shell whose `PATH` includes Git 2.34+, `uv`, `rsync`, and `ssh` (captured into the generated units):

```sh
# 1. Local Worker (writes ~/.config/systemd/user/perilea-worker.service with KillMode=process)
perilea worker install --root "$HOME/.perilea/worker" --json

# 2. Hub (writes ~/.config/systemd/user/perilea-hub.service with KillMode=process)
perilea hub install --dist-dir "$HOME/.perilea/hub/dist" --json

# 3. Verify and register local node
perilea health
perilea node register "$(hostname -s)" --mode local --work-root "$HOME/.perilea/worker"
perilea status
```

Both `worker install` and `hub install` are idempotent and refuse to overwrite an existing unit with different settings. If `uv` is missing from `PATH` but `$HOME/.local/bin/uv` exists, `worker install` appends `$HOME/.local/bin` automatically.

<details>
<summary>Optional: Daily automated Hub backup timer (<code>systemd --user</code>)</summary>

Create a private archive directory (`install -d -m 0700 "$HOME/perilea-backups"`) and save these two units under `~/.config/systemd/user/`:

`perilea-backup.service`

```ini
[Unit]
Description=Back up the Perilea Hub ledger and code store
After=perilea-hub.service

[Service]
Type=oneshot
UMask=0077
WorkingDirectory=%h/perilea-backups
ExecStart=%h/.local/bin/perilea backup
```

`perilea-backup.timer`

```ini
[Unit]
Description=Run the Perilea Hub backup daily

[Timer]
OnCalendar=*-*-* 03:00:00
Persistent=true

[Install]
WantedBy=timers.target
```

Test once and enable:

```sh
systemctl --user daemon-reload
systemctl --user start perilea-backup.service
journalctl --user -u perilea-backup.service -n 20
systemctl --user enable --now perilea-backup.timer
systemctl --user list-timers perilea-backup.timer
```

Keep a verified copy off the Hub host. Manage retention and back up run outputs separately.

</details>

---

## 4. Add a Persistent Remote GPU Worker

On a persistent remote GPU host (e.g., `gpu-server-2`):

1. **Copy the binary safely** (from Hub/workstation in Bash) and verify non-interactive `PATH`:
   ```sh
   stage=$(ssh -T gpu-server-2 'umask 077 && mktemp -d /tmp/perilea.XXXXXXXX') &&
   [[ $stage =~ ^/tmp/perilea[.][[:alnum:]]{8}$ ]] &&
   scp dist/perilea-linux-amd64 "gpu-server-2:$stage/perilea" &&
   ssh -T gpu-server-2 "
     mkdir -p \"\$HOME/.local/bin\" &&
     install -m 0755 '$stage/perilea' \"\$HOME/.local/bin/perilea\" &&
     rm '$stage/perilea' && rmdir '$stage'
   "
   ssh -o BatchMode=yes gpu-server-2 'command -v perilea && perilea --version'
   ```
   If non-interactive SSH cannot resolve `perilea`, either fix its `PATH` or install directly to `<work-root>/bin/perilea` and invoke that path in step 2.

2. **Confirm `Linger=yes` and install the Worker service** (ensure `PATH` includes `uv`, `rsync`, `nvidia-smi`, and `perilea`):
   ```sh
   ssh gpu-server-2 '
     loginctl show-user "$USER" -p Linger &&
     "$HOME/.local/bin/perilea" worker install --root "$HOME/.perilea/worker" --json
   '
   ```

3. **Register the node from the Hub host**:
   ```sh
   REMOTE_ROOT=$(ssh -o BatchMode=yes gpu-server-2 'printf %s "$HOME/.perilea/worker"')
   perilea node register gpu-server-2 \
     --mode persistent \
     --ssh-target gpu-server-2 \
     --work-root "$REMOTE_ROOT"
   perilea node list
   perilea status
   ```

4. **Optional — cap concurrent GPU runs on RAM-constrained nodes** (measure peak system RAM per run first; `0` removes the cap):
   ```sh
   perilea node update gpu-server-2 --max-gpu-runs 2
   ```

---

## 5. Ephemeral Remote GPU Workers (Cloud / Rented GPUs)

For short-lived GPU instances without installing systemd units:

1. Complete the non-interactive SSH checklist in [Section 1](#1-prerequisites) (including `flock` or `python3` with `fcntl` for safe teardown) and ensure `perilea-<os>-<arch>` exists in the Hub's `--dist-dir`.
2. **Register** (Hub uploads, SHA-256 verifies, and starts a detached Worker automatically):
   ```sh
   perilea node register cloud-a100 --mode ephemeral --ssh-target ubuntu@203.0.113.10
   ```
3. **Teardown** when finished (drains, pulls selected artifacts, and cleans up the remote root):
   ```sh
   perilea node teardown cloud-a100 --policy pull_best
   ```
   - `--policy`: `pull_best` (default — pinned artifacts + logical basenames containing `best` case-insensitively, regardless of score), `pull_all`, `pull_pinned`, or `none`.
   - Even `none` preserves active downstream inputs and core outputs of succeeded runs; other remote-only files can be lost.
   - Teardown refuses to remove the node if active runs remain or artifact collection fails.

---

## 6. Connecting Clients, Skills, and MCP

- **Local CLI on Hub host**: `perilea status` connects to `~/.perilea/hub/hub.sock` automatically (override via `PERILEA_HOME` or `--hub-home`).
- **Remote CLI from laptop**: `ssh <hub-host> perilea <cmd> --json`.
  - Note: `perilea checkout` and `perilea artifact fetch --out` write to the host where the `perilea` CLI executes.
- **Bundled Agent Skill**: `perilea skill install` (auto-detects Antigravity, Codex, `.agents`; use `--dir ~/.claude/skills` for Claude Code).
- **MCP over stdio**:
  - Local agent on Hub host: `perilea mcp`
  - Remote MCP client (laptop IDE/agent): `ssh <hub-host> perilea mcp`
  - Security: Prefer Unix sockets or SSH. `perilea mcp --hub http://...` sends cleartext traffic without authentication — never expose it on an untrusted network.

---

## 7. Zero-Downtime Upgrades and Rollback

With effective `KillMode=process`, detached `perilea shim` processes survive Hub and Worker restarts. Schedule a maintenance window for incompatible changes.

### 7.1 Back Up Hub and Current Binary First

```sh
perilea backup --out "$HOME/perilea-backup-$(date +%Y%m%d-%H%M%S).tar.gz" --json
install -m 0755 "$(command -v perilea)" "$HOME/perilea-previous"
```

The backup archive contains a consistent snapshot of `hub.db`, `code.bundle` (when refs exist), and `manifest.json` (recording `schema_version`). A successful backup replaces an existing `--out` atomically; a failed backup leaves it untouched.

### 7.2 Upgrade Hub, Persistent Workers, and Bundled Skill

Stage each binary on its destination filesystem before renaming, repeat for every Worker platform in `--dist-dir`, then restart and upgrade:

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

- For a Hub without a local Worker, restart its verified Hub unit instead of running `up --restart`.
- `perilea node upgrade --all` attempts every non-retired persistent remote node, reports successes, and exits nonzero if any fail (`failures` in `--json`). Resolve failures before running `perilea skill install`.

### 7.3 Verify Live Versions

`perilea health`, `node list`, and `status` confirm Hub version and node health, not the live Worker binary. Verify both the SSH proxy and the running Linux systemd Worker process directly:

```sh
# 1. Hub and cluster state
perilea health && perilea node list && perilea status

# 2. Remote SSH proxy binary
ssh -T -o BatchMode=yes gpu-server-2 '
  r="$HOME/.perilea/worker"
  if [ -x "$r/bin/perilea" ]; then exec "$r/bin/perilea" version; fi
  exec perilea version
'

# 3. Remote live systemd Worker executable (even if on-disk file changed)
ssh -T -o BatchMode=yes gpu-server-2 '
  systemctl --user show perilea-worker.service -p KillMode -p ExecStart &&
  pid=$(systemctl --user show perilea-worker.service -p MainPID --value) &&
  [ "$pid" -gt 0 ] && "/proc/$pid/exe" version
'
```

<details>
<summary>Upgrade safety checks (remote systemd vs detached Workers)</summary>

- Remote upgrades manage `<work-root>/bin/perilea` and an existing non-symlink `~/.local/bin/perilea`.
- Before replacing binaries or restarting, the Hub checks the loaded unit's effective `KillMode=process` and `ExecStart`. An unmanaged path (such as `/usr/local/bin/perilea`) causes refusal even if the SSH proxy already matches — inspect the unit/overrides, fix or reinstall from a managed path, then retry. Never restart a unit with unsafe kill settings while runs are active.
- If the systemd user bus cannot be queried, restore user-bus access before retrying.
- With no `systemctl` or a confirmed absent unit, detached upgrades require `flock` or `python3` to probe `worker.lock`. A held lock requires verifying the Worker command, root, and lock ownership via Linux procfs or `ps`/`lsof`; investigate any identity failure before retrying.

</details>

<details>
<summary>Schema migration notes (v2 → v3 → v4) and symlinked datasets</summary>

- **Symlinked datasets**: Manifest hashes include entry kind (`symlink:`), so datasets containing symlinks receive new hashes (symlink-free datasets are unchanged). Upgrade Workers alongside the Hub, pause new submissions during transition, and resubmit any pre-upgrade queued run referencing a symlinked dataset.
- **Schema v3 (one-way migration)**: First start of a v3 Hub migrates the ledger once; v2 binaries refuse it afterward. Take a pre-upgrade backup before that first start (a post-migration backup cannot restore v2). Verify backups cover needed code refs and preserve outputs separately.
- **Schema v4 (on-demand downgrade fence)**: Upgrading leaves a v3 ledger at v3 until the first live saved plan uses `--scratch`, nonempty `arms[].steps`, or `uses: run:<id>:<artifact>` (dry runs do not upgrade). Once moved to v4, v3-only binaries refuse the ledger and the version is never lowered. Back up before the first such submission if you want a rollback path.

</details>

<details>
<summary>Ledger rollback procedure (e.g., v3 → v2 or v4 → v3)</summary>

Ledger rows written after the backup will be lost, and the restored ledger will not know about runs started after the backup.

1. Suspend submissions, reconcile active runs, verify effective kill modes, and stop the Hub (`systemctl --user stop perilea-hub.service`, or `perilea down` for detached services).
2. Restore previous binaries (including all Worker platforms in `--dist-dir`):
   ```sh
   replace_binary "$HOME/perilea-previous" "$HOME/.local/bin/perilea"
   replace_binary "$HOME/perilea-previous" "$HOME/.perilea/hub/dist/perilea-linux-amd64"
   ```
3. Move the newer ledger files aside and extract `hub.db` from `$BACKUP`:
   ```sh
   HUB_HOME="$HOME/.perilea/hub"
   OLD_DIR="$HUB_HOME/ledger-before-rollback-$(date +%Y%m%d-%H%M%S)"
   mkdir "$OLD_DIR"
   for f in hub.db hub.db-wal hub.db-shm; do
     [ ! -e "$HUB_HOME/$f" ] || mv "$HUB_HOME/$f" "$OLD_DIR/"
   done
   tar -xzf "$BACKUP" -C "$HUB_HOME" hub.db
   ```
4. Verify `code.git` matches the restored ledger: all required refs must exist **and** no newer immutable variant or plan refs may exist ahead of the restored ledger (an occupied next revision ref blocks future snapshots/backups). If newer refs exist, move live `code.git` aside, restore from the backup's `code.bundle`, and verify artifacts separately before resuming writes.
5. Restart services (`systemctl --user restart perilea-worker.service perilea-hub.service`, or `perilea up` for detached services), restore matching remote Worker binaries using the previous version's supported procedure, and verify live versions.

</details>

---

## 8. Troubleshooting

| Symptom | Likely Cause | Fix |
| :--- | :--- | :--- |
| `git fetch --no-write-fetch-head` fails on Hub | Hub Git is older than 2.34 (e.g., 2.17) | Install Git 2.34+, run `systemctl --user edit perilea-hub.service` to set `Environment=PATH=...` with its `bin` first, and restart (or run Hub in a container with Git 2.34+). `up` reuses verified units with `KillMode=process`. |
| `perilea worker install` fails with linger error | `Linger=no` for current user | Run `sudo loginctl enable-linger "$USER"` and re-run `perilea worker install`. |
| Remote preflight fails (`perilea: command not found`) | Non-interactive SSH skips `~/.bashrc` | Install `<work-root>/bin/perilea` or add `~/.local/bin` to non-interactive SSH `PATH`. |
| `uv` or `nvidia-smi` missing inside runs/probes | `systemd --user` unit captured incomplete `PATH` or lacks CUDA library paths | Inspect `systemctl --user cat perilea-worker.service`; add `Environment=PATH=...` / `LD_LIBRARY_PATH` via `systemctl --user edit perilea-worker.service` and restart. |
| GPU node unexpectedly shows 0 GPUs | `nvidia-smi` or `--query-compute-apps` errored (Worker hides GPUs conservatively on query failure) | Run `nvidia-smi --query-gpu=index,uuid --format=csv,noheader` and `nvidia-smi --query-compute-apps=gpu_uuid,pid --format=csv,noheader` as the Worker user to inspect NVML health. |
| Co-scheduled GPU runs OOM with `gpu_memory_mib` | `gpu_memory_mib` is accounting-based reservation, not hardware VRAM enforcement | Leave `gpu_memory_mib` unset (exclusive) for long/unprofiled training; reserve conservative headroom when sharing (eval, smoke, profiled jobs). |
| Disk filling up on Worker or Hub | Old scratch runs, superseded attempts, or unpinned checkpoints | Filters intersect (require positive age, `--smoke`, `--superseded`, or `--run-outputs`; never combine `--smoke` and `--run-outputs`). Preview `perilea gc --smoke --older-than 14d --dry-run`, `--superseded --older-than 14d --dry-run`, and `--run-outputs --dry-run` (remote `--run-outputs` previews show as protected, though live cleanup can delete them). Pin key checkpoints with `perilea artifact pin <run>:<name>`, then run without `--dry-run`. |
