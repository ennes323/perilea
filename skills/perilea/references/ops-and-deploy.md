# Perilea Cluster Operations & Deployment Reference

Load this reference when installing, configuring, backing up, upgrading, rolling back, or troubleshooting Perilea Hubs and Workers (local, persistent remote, or ephemeral cloud GPUs).

## 1. Host Prerequisites & Preflight Checks

- **Hub host**: Linux (recommended) or macOS; **Git 2.34+** (required for `git fetch --no-write-fetch-head`), `rsync`, passwordless `ssh` (`BatchMode=yes`) to remote Workers. Experiment repos (`experiments.repo_path`) live on the Hub host.
- **Remote Workers (persistent & ephemeral)** — verify over non-interactive SSH (`ssh -T -o BatchMode=yes <host> ...`):
  - Required: `rsync`, SHA-256 tool (`sha256sum`, `shasum`, or `python3`), writable work root permitting execution under `bin/` (watch for `noexec`, especially `/tmp`).
  - Ephemeral Workers: leave a new work root absent so bootstrap can create/mark it; teardown of an existing root also requires `flock` or `python3` (`fcntl`) to probe `worker.lock`.
  - GPU nodes: `nvidia-smi -L` visible to the Worker account.
  - Managed Python envs: `uv --version` (optional at registration, required for uv experiments).
- **Persistent Linux Workers**: `systemd --user` with `Linger=yes` (`loginctl show-user "$USER" -p Linger`; enable once via `sudo loginctl enable-linger "$USER"`). `worker install` refuses `Linger=no`.
- **Remote binary lookup order**: `<work-root>/bin/perilea` first, then non-interactive SSH `PATH`.
- **Permissions & XDG guards**: Dedicated Hub and Worker subdirectories (`0700` dirs, `0600` private files); shared roots (`$HOME`, `/tmp`) are refused. Relative `XDG_CONFIG_HOME` / `XDG_RUNTIME_DIR` are ignored (defaults: `$HOME/.config` and user-owned `0700` `/run/user/<uid>`).

## 2. Hub & Local Worker Setup

Build or cross-compile release binaries (`VERSION=<ver> ./scripts/build-dist.sh linux/amd64 ...`) and place `perilea-<os>-<arch>` into the Hub's `--dist-dir` (default `~/.perilea/hub/dist` or `$PERILEA_DIST_DIR`).

```sh
# Quickest: starts Hub + local Worker and registers local node
# Uses verified systemd --user units when available (KillMode=process), else detached processes
perilea up --dist-dir "$HOME/.perilea/hub/dist" --json
perilea health --json
perilea status --json
```

For explicit `systemd --user` unit installation (run from a shell whose `PATH` contains Git 2.34+, `uv`, `rsync`, `ssh`):

```sh
perilea worker install --root "$HOME/.perilea/worker" --json
perilea hub install --dist-dir "$HOME/.perilea/hub/dist" --json
perilea node register "$(hostname -s)" --mode local --work-root "$HOME/.perilea/worker" --json
```

- Both installers are idempotent and refuse to overwrite differing unit contents.
- A local Worker on the Hub host is required for `scope: plan` fan-in steps.
- Omit `--dist-dir` on `perilea up --restart` to retain the installed Hub unit's `--dist-dir`.

## 3. Persistent Remote GPU Worker

1. Stage and copy the binary safely into `$HOME/.local/bin/perilea` (or `<work-root>/bin/perilea`) via `umask 077 && mktemp -d /tmp/perilea.XXXXXXXX`, verify `ssh -o BatchMode=yes <host> 'command -v perilea && perilea --version'`.
2. Confirm `Linger=yes` and install the systemd Worker service from a shell with `uv`, `rsync`, `nvidia-smi`, and `perilea` on `PATH`:
   ```sh
   ssh <host> 'loginctl show-user "$USER" -p Linger && "$HOME/.local/bin/perilea" worker install --root "$HOME/.perilea/worker" --json'
   ```
3. Register from Hub host:
   ```sh
   REMOTE_ROOT=$(ssh -o BatchMode=yes <host> 'printf %s "$HOME/.perilea/worker"')
   perilea node register <name> --mode persistent --ssh-target <host> --work-root "$REMOTE_ROOT" --json
   ```
4. For RAM-constrained shared-GPU nodes, cap concurrent GPU runs: `perilea node update <name> --max-gpu-runs <n> --json` (`0` = no limit).

## 4. Ephemeral Cloud GPU Worker

Ensure `perilea-<os>-<arch>` for the remote target exists in `--dist-dir`, and pass the non-interactive SSH checklist above.

```sh
# Hub uploads binary, SHA-256 verifies it, and starts a detached Worker
perilea node register <name> --mode ephemeral --ssh-target <user@host> --json

# When done: drain, pull selected artifacts, and safely clean up remote root
perilea node teardown <name> --policy pull_best --json
```

- `--policy`: `pull_best` (default — pinned artifacts + logical basenames matching `best` case-insensitively), `pull_all`, `pull_pinned`, or `none`.
- Even `none` preserves active downstream inputs and core outputs of succeeded runs. Teardown refuses if active runs remain or artifact collection fails.

## 5. Client, Skill & MCP Access

- Local CLI: uses `~/.perilea/hub/hub.sock` (override via `PERILEA_HOME` or `--hub-home`).
- Remote CLI: `ssh <hub-host> perilea <cmd> --json` (`checkout` and `artifact fetch --out` write to the CLI host).
- MCP (17 stdio tools): local `perilea mcp`; remote `ssh <hub-host> perilea mcp`. Never expose `perilea mcp --hub http://...` on an untrusted network (cleartext, unauthenticated).
- Bundled skill: `perilea skill install [--target auto|all|antigravity|codex|agents | --dir <path>] [--dry-run] --json`.

## 6. Backups, Zero-Downtime Upgrades & Rollback

With effective `KillMode=process`, running `perilea shim` training processes survive Hub and Worker daemon restarts.

### Standard Upgrade Flow
1. **Back up Hub and keep previous binary** (always do this before upgrading or before the first v4-triggering submission):
   ```sh
   perilea backup --out "$HOME/perilea-backup-$(date +%Y%m%d-%H%M%S).tar.gz" --json
   install -m 0755 "$(command -v perilea)" "$HOME/perilea-previous"
   ```
   Backup archives contain consistent `hub.db`, `code.bundle` (when refs exist), and `manifest.json` (`schema_version`).
2. **Stage & atomically replace binaries** on their destination filesystems (`mktemp` + `install -m 0755` + `mv`) for the Hub binary and every Worker platform in `--dist-dir`.
3. **Restart Hub, upgrade remote persistent Workers, refresh skill**:
   ```sh
   perilea up --restart --json          # or restart verified hub unit alone if no local worker
   perilea node upgrade --all --json    # resolve any .failures before updating skills
   perilea skill install --json
   ```
4. **Verify live Worker binaries** (`health`/`node list`/`status` do not verify live remote Worker binaries):
   ```sh
   # Check SSH proxy + live systemd MainPID executable on Linux
   ssh -T -o BatchMode=yes <host> '
     systemctl --user show perilea-worker.service -p KillMode -p ExecStart &&
     pid=$(systemctl --user show perilea-worker.service -p MainPID --value) &&
     [ "$pid" -gt 0 ] && "/proc/$pid/exe" version
   '
   ```

### Upgrade Guards & Schema Fences
- Remote upgrades manage `<work-root>/bin/perilea` and an existing non-symlink `~/.local/bin/perilea`, verifying effective `KillMode=process` and `ExecStart` before replacing/restarting. Never restart a unit with unsafe kill settings while runs are active.
- Detached upgrades (no systemd unit) require `flock` or `python3` to probe `worker.lock` and verify process identity via procfs or `ps`/`lsof`.
- **Symlinked datasets**: manifest hashes include `symlink:` entry kind; upgrade Workers alongside Hub and resubmit pre-upgrade queued runs referencing symlinked datasets.
- **Schema v3**: one-way migration on first v3 Hub start (v2 binaries refuse afterward).
- **Schema v4**: on-demand downgrade fence triggered only by the first live saved plan using `--scratch`, nonempty `arms[].steps`, or `uses: run:<id>:<artifact>` (dry runs do not upgrade). v3-only binaries refuse v4 ledgers.
- **Rollback**: Stop Hub (`systemctl --user stop perilea-hub.service` or `perilea down`), restore previous binaries + `--dist-dir`, move `hub.db`/`hub.db-wal`/`hub.db-shm` aside, extract `hub.db` from `$BACKUP`, verify `code.git` has no newer immutable variant/plan refs ahead of the restored ledger (restore from `code.bundle` if needed), restart services, and restore matching remote Worker binaries.

## 7. Host Troubleshooting

| Symptom | Likely Cause | Fix |
| :--- | :--- | :--- |
| `git fetch --no-write-fetch-head` fails | Hub Git < 2.34 | Install Git 2.34+, prepend its `bin` via `systemctl --user edit perilea-hub.service` (`Environment=PATH=...`), restart. |
| `worker install` fails with linger error | `Linger=no` | Run `sudo loginctl enable-linger "$USER"`, retry. |
| Remote preflight: `perilea: command not found` | Non-interactive SSH skips `~/.bashrc` | Install `<work-root>/bin/perilea` or add `~/.local/bin` to non-interactive SSH `PATH`. |
| `uv` or `nvidia-smi` missing in runs/probes | Incomplete unit `PATH` or `LD_LIBRARY_PATH` | Inspect `systemctl --user cat perilea-worker.service`; add overrides with `systemctl --user edit`, restart. |
| GPU node shows 0 GPUs unexpectedly | `nvidia-smi` or `--query-compute-apps` errored | Run `nvidia-smi --query-gpu=index,uuid --format=csv,noheader` and `--query-compute-apps=gpu_uuid,pid --format=csv,noheader` as Worker user. |
| Co-scheduled shared GPU runs OOM | Accounting-only VRAM reservation | Omit `gpu_memory_mib` (exclusive) for unprofiled training; add headroom for profiled jobs. |
| Disk filling up | Old scratch/superseded runs or unpinned checkpoints | Preview `perilea gc --smoke --older-than 14d --dry-run`, `--superseded --older-than 14d --dry-run`, and `--run-outputs --dry-run`; pin key checkpoints (`artifact pin`), then run without `--dry-run`. |
