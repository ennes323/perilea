# Perilea

**Perilea** is a single-binary Go experiment runner and immutable research ledger for agent-driven ML research across 1–N GPU servers.

It replaces ad-hoc `tmux` + `queue.sh` + `rsync` scripts with:
- **Process survivability**: each run is owned by an isolated `setsid` shim (`perilea shim`), so agent turn exits, SSH disconnects, Hub restarts, and Worker upgrades do not kill running training jobs.
- **Non-intrusive snapshots & isolation**: dirty working trees are snapshotted into a Hub bare Git store (`refs/perilea/...`) without touching your checkout, and every run gets its own `PERILEA_OUTPUT_DIR`.
- **Declarative Matrix + DAG plans**: `train → eval → report` fan-in with lazy downstream idempotency keys, selective retry, active/completed reuse, and optional VRAM-based GPU sharing (`gpu_memory_mib` + `auto`/`spread`/`pack`).
- **Deterministic comparison & handover**: `compare` separates repeated observations from unique seed cells, distinguishes `null` from `0`, computes paired deltas and leave-one-out sensitivity, checks operating-point conditions, and pins judgments (`conclude --evidence-id`) for `brief` handover across agent sessions.
- **CLI-first + MCP**: `perilea ... --json` is the primary interface; `perilea mcp` exposes the research loop as 16 stdio MCP tools including `ledger_manage`. `run`, `gc`, `health`, `workspace`, `node upgrade`, and the operator commands (`backup`, `skill install`, `hub install`, `worker install`, `hub start`, `worker start`, `up`, `down`) are CLI-only.

## Requirements

- **Build**: Go 1.26+ (`CGO_ENABLED=0` static binary).
- **Hub host**: Git **2.34+** (required for `git fetch --no-write-fetch-head`), `rsync`, and non-interactive `ssh` (`BatchMode=yes`) to any remote workers.
- **Worker hosts (Linux)**: `systemd --user` with `Linger=yes` for persistent services, `nvidia-smi` for GPU nodes, `uv` for managed Python environments, `rsync` for dataset sync.

## Single-Machine Quickstart

### 1. Install or build

Once published, install the latest version with Go and add your Go binary directory to PATH:

```sh
go install github.com/ennes323/perilea/cmd/perilea@latest
```

To build from a source checkout:

```sh
mkdir -p ~/.local/bin
export PATH="$HOME/.local/bin:$PATH"
CGO_ENABLED=0 go build -trimpath -o ~/.local/bin/perilea ./cmd/perilea
perilea --version
```

A build from a Git checkout reports a revision-based version. A build without Git metadata reports `dev`. Use the same PATH in each terminal. Or build Linux release binaries into `dist/`:

```sh
VERSION=v0.1.0 ./scripts/build-dist.sh linux/amd64
```

### 2. Start Hub and Local Worker

For a quick local trial (foreground terminals):

```sh
# Terminal 1: start Hub (default home: ~/.perilea/hub)
perilea hub start

# Terminal 2: start local Worker (default root: ~/.perilea/worker)
perilea worker start --root ~/.perilea/worker
```

Register the local Worker with the Hub:

```sh
perilea health
perilea node register local --mode local --work-root ~/.perilea/worker
perilea status
```

> For permanent Linux server installation (`systemd --user`, multi-host remote GPUs, upgrades), see [docs/deploy.md](docs/deploy.md).

### 3. Run the Core Research Loop

Use Bash with `jq`, Git and a Worker with Python 3 on its PATH. Start with a fresh experiment name. **`exp upsert` replaces the full configuration**. Skip it for an existing experiment unless you intend to resubmit the complete declaration.

```bash
set -euo pipefail
mkdir -p "$HOME/perilea-examples"
repo=$(mktemp -d "$HOME/perilea-examples/demo.XXXXXXXX")
cd "$repo"
git init -q
cat >score.py <<'PYTHON'
import json, os, sys
from pathlib import Path
out = Path(os.environ["PERILEA_OUTPUT_DIR"])
(out / "results.json").write_text(json.dumps({"score": int(sys.argv[1])}))
PYTHON
git add score.py
git -c user.name=Demo -c user.email=demo@example.org commit -qm "Add CPU example"
perilea exp upsert demo --repo "$PWD" --json

wait_terminal() {
  seq=0
  while :; do
    reply=$(perilea wait-event "$@" --after-seq "$seq" --timeout 30 --json) || return 1
    seq=$(printf '%s\n' "$reply" | jq -er '.last_seq') || return 1
    if printf '%s\n' "$reply" | jq -e '.terminal' >/dev/null; then break; fi
  done
}
SMOKE_ID=$(perilea smoke demo --gpus 0 --json -- python3 score.py 0 | jq -er '.ID')
wait_terminal --run "$SMOKE_ID"
perilea status --run "$SMOKE_ID" --json | jq -e '.run.Status == "succeeded"'
perilea variant snapshot demo/baseline --from-run "$SMOKE_ID" --json

cat >plan.yaml <<'YAML'
experiment: demo
name: cpu-check
variants: [baseline]
matrix:
  seed: [1, 2]
steps:
  - name: score
    gpus: 0
    command: [python3, score.py, "{seed}"]
YAML
perilea plan submit plan.yaml --dry-run --json
PLAN_ID=$(perilea plan submit plan.yaml --json | jq -er '.plan.ID')
wait_terminal --plan "$PLAN_ID"
perilea status --plan "$PLAN_ID" --json | jq -e '.plan.Status == "completed"'

EVIDENCE_ID=$(perilea compare demo --plan "$PLAN_ID" --json | jq -er '.evidence_id')
perilea conclude demo --plan "$PLAN_ID" --evidence-id "$EVIDENCE_ID" \
  --decision hold --rationale "Synthetic scores from one variant only" --json
perilea brief demo --json
```

An event or timeout can arrive before completion. The loop carries `last_seq` forward and the status checks stop the script on failure. Inspect `perilea logs "$SMOKE_ID" --tail 100` before retrying. Promotion requires a succeeded run in the same experiment. Only use `--allow-unsuccessful` (MCP `allow_unsuccessful_run`) to deliberately waive the status check. This CPU example checks the pipeline only. A paired comparison needs a candidate and a baseline with matching observations.

## Documentation

- [Deployment](docs/deploy.md) covers service installation, upgrades and remote Workers.
- [Agent guide](docs/agent-guide.md) describes the training repository and output contract.
- [Bundled skill](skills/perilea/SKILL.md) includes command and plan references.

## License

Perilea is released under the MIT License. See [LICENSE](LICENSE) and [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).
