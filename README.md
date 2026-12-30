<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.svg">
  <img src="docs/assets/hero-light.svg" alt="Perilea. Your agent can leave. The run keeps going. An experiment runner and research ledger for coding agents, on 1 to N GPU servers. The control path breaks across agent turn ends, SSH drops, Hub restarts, and Worker upgrades while train.py in its setsid shim runs straight through to Exit recorded." width="100%">
</picture>

<p>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-18191D.svg?style=flat-square&labelColor=0E0F12" alt="MIT License"></a>
  <img src="https://img.shields.io/badge/go-1.26%2B-18191D.svg?style=flat-square&labelColor=0E0F12" alt="Go 1.26+">
</p>

**Perilea** lets your coding agent (Claude Code, Codex, Antigravity, etc.) run ML experiments reliably across 1–N GPU servers without ad-hoc `tmux` sessions, brittle `rsync` scripts, or lost experiment context between sessions.

Install the single binary once, connect your coding agent via the bundled skill (`perilea skill install`) or MCP (`perilea mcp`), and hand off the entire research and GPU cluster loop.

---

## Why Perilea?

| Ad-hoc `tmux` + scripts | Perilea |
| :--- | :--- |
| Agent turn exits, SSH drops, or daemon restarts kill training | Every run is owned by an isolated `setsid` **shim** (`perilea shim`) that survives disconnects, Hub restarts, and Worker upgrades |
| Uncommitted edits overwrite outputs or vanish between runs | Dirty trees are snapshotted into a Hub bare Git store (`refs/perilea/...`) without touching your checkout; each run gets its own `$PERILEA_OUTPUT_DIR` |
| Fragile shell queues and manual GPU pinning | Declarative **Matrix / Named Arms + DAG** plans (`train → eval → report`), active/completed reuse, selective slot retry, and optional VRAM-based GPU sharing |
| Misleading averages, silent `0` for missing metrics, cherry-picked seeds | Deterministic `compare` separates repeats from unique cells, distinguishes `null` from `0`, computes paired deltas & leave-one-out sensitivity, and verifies operating points |
| Next agent session starts blind and repeats mistakes | Evidence-bound judgments (`conclude --evidence-id`), checkpoint pinning, and instant `brief` handover with lineage, code drift, and open questions |

---

## Architecture & Workflow

One Go binary contains the CLI, MCP server, Hub, Worker, and shim. Your agent talks to a single Hub over its local socket or SSH, the Hub places isolated runs across registered hosts behind a `setsid` boundary, and every step from `Snapshot` to `Brief` stays linked in the immutable ledger.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/system-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/system-light.svg">
  <img src="docs/assets/system-light.svg" alt="A coding agent reaches one Hub through the CLI with a skill or an MCP server. The Hub holds a scheduler, an immutable SQLite ledger and a bare Git store, and drives three Workers: hub-local with no GPU, gpu-a6000 with 4 runs on 3 of 4 GPUs (1 GPU shared by 2 runs), and cloud-a100 with 2 runs on 2 of 2 GPUs. A setsid boundary separates every Worker from its detached runs. Evidence chain: Snapshot, Plan, Runs, Compare (Paired Δ, null ≠ 0), Conclude, Brief." width="100%">
</picture>

### Deterministic Evidence Output

Every formal comparison produces a deterministic `evidence_id`, matched-cell paired deltas, leave-one-out checks, and automated design verification against `resolved_config.json`:

```text
$ perilea compare detector --plan 01JQ7M9R --baseline base --step eval
Compare detector (plan 01JQ7M9R) (step eval)
Evidence ID: cmp:v2:8f3c91a4e2b0d7c1
Baseline arm: base
Residual axes: seed
Candidate                     Succeeded  mAP50                             fp_per_image
base (base@r1)                3          0.742 ± 0.004                     0.039 ± 0.002
focal_g1 (focal@r3, gamma=1)  3          0.751 ± 0.003 (Δ +0.009, +1.21%)  0.031 ± 0.002 (Δ -0.008, -20.5%)
focal_g2 (focal@r3, gamma=2)  3          0.744 ± 0.004 (Δ +0.002, +0.27%)  0.034 ± 0.002 (Δ -0.005, -12.8%)
Paired differences (candidate minus baseline on shared cells):
  focal_g1 (focal@r3) vs base (base@r1) [eval] code_changed=true changed_vars=gamma mAP50: +0.009 ± 0.002 (3 cells, +3/-0/0tie)
Design verification: verified (post_execution, checked 9 runs, config reported 9, unverified 0, cells 9/9 config reported)
  Acceptance:
    [pass] arm=focal_g1 step=eval mAP50 gte 0.005 against baseline delta=0.009 baseline=0.742
    [pass] arm=focal_g1 step=eval fp_per_image lte 0.035 observed=0.031
      Condition: status matched; required {"operating_point":"fixed_recall","target_recall":0.9}
```

<details>
<summary>Example <code>perilea status</code> cluster view</summary>

```text
$ perilea status
OK global (last_seq 482)
Node hub-local: online, GPUs 0/0 allocated, 0 active runs
Node gpu-a6000: online, GPUs 3/4 allocated, 4 active runs, VRAM 28672/49152 MiB reserved (1 shared)
Node cloud-a100: online, GPUs 2/2 allocated, 2 active runs
Experiment detector: 3 variants, 1 active plans, runs 2 queued / 6 running / 18 succeeded / 0 failed
Plan 01JQ7M9R: running, 19 slots (3 pending / 6 active / 10 succeeded / 0 failed / 0 blocked / 0 cancelled)
```

</details>

---

## Quickstart (3 Steps)

### 1. Install Perilea

```sh
go install github.com/ennes323/perilea/cmd/perilea@latest
```

<details>
<summary>Or build from source / cross-compile Linux release binaries</summary>

```sh
mkdir -p ~/.local/bin
export PATH="$HOME/.local/bin:$PATH"
CGO_ENABLED=0 go build -trimpath -o ~/.local/bin/perilea ./cmd/perilea
perilea --version

# Cross-compile Linux binaries into dist/ (for remote or ephemeral GPU workers)
VERSION=v0.1.0 ./scripts/build-dist.sh linux/amd64
```

</details>

### 2. Start Hub and Local Worker

```sh
perilea up
perilea status
```

`perilea up` starts the Hub and local Worker and registers the local node (using `systemd --user` with `KillMode=process` on Linux when `Linger=yes`, or detached processes otherwise).

> For persistent Linux server installs, remote GPU workers, ephemeral cloud GPUs, backups, and zero-downtime upgrades, see [docs/deploy.md](docs/deploy.md) — or ask your agent to run it once the skill is installed.

### 3. Connect Your Coding Agent

Install the bundled **Perilea skill** (includes workflow guardrails, CLI/plan schemas, and cluster ops):

```sh
# Auto-detects Antigravity (~/.gemini/config), Codex (~/.codex), and ~/.agents
perilea skill install

# Or target a specific directory (e.g. Claude Code)
perilea skill install --dir ~/.claude/skills
```

Or connect via **MCP** (17 stdio tools):
- Local Hub: `perilea mcp`
- Remote Hub from your laptop: `ssh <hub-host> perilea mcp`

Then let your agent run the loop:

```text
"Adapt this repo to Perilea's output contract, register it as experiment `detector`,
run a smoke test, and launch a 3-seed comparison against baseline."
```

```text
"Register our remote GPU server `gpu-a6000` over SSH as a persistent worker,
check cluster status, and schedule the focal-loss sweep there."
```

```text
"Read `perilea brief detector --json` and continue from the latest judgment."
```

---

## Minimal ML Repo Contract

Perilea requires **no SDK or framework wrapper**. Training and evaluation scripts only read standard environment variables and write plain JSON files:

| Variable | Purpose |
| :--- | :--- |
| `PERILEA_OUTPUT_DIR` | Run-exclusive directory — write all logs, checkpoints, and metrics here |
| `PERILEA_DATA_DIR` | Dataset root when 1 dataset is declared (`PERILEA_DATA_<NAME>_DIR` for each named dataset) |
| `PERILEA_WEIGHTS_DIR` | Cached `base_weights` directory |
| `PERILEA_REF_<ALIAS>` | Resolved local path for upstream artifacts declared via `uses:` |
| `PERILEA_UPSTREAM_MANIFEST` | JSON manifest passed to `scope: plan` fan-in report steps |
| `PERILEA_RUN_ID`, `PERILEA_RUN_NAME` | Immutable ULID and human-readable label (safe for W&B/TensorBoard) |

Workers also set `PYTHONUNBUFFERED=1`, `CUDA_DEVICE_ORDER=PCI_BUS_ID`, and `CUDA_VISIBLE_DEVICES` (empty on CPU runs; always use logical `cuda:0`, `cuda:1` indices inside your code).

Write numeric metrics to **`$PERILEA_OUTPUT_DIR/results.json`** (use `null` — never `0` — for undefined metrics):

```json
{
  "mAP50": 0.751,
  "recall": 0.900,
  "fp_per_image": 0.031,
  "tiny_ap": null,
  "metric_context": {
    "fp_per_image": { "operating_point": "fixed_recall", "target_recall": 0.90 }
  }
}
```

Optionally write **`$PERILEA_OUTPUT_DIR/resolved_config.json`** with the trainer's actual applied hyperparameters (`{"epochs": 30, "lr": 0.001, "seed": 0}`) to enable automated design verification.

<details>
<summary>Optional: copy-paste snippet for your ML repo's <code>AGENTS.md</code> / <code>CLAUDE.md</code></summary>

```markdown
## Experiment Execution (Perilea)

Use `perilea ... --json` (with the `perilea` skill) for all training and evaluation runs instead of `tmux` or background shells.

- Start each session with `perilea brief <exp> --json` and `perilea status --exp <exp> --json`.
- Validate edits with `perilea smoke` before promoting via `perilea variant snapshot`.
- Preview plans with `--dry-run` before submitting; wait with `perilea wait-event` carrying `last_seq` until `terminal`.
- Write outputs under `$PERILEA_OUTPUT_DIR`, numeric metrics to `results.json` (`null` for undefined, never `0`), and applied hyperparameters to `resolved_config.json`.
- Always run `perilea compare` before claiming gains and record decisions with `perilea conclude --evidence-id`.
```

</details>

---

## Requirements

- **Build**: Go 1.26+ (`CGO_ENABLED=0` static binary).
- **Hub host**: Git **2.34+** (for `git fetch --no-write-fetch-head`), `rsync`, and passwordless `ssh` (`BatchMode=yes`) to remote workers.
- **Worker hosts (Linux)**: `systemd --user` with `Linger=yes` for persistent services, `nvidia-smi` for GPU nodes, `uv` for managed Python environments, `rsync` for dataset sync, and `sha256sum`/`shasum`/`python3` on non-interactive SSH `PATH` for remote bootstrap & upgrades.

---

## Documentation

| Document | Audience | Contents |
| :--- | :--- | :--- |
| [docs/deploy.md](docs/deploy.md) | Operators & Agents | Single-host & multi-GPU setup, ephemeral cloud workers, backups, zero-downtime upgrades, rollback, troubleshooting |
| [skills/perilea/SKILL.md](skills/perilea/SKILL.md) | Coding Agents (bundled) | Core research loop, comparison patterns, guardrails, and progressive reference router |
| [skills/perilea/references/cli-reference.md](skills/perilea/references/cli-reference.md) | Coding Agents (bundled) | Complete CLI & MCP command/flag reference |
| [skills/perilea/references/plan-and-exp-schema.md](skills/perilea/references/plan-and-exp-schema.md) | Coding Agents (bundled) | `exp.yaml`, `plan.yaml`, `arms`, `arms[].steps`, `uses: run:`, `results.json`, `resolved_config.json`, and manifest schemas |
| [skills/perilea/references/ops-and-deploy.md](skills/perilea/references/ops-and-deploy.md) | Coding Agents (bundled) | Cluster setup, remote/ephemeral GPU workers, backups, safe upgrades, and diagnostics |

---

## License

Perilea is released under the MIT License. See [LICENSE](LICENSE) and [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).
