# Agent Research Workflow Guide

This guide explains how to connect an existing ML research repository to **Perilea** and includes instructions you can adapt for coding agents.

---

## 1. Repository Contract (Minimal Adaptation)

Perilea does not wrap your training framework. It only injects standard environment variables and collects standard output files:

### Environment Variables Available to Runs

| Variable | Meaning |
| :--- | :--- |
| `PERILEA_RUN_ID` | Immutable ULID for the run (safe for filenames and external trackers like W&B/TB) |
| `PERILEA_RUN_NAME` | Human-readable run label (for example `my-exp/baseline/r1`) |
| `PERILEA_OUTPUT_DIR` | Run-exclusive output directory — write all logs, checkpoints, and metrics here |
| `PERILEA_DATA_DIR` | Dataset root when the experiment declares exactly one dataset (each named dataset also sets `PERILEA_DATA_<NAME>_DIR`) |
| `PERILEA_WEIGHTS_DIR` | Directory containing cached `base_weights` |
| `PERILEA_REF_<ALIAS>` | Resolved local path for a step's `uses: { <ALIAS>: "@<step>:<artifact>" }` |
| `PERILEA_UPSTREAM_MANIFEST` | JSON manifest path passed to `scope: plan` fan-in steps (`after: ["all(eval)"]`) |

The Worker sets `PYTHONUNBUFFERED=1` by default, `CUDA_DEVICE_ORDER=PCI_BUS_ID`, and `CUDA_VISIBLE_DEVICES` (empty string for CPU runs).

For dataset names and reference aliases, uppercase the name and replace each character outside `A–Z`, `0–9` and `_` with `_`. For example, `train-set` gives `PERILEA_DATA_TRAIN_SET_DIR` and `best.ckpt` gives `PERILEA_REF_BEST_CKPT`. Names that collide after normalization are rejected within each category. The Worker expands variables once in command arguments only.

Run or step `result_files` override experiment settings, which override the defaults (`results.json`, `metrics.json`, `results.csv`). The Hub takes the first valid collected metrics object in order of `results.json`, then `metrics.json`. Keep each metrics or resolved config JSON object within 8 MiB.

### Result Files Collected Into the Ledger

Write numeric metrics into `$PERILEA_OUTPUT_DIR/results.json` (or `metrics.json`) as a flat JSON object:

```json
{
  "mAP50": 0.742,
  "recall": 0.810,
  "fp_per_image": 0.032,
  "tiny_ap": null,
  "metric_context": {
    "fp_per_image": {
      "operating_point": "fixed_recall",
      "target_recall": 0.90
    }
  }
}
```

- Use `null` (not `0`) when a metric is undefined so `perilea compare` separates missing/undefined values from real zeros.
- **Optional (enables design verification)**: write the trainer's actual applied hyperparameters to `$PERILEA_OUTPUT_DIR/resolved_config.json` (e.g., `{"epochs": 30, "lr": 0.01, "seed": 42}`).
- **Optional (enables operating-point verification)**: include `metric_context.<metric>.<key>` in `results.json` when acceptance criteria depend on an operating point (such as `fixed_recall` vs `fixed_confidence`).

---

## 2. Recommended Day-to-Day Agent Loop

Start an existing session with `perilea brief <exp> --json` and `perilea status --exp <exp> --json`. For a first trial, start the services and register a local Worker as in the [quickstart](../README.md#2-start-hub-and-local-worker).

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

For real plans, preview without a request ID. Give each new submission a fresh ledger-wide `--client-request-id` and reuse it only to retry the same submission. Inspect `perilea plan status <plan-id> --json` before `perilea plan retry <run-id> --slot <slot-id>` because several slots may share a run. Use `perilea logs -f <run-id>` to follow progress. `wait-event --exp <name-or-id>` filters events without a terminal experiment state.

For a comparison, pass the same plan, baseline and step to `compare` and `conclude`. Inspect paired metrics, leave-one-out sensitivity, missing metrics, side effects and limitations where available. See the [comparison patterns](../skills/perilea/references/cli-reference.md#comparison-conclusions--handover) and [MCP setup](deploy.md#6-connecting-clients-and-mcp).

## 3. GPU Sharing Guidelines

- Default (`gpu_memory_mib` omitted or `0`): **exclusive GPU occupancy** — recommended for long or unprofiled training runs.
- Shared (`gpu_memory_mib: <MiB>` in plan step or `--gpu-memory-mib` on `smoke`/`run`): packs multiple compatible runs onto one GPU when reserved VRAM sums fit within per-device `vram_total_mib` (Worker probe) and placement permits it. Node status reports aggregate `total_gpu_mem_mib`. Omitted GPU count defaults to zero. Request GPUs explicitly for sharing.
  - Best for profiled `eval`, `smoke`, or lightweight training jobs on high-VRAM GPUs (e.g., 48 GiB).
  - Always include headroom for PyTorch peak memory (validation/optimizer spikes), because reservation is accounting-based, not hardware-enforced.
  - Default `scheduling.gpu_packing: auto` spreads runs across idle GPUs first and packs only when upcoming queued work needs a clean GPU.

---

## 4. Agent Instructions for Research Repositories

Copy and adapt this section into your project instructions:

```markdown
## Experiment Execution (Perilea)

Use `perilea ... --json` for all training/evaluation runs instead of ad-hoc `tmux` or background shells.

1. Start every session by reading `perilea brief <exp> --json` and `perilea status <exp> --json`.
2. Test edits with `perilea smoke <exp> --gpus 0 --json -- ...` for CPU jobs. Carry `last_seq` until `terminal` and verify `.run.Status` is `succeeded`.
3. Promote verified smoke runs with `perilea variant snapshot <exp>/<var> --from-run <smoke-id> --json`.
4. Preview plans with `perilea plan submit <file> --dry-run --json` before submitting; fix any unused-axis or `against_baseline` warnings first.
5. Wait for completion with `perilea wait-event --plan <plan-id> --after-seq <seq> --json` until `terminal`, carrying `last_seq` forward. Check `.plan.Status` before comparing.
6. Write all run outputs under `$PERILEA_OUTPUT_DIR` and numeric metrics to `$PERILEA_OUTPUT_DIR/results.json` (use `null` for undefined metrics, never `0`).
7. Before reporting a gain, run `perilea compare <exp> --plan <plan-id> --baseline <base> --json` and report available paired deltas, single-seed LOO sensitivity, missing metrics, and operating-point checks.
8. Record every accept/hold/reject decision with `perilea conclude <exp> --evidence-id "$EVIDENCE_ID" --plan <plan-id> ... --json`.
```
