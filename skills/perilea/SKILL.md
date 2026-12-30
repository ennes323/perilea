---
name: perilea
description: >-
  Run, monitor, compare, record, and operate ML training/evaluation experiments
  with the Perilea CLI (`perilea`) across local, persistent remote, and ephemeral
  GPU servers. Use whenever executing training/eval runs, multi-seed sweeps,
  train-eval-report DAGs, result comparisons, experiment handovers, or Perilea
  Hub/Worker setup, registration, backup, and upgrades instead of ad-hoc tmux or
  background shell commands.
---

# Perilea Agent Skill

Perilea is a single-binary multi-host ML experiment runner and immutable research ledger. Always use `perilea ... --json` (or `perilea mcp`) instead of ad-hoc `tmux`, `nohup`, or background shells so runs survive agent turns, SSH drops, Hub restarts, and Worker upgrades with immutable code snapshots and evidence-bound judgments.

## 1. Orient First (Every Session)

```sh
perilea health --json
perilea status --json
perilea brief <exp> --json        # when continuing an existing experiment
```

- `status --json` reports node health, GPU counts, aggregate VRAM (`total_gpu_mem_mib`), and active runs. Inspect it before choosing nodes or GPU counts.
- Find IDs via `perilea exp|variant|plan|run list` (MCP: `ledger_list`).
- `brief <exp> --json` returns a summary (judgments, lineage, linked plans, open questions, drift). Use `--full` or `--judgment <id>` for full detail.
- If `perilea health` fails, report the Hub outage (or diagnose/restart via [ops-and-deploy.md](./references/ops-and-deploy.md) if authorized) — never silently fall back to `tmux` or background shells.

## 2. Core Research Loop

1. **Experiment config**: `exp upsert` **replaces the entire configuration**. Skip it for an existing experiment unless intentionally resubmitting the full declaration. See [plan-and-exp-schema.md](./references/plan-and-exp-schema.md).
2. **Smoke check**: Run `perilea smoke <exp> --gpus <N> --json -- <cmd...>` from the intended worktree (`--base <var>` only for an existing variant; quote literal `'$PERILEA_OUTPUT_DIR/...'` for Worker expansion).
   - For training code, make `smoke` complete one full lifecycle cycle: worst-case input shapes, `train -> eval` (including EMA/weight swap) `-> post-eval train` (1–2 steps), and checkpoint save/resume. Inspect `results.json`, `resolved_config.json`, and peak VRAM/RSS across eval (to detect post-eval memory growth and size `gpu_memory_mib`). Keep `smoke` fast; rare hardware/soak faults belong to a separate canary check.
3. **Wait & verify status**: Always poll `perilea wait-event --run|--plan <id> --after-seq "$seq" --timeout 30 --json` in a loop carrying `.last_seq` forward until `.terminal and (.has_more | not)` (with `--limit <n>`, drain every page while `has_more` is true even after `terminal`). Then verify `.run.Status == "succeeded"` or `.plan.Status == "completed"` via `perilea status --run|--plan <id> --json`. Inspect `perilea logs <run-id> --tail 100` before retrying failures.
4. **Promote code**: `perilea variant snapshot <exp>/<var> --from-run <smoke-id> --json`. Requires a succeeded run in the same experiment (waive only deliberately with `--allow-unsuccessful` / MCP `allow_unsuccessful_run`).
5. **Submit Plan DAG**:
   - Preview first without a request ID: `perilea plan submit plan.yaml --dry-run --json`. Fix warnings before live submission.
   - Submit with a fresh ledger-wide `--client-request-id` (reuse only to retry the exact same submission).
   - Before the first live submission on a v3 ledger using `--scratch`, nonempty `arms[].steps`, or `uses: run:<id>:<artifact>`, check the [v4 ledger upgrade rules](./references/plan-and-exp-schema.md#ledger-upgrade) and back up first.
   - Rehearse a full DAG from saved code with `--scratch --dry-run`, then `--scratch` (scratch runs stay out of evidence and reuse).
   - On slot failure, inspect `perilea plan status <plan-id> --json` (`.slots`) and retry selectively with `perilea plan retry <run-id> --slot <slot-id> --json` (automatically reopens blocked downstream slots).
6. **Compare deterministically**: `perilea compare <exp> --plan <plan-id> --baseline <base> --step <step> --json`. Before making any claim, inspect:
   - `interpretation.cell_breakdowns` — unique matrix cells vs repeated observations (never count repeats as extra seeds).
   - `interpretation.paired` & `leave_one_out` — matched-cell paired deltas, `single_cell_driven`, `sign_flipped`, `effect_vanished`.
   - `interpretation.missing_metrics` — explicit `null`/missing vs finite `0`.
   - `interpretation.side_effects` & `limitations` — regressions, `operating_point_mismatch`, `operating_point_unverified`, `small_sample_size`.
   - `design_verification` (`config_reported`, `findings`, `acceptance_results`).
7. **Conclude with evidence**: Bind every accept/hold/reject judgment to `--evidence-id "$EVIDENCE_ID"` using the **exact same** `--plan`, `--baseline`, `--step`, `--group-by`, `--baseline-value`, `--all-revisions`, and `--include-archived` flags as `compare`, plus a fresh ledger-wide `--client-request-id`.
   - Pin adopted checkpoints atomically with `--pin-artifact <train-run-id>:<logical-name>` (pull remote-only files to the Hub first via `perilea artifact pull`).
   - Link follow-up judgments with `--supersedes <prev-id>` and `--transition initial|maintained|revised|superseded` (`initial` excludes `--supersedes`; a predecessor defaults to `revised`).
   - For multi-plan judgments, repeat `compare --plan` and bind extras via `--more-evidence` (see [cli-reference.md](./references/cli-reference.md#comparison-conclusions--handover)).

## 3. Comparison Patterns & Anti-Selection-Bias

| What differs | Plan declaration | Compare query | Conclude target |
| :--- | :--- | :--- | :--- |
| 1. Code only | `variants: [base, cand]` | `--plan <P> --baseline base` | `<exp>` or `<exp>/<var>` |
| 2. Hyperparams of one code | `variants: [base]` + `matrix: {lr, wd, seed}` | `--plan <P> --group-by lr,wd [--baseline-value '<json>']` | `<exp> --plan <P> --group-by ...` (`hold` if no baseline) |
| 3. Code + arguments together | `arms: [{name, code, vars, extra_args}]` | `--plan <P> --baseline <arm>` | `<exp> --plan <P>` only (never `<exp>/<arm>`) |

- **Anti-selection-bias rule**: When confirming a sweep winner (Pattern 2) in a confirmatory plan (Pattern 1 or 3 `arms`), **always use fresh `seed` values** that did not appear in the sweep, and verify `reused_count: 0` (and check `pending_downstream_count`/slots for deferred reuse) in `plan submit --dry-run --json`. Do not set `reuse_completed: false` with the old seeds.

## 4. Parallel Workspaces & Ledger Lifecycle

- **Parallel variant edits (CLI-only)**: Isolate per-variant edits with `perilea workspace open <exp>/<var> --json` (creates a detached locked worktree, no branch), run `smoke` and `variant snapshot` inside it, and remove only with `perilea workspace close <exp>/<var> [--discard-dirty] [--discard-ignored] --json` (never `rm -rf`).
  - `smoke` and `variant snapshot` auto-select the current linked worktree (requires Hub capability `worktree_repo_path`); MCP `smoke_run` and `variant_snapshot` require explicit `repo_path`.
- **Rename / archive / delete**: `perilea exp|variant rename|archive|unarchive|delete` (MCP: `ledger_manage`; requires `ledger_lifecycle`). Use current names for writes; archive finished/rejected targets (delete only unreferenced mistakes). JSON name fields and `PERILEA_RUN_NAME` keep initial names (`current_names`/`CurrentName` hold display names).

## 5. Research Code Contract & GPU Rules

### Code Contract (No SDK Required)
- **Injected env vars**: `PERILEA_RUN_ID`, `PERILEA_RUN_NAME`, `PERILEA_OUTPUT_DIR`, `PERILEA_DATA_DIR` (when 1 dataset), `PERILEA_DATA_<NAME>_DIR`, `PERILEA_WEIGHTS_DIR`, `PERILEA_REF_<ALIAS>` (step `uses`), `PERILEA_UPSTREAM_MANIFEST` (`scope: plan`), `CUDA_DEVICE_ORDER=PCI_BUS_ID`, `CUDA_VISIBLE_DEVICES` (empty on CPU), `PYTHONUNBUFFERED=1` (default).
- **Name normalization**: Dataset names and `uses` aliases are uppercased with chars outside `A–Z`, `0–9`, `_` replaced by `_` (collisions rejected). Worker expands `$PERILEA_*` once in command arguments only.
- **Weights**: Each base weight appears at `$PERILEA_WEIGHTS_DIR/<name>`; include any file extension required by the loader.
- **Result files**: Precedence is run/step `result_files` → experiment `result_files` → defaults (`results.json`, `metrics.json`, `results.csv`). Hub parses the first valid metrics object in `results.json` then `metrics.json` (max 8 MiB per JSON file).
  - `$PERILEA_OUTPUT_DIR/results.json`: flat numeric metrics + optional `metric_context.<metric>.<key>`. Use `null` (never `0`) for undefined metrics.
  - `$PERILEA_OUTPUT_DIR/resolved_config.json` (optional, recommended): flat JSON of actual applied hyperparameters for `design_verification`.

### GPU & Placement Rules
- `CUDA_VISIBLE_DEVICES` may contain GPU UUIDs (`GPU-...`). Use logical indices (`cuda:0`, `cuda:1`) in code; never parse it as integers.
- Omitting GPU count defaults to CPU (`0`) unless `--gpu` IDs are given. Positive `gpu_memory_mib` requires GPUs. Step `nodes` intersect the plan pool (`[]`/`["auto"]` inherits).
- **Exclusive by default**: omit `gpu_memory_mib` (or `0`) for long/unprofiled training.
- **Shared GPU (`gpu_memory_mib: <MiB>`)**: accounting-based reservation (not hardware-enforced); use only for profiled `eval`/`smoke`/light jobs with peak-VRAM headroom. `scheduling.gpu_packing`: `auto` (default), `spread`, or `pack`.
- Cap concurrent GPU runs on RAM-constrained nodes via `perilea node update <name> --max-gpu-runs <n>` (`0` = unlimited).

## 6. Non-Negotiable Guardrails

- Always pass `--json` when parsing CLI output programmatically.
- Never run unmonitored `tmux`/`nohup`/background GPU training when Perilea is available.
- Validate with `smoke` before `variant snapshot` (except snapshotting a detached workspace commit solely to preserve it before closing), and preview plans with `--dry-run` before submitting.
- Remove workspaces only with `perilea workspace close`, never by deleting directories.
- Never confirm a sweep winner on the seeds that selected it (fresh seeds + `reused_count: 0`).
- Never treat `null` as `0`, never ignore `single_cell_driven` or `condition_mismatch`, and never record a formal conclusion without `--evidence-id` when a comparison exists.
- Treat `perilea logs --file` / `--list-files` as non-evidence diagnostics; read complete post-run logs via `perilea artifact fetch <run-id>:output.log --out <file>`.

## 7. References (Load Only When Needed)

| Need | Read |
| :--- | :--- |
| Exact CLI/MCP flags, `wait-event`, `logs --file`, `workspace close` guards, multi-evidence `conclude`, cohort rules, `gc`, `mark-lost --force-release` | [references/cli-reference.md](./references/cli-reference.md) |
| Full `exp.yaml`, `plan.yaml`, `arms`, `arms[].steps`, `uses: run:`, `research` block, `results.json`, `resolved_config.json`, `PERILEA_UPSTREAM_MANIFEST`, v4 ledger upgrade | [references/plan-and-exp-schema.md](./references/plan-and-exp-schema.md) |
| Hub/Worker install & `perilea up`, persistent & ephemeral remote GPU nodes, backups, zero-downtime upgrades, rollback, host diagnostics | [references/ops-and-deploy.md](./references/ops-and-deploy.md) |
