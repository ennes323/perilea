---
name: perilea
description: >-
  Run, monitor, compare, and record ML training and evaluation experiments using
  the Perilea CLI (`perilea`) across local and remote GPU servers. Use whenever
  executing training/eval runs, multi-seed sweeps, train-eval-report DAGs,
  result comparisons, or experiment handovers instead of ad-hoc tmux or
  background shell commands.
---

# Perilea Research Workflow

Perilea is a multi-host ML experiment runner and immutable research ledger. Use
`perilea ... --json` for all training and evaluation runs so jobs survive agent
turns, SSH disconnects, and daemon restarts while keeping code snapshots,
metrics, and judgments reproducible.

## 1. Check Cluster Health and Orient First

Run these at the start of every session before editing code or launching runs:

```sh
perilea health --json
perilea status --json
perilea brief <exp> --json        # if the experiment already exists
```

- `status --json` reports node state, total and allocated GPU counts, aggregate memory (`total_gpu_mem_mib`), and active runs. Inspect it before choosing node pools or GPU counts.
- `brief <exp> --json` restores the latest judgment, frozen comparison evidence, judgment lineage, linked plans, open questions, and code drift against judged variants.
- If `perilea health` fails, report the Hub outage (or restart the Hub/Worker service if authorized) instead of silently falling back to `tmux` or background shells.

## 2. Safe Day-to-Day Research Loop

### First CPU trial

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

### Subsequent iterations

- Keep the existing declaration unless replacing it. See [experiment settings](./references/plan-and-exp-schema.md) for `ignore_args` (MCP `fingerprint_ignore_args`).
- Run `smoke` from the intended worktree. Quote literal arguments such as `'$PERILEA_OUTPUT_DIR/results.json'` for Worker expansion. Add `--gpus 1` only on a GPU node. Use `--base` or snapshot `--parent` only for an existing variant.
- Repeat the wait and success checks before promotion. Preview plans without an ID, then submit with a ledger-wide fresh `--client-request-id`. Reuse the ID only for the same submission. Submit exactly one plan object. Unknown fields and trailing documents are rejected. A `.json` path requires JSON. Other extensions and stdin (`-`) accept JSON or YAML, including flow-style YAML.
- Wait for plan completion as above. `wait-event --exp <name-or-id>` filters events without checking terminal state.
- Inspect a failed or slow run: `perilea logs <run-id> --tail 100` (or `--grep <pattern>`, `--follow` or `-f`).
  - `--follow` (`-f`) warns on stderr when lines may be missing. Do not treat that output as the full log. After the run ends, read it with `perilea artifact fetch <run-id>:output.log --out <file>`. A lost run has no collected log, so read what its Worker still serves with `perilea logs <run-id> --tail 10000`.
- Retry only the failed slot (reopens blocked downstream slots automatically): `perilea plan retry <run-id> --slot <slot-id> --json`. Get the slot from plan status because several slots can share a run.
  - A cancelled run can be retried when its plan has one slot, such as a `perilea run`. A cancelled plan with two or more slots rejects the retry.
- Control an active plan: `perilea plan pause|resume|cancel <plan-id> --json`, or `perilea plan mark-lost <run-id> --reason "..." --json`.

### Compare deterministically before making any claim

```sh
perilea compare <exp> --plan <plan-id> --baseline <baseline-var> --step <step> --json
```

Inspect these fields when present before interpreting a result:
- `interpretation.cell_breakdowns` — unique matrix cells vs repeated run observations (never count repeats as extra seeds).
- `interpretation.paired` & `leave_one_out` — matched-cell paired deltas, `single_cell_driven`, `sign_flipped`, `effect_vanished`.
- `interpretation.missing_metrics` — explicit `null`/missing vs finite `0`.
- `interpretation.side_effects` & `limitations` — regressions, `operating_point_mismatch`, `operating_point_unverified`, `small_sample_size`.
- `perilea plan status <plan-id> --json` — `design_verification` (`config_reported`, `findings`, `acceptance_results`).

### Record an evidence-bound judgment

Bind every accept/hold/reject judgment to the `evidence_id` returned by `compare`, passing the same `--plan`, `--baseline`, and `--step` query flags:

```sh
perilea conclude <exp> \
  --evidence-id "$EVIDENCE_ID" \
  --plan <plan-id> \
  --baseline <baseline-var> \
  --step <step> \
  --decision hold \
  --rationale "Concise factual summary grounded in paired deltas and LOO" \
  --limitation "Known caveat or operating-point gap" \
  --next-question "Concrete question for the next plan" \
  --json
```

For each new judgment, choose a `--client-request-id` (MCP `client_request_id`) unique across the ledger. Include the target, for example `<exp>-<var>-<id>`. Any string format works. Reuse the ID only to retry the same judgment.

When the judgment adopts a model, pin its checkpoint in the same command with `--pin-artifact <run-id>:<name>` (repeatable; MCP: `pin_artifacts`). An unpinned checkpoint can be removed by `perilea gc`. The run is the one that produced the file, often the upstream `train` run of the compared `eval` run:

```sh
perilea conclude <exp> ... --decision accept --pin-artifact <train-run-id>:best_ckpt --json
```

Use the logical name `best_ckpt` declared for `checkpoints/best.pt`. A checkpoint that exists only on a remote node is refused. Copy it to the Hub first with `perilea artifact pull <run-id>:<name>` (MCP: `artifact_manage` action `pull`), then repeat the conclude. A large file can take many minutes.

`initial` excludes `--supersedes`. With a predecessor the default is `revised`. For follow-up judgments on the same experiment, link lineage with:
- `--supersedes <previous-judgment-id>`
- `--transition initial|maintained|revised|superseded`
- `--transition-reason "..."`

### Choose a comparison pattern

Pick the pattern from what differs between the candidates. Schemas are in [references/plan-and-exp-schema.md](./references/plan-and-exp-schema.md#named-arms-arms).

| What differs | Plan | Compare | Evidence |
| --- | --- | --- | --- |
| 1. Code only | `variants: [base, cand]` | `compare <exp> --plan <P> --baseline base` | `cmp:v1:` |
| 2. Hyperparameters of one code | `variants: [base]` + `matrix: {lr, wd, seed}` | `compare <exp> --plan <P> --group-by lr,wd [--baseline-value <json>]` | `cmp:v2:` |
| 3. Code and arguments together | `arms: [{name, code, vars, extra_args}]` | `compare <exp> --plan <P> --baseline <arm>` | `cmp:v2:` |

**Pattern 2: exploratory sweep (`--group-by`)**

```sh
perilea compare <exp> --plan <P> --step eval --group-by lr,wd --json
perilea compare <exp> --plan <P> --step eval --group-by lr,wd \
  --baseline-value '{"lr":0.001,"wd":0.01}' --json
```

- `--group-by` needs `--plan` and declared matrix axes. Rows separate cohort, arm or variant, revision, step and group. Row means count observations. Paired deltas use successful matched residual cells after collapsing repeats, excluding the baseline row and missing pairs. Leave-one-out needs at least two matched cells. The Hub must echo `group_by`; otherwise the CLI and MCP fail, because an older Hub would return merged averages.
- Without `--baseline-value` you get per-group stats and `cell_breakdowns`, with any applicable missing metrics and limitations: no `delta`, `paired`, or leave-one-out.
- `--baseline-value` takes a typed JSON object with every group axis. Numbers match by value (`1e-3` equals `0.001`); strings never match numbers. Paired deltas and leave-one-out then run on the residual cells.
- Record a sweep without a baseline as exploratory `hold`, repeating every query flag:

  ```sh
  perilea conclude <exp> --plan <P> --evidence-id "$EVIDENCE_ID" --step eval \
    --group-by lr,wd --decision hold --rationale "..." --json
  ```

- Without `--plan`, only observed cohorts appear. Named Arms form a cohort per plan. A variants plan forms a sweep cohort when at least one non-`seed` axis has more than one value. Other matrix runs belong to the general cohort. A shared run may also appear there through a general plan. An explicit baseline applies only to the general cohort in this mode.

**Pattern 3: Named Arms (`arms`)**

```yaml
arms:
  - {name: base, code: base}                     # old code, no --gamma
  - name: focal_g1
    code: focal
    vars: {gamma: 1}
    extra_args: {train: ["--gamma", "{gamma}"]}  # appended to the train step only
  - name: focal_g2
    code: focal
    vars: {gamma: 2}
    extra_args: {train: ["--gamma", "{gamma}"]}
research:
  baseline: base                                 # names an arm
  changed_vars_by_arm:
    focal_g1: {gamma: 1}
    focal_g2: {gamma: 2}
```

- An arm labels an existing variant's code (`code`) with plan-only scalar `vars` and per-step `extra_args`. It creates no variant and no Git ref. A plan declares `variants` or `arms`, never both, and arms do not combine with `--group-by`.
- Renaming an arm alone can preserve matrix run reuse (`reuse_completed`). A `scope: plan` report always runs again, and its `$PERILEA_UPSTREAM_MANIFEST` entries carry `arm_name`, `arm_vars`, and pure `matrix_vars`.
- `compare --plan <P> --baseline <arm>` reports eligible candidate pairs in `interpretation.paired` with `code_changed` and optional `changed_vars`.
- With arms-plan context, variant targets are rejected even if an arm shares its code variant’s name. Record the judgment on the experiment with `--plan <P> --evidence-id "$EVIDENCE_ID"` and the same `--baseline` and `--step`.

**Promote a sweep winner with fresh seeds (anti-selection-bias rule)**

When you move a winner from an exploratory sweep (pattern 2) into a confirmatory comparison (pattern 3 `arms`, or pattern 1), ALWAYS use new `seed` values that do not overlap the sweep's seeds. Then check that `perilea plan submit <plan> --dry-run --json` reports `reused_count: 0`. Inspect `pending_downstream_count` and slots too, as downstream reuse can be deferred. With matching inputs, commands, code and upstream bindings, `reuse_completed` can reuse the very runs that selected the winner, and the confirmation is biased by that selection. Do not use `reuse_completed: false` with the old seeds instead: the same seeds can repeat the same lucky draws. Change the seeds.

### Parallel variants in workspaces

Keep the main worktree of the experiment repository as the frontier, and edit each variant in its own workspace: a detached Git worktree that Perilea locks with the reason `perilea:<exp>/<var>`. Perilea creates no branch, does not touch the main worktree, and runs no repository hook.

```sh
# Set EXP and VAR to the experiment and variant names first.
WORKSPACE_PATH=$(perilea workspace open "$EXP/$VAR" --json | jq -er .workspace.path)
cd "$WORKSPACE_PATH"                           # edit the variant code here
# In the Bash session above, with an existing experiment and training script
SMOKE_ID=$(perilea smoke "$EXP" --gpus 0 --json -- python3 train.py --epochs 1 | jq -er '.ID')
wait_terminal --run "$SMOKE_ID"
perilea status --run "$SMOKE_ID" --json | jq -e '.run.Status == "succeeded"'
perilea variant snapshot "$EXP/$VAR" --from-run "$SMOKE_ID" --json
# The variant revision now holds the edits; --discard-dirty clears the edited worktree.
cd -
perilea workspace list "$EXP" --json
perilea workspace close "$EXP/$VAR" --discard-dirty --json
```

- **Start point**: `--ref <git-ref>` or `--rev <n>`; else the latest saved revision of the variant; else the frontier HEAD. A revision commit that only the Perilea code store holds is copied into the repository as objects, with no new ref.
- **Location**: `<main-worktree-parent>/.perilea-worktrees/<repo-name>/<exp>/<var>`. If that parent is inside another Git repository, is not writable, or is on another mount, `open` fails. Pass `--dir <path>` then.
- **Worktree selection**: `smoke` and `variant snapshot` select the current worktree if it shares the registered Git common directory but has a different top level. Otherwise they use the registered path. Git operational errors stop submission. `--repo-path <dir>` selects a worktree explicitly. `variant snapshot --from-run` never selects a worktree and rejects `--repo-path`. For working-tree snapshots check `source_worktree`, `source_commit`, and `dirty` in the output.
- **Older Hub**: worktree selection needs the `worktree_repo_path` capability in `perilea health --json`. Without it, the CLI fails before it submits anything. Upgrade the Hub.
- **MCP**: `smoke_run` and `variant_snapshot` take an explicit `repo_path` (a path on the Hub host). MCP never infers it from its working directory. Workspace commands are CLI-only.
- **Close guards**: `workspace close` refuses, and changes nothing, when the workspace:
  - has uncommitted changes or untracked files: `--discard-dirty` accepts that loss;
  - has gitignored files, such as a local venv: `--discard-ignored` accepts that loss;
  - has a detached HEAD commit that no branch, tag, or variant snapshot holds: run `perilea variant snapshot <exp>/<var>` from the workspace first (a smoke run does not pin it);
  - is used by a snapshot in progress or an active run (venv, dataset, or path inside the workspace): wait for the run or cancel it.

  No flag overrides the last two guards. Perilea never closes a worktree that it did not lock.

### Rename, archive, and delete

```sh
perilea exp rename <exp> <new-name> --json
perilea variant archive <exp>/<var> --json      # also: unarchive, delete, rename <new-name>
```

- **Rename** when a name no longer describes the work. The ID, evidence, and past records stay, and `evidence_id` does not change.
- **Archive** a finished or rejected experiment or variant that should leave default lists and comparisons. An archived target takes no new work until `unarchive`. Restore an experiment before its variants. Add `--include-archived` to `compare` without `--plan` to see archived variants; a plan comparison always includes them. Pass the same flag to `conclude` with that `evidence_id`.
- **Delete** only a target that was created by mistake. The Hub deletes only a target without any reference (runs, plans, child variants, judgments or conclusion text, workspaces) and names the reference otherwise. Archive it instead.
- **Names**: use the current name in commands. An old name still finds the target for reads, and writes and runs refuse it and name the current one.
- **JSON output**: name fields such as `variant_name` keep the initial name. `current_names` maps initial names to current names for display, and `Experiment` and `Variant` objects add `CurrentName` after a rename. Named Arm names never change.
- **In runs**: `PERILEA_RUN_NAME` and the upstream manifest keep the initial name.
- MCP: `ledger_manage`. These commands need the `ledger_lifecycle` capability in `perilea health --json`.

## 3. Research Code Contract

Perilea requires no SDK or framework wrapper. Research scripts only read injected environment variables and write standard output files under `$PERILEA_OUTPUT_DIR`:

- **Injected env vars**: `PERILEA_RUN_ID`, `PERILEA_RUN_NAME`, `PERILEA_OUTPUT_DIR`, `PERILEA_DATA_DIR` (when 1 dataset), `PERILEA_DATA_<NAME>_DIR`, `PERILEA_WEIGHTS_DIR`, `PERILEA_REF_<ALIAS>` (for step `uses`), `PERILEA_UPSTREAM_MANIFEST` (for `scope: plan` fan-in), `CUDA_DEVICE_ORDER=PCI_BUS_ID`, `CUDA_VISIBLE_DEVICES` (empty string on CPU runs), `PYTHONUNBUFFERED=1` (default).

For dataset names and reference aliases, uppercase the name and replace each character outside `A–Z`, `0–9` and `_` with `_`. For example, `train-set` gives `PERILEA_DATA_TRAIN_SET_DIR` and `best.ckpt` gives `PERILEA_REF_BEST_CKPT`. Names that collide after normalization are rejected within each category. The Worker expands variables once in command arguments only.

Run or step `result_files` override experiment settings, which override the defaults (`results.json`, `metrics.json`, `results.csv`). The Hub takes the first valid collected metrics object in order of `results.json`, then `metrics.json`. Keep each metrics or resolved config JSON object within 8 MiB.

- **`$PERILEA_OUTPUT_DIR/results.json`** (or `metrics.json`): flat JSON object of numeric metrics.
  - Use `null` (never `0`) when a metric is undefined.
  - Include optional `metric_context.<metric>.<key>` when acceptance criteria require an operating point (e.g. `fixed_recall`, `target_recall`).
- **`$PERILEA_OUTPUT_DIR/resolved_config.json`** (optional, recommended): flat JSON object of actual applied hyperparameters so `design_verification` confirms flags took effect.

## 4. GPU & Placement Rules

- Omitting GPU count requests CPU execution unless GPU IDs are selected. A positive reservation requires GPUs. A step node list intersects the plan pool. Empty or auto inherits it. External GPU processes can prevent allocation even with sufficient `vram_total_mib`.
- **Exclusive by default**: omit `gpu_memory_mib` (or set `0`) for whole-GPU ownership. Recommended for long or unprofiled training runs.
- **Shared GPU (`gpu_memory_mib: <MiB>`)**: packs multiple compatible runs onto one GPU when reserved VRAM fits within total GPU VRAM. Use only for profiled eval/smoke/lightweight runs, and include peak-memory headroom (reservation is accounting-based, not hardware-enforced).
- **Packing policy (`scheduling.gpu_packing` / `--gpu-packing`)**: `auto` (default — spreads across idle GPUs first, packs only when queued work needs a clean GPU), `spread`, or `pack`.
- **GPU run limit**: `perilea node update <name> --max-gpu-runs <n>` caps concurrent GPU runs on a node (`0` = no limit). Set it on a node with little system RAM before you submit shared runs.
- **Node selection**: omit `nodes` or use `["auto"]` to let the Hub choose across online nodes; specify node names (from `perilea status --json`) when targeting a specific GPU class.

## 5. Non-Negotiable Guardrails

- Always pass `--json` when parsing command output programmatically.
- Never run unmonitored `tmux`/`nohup`/background GPU training when Perilea is available.
- Never skip `smoke` before `variant snapshot`, and never skip `--dry-run` before `plan submit`.
- Remove workspaces only with `perilea workspace close`, never by deleting the directory.
- Never confirm a sweep winner on the seeds that selected it: use fresh seeds and check `reused_count: 0` in the dry run.
- Never treat `null` as `0`, never ignore `single_cell_driven` or `condition_mismatch`, and never record a formal conclusion without `--evidence-id` when a comparison exists.

## References

Read these only when you need detailed schemas or command flags:
- [Plan, Experiment & Output Schemas](./references/plan-and-exp-schema.md) — full `exp.yaml`, `plan.yaml` (`matrix`, `steps`, `uses`, `all()`, `arms`, `scheduling`, `research`), `results.json`, `resolved_config.json`, and `PERILEA_UPSTREAM_MANIFEST` formats.
- [CLI Reference](./references/cli-reference.md) — common subcommands and flags for execution, inspection, artifacts, nodes, and garbage collection.
