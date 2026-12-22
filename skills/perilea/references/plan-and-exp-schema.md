# Perilea Plan, Experiment & Output Schemas

## 1. Experiment Declaration (`perilea exp upsert <exp> --file exp.yaml`)

Upsert replaces the complete configuration. The CLI resolves relative repository, dataset and base weight paths from its working directory. Prefer absolute Hub paths. Use `ignore_args` in CLI files, `--ignore-arg` in flags and `fingerprint_ignore_args` in MCP `exp_upsert`.

YAML or JSON (`-` reads stdin). Unknown fields are rejected. `name` is optional when provided as the positional argument; if present it must match.

```yaml
name: my-exp
repo_path: /abs/path/to/ml-repo
note: "Short experiment summary"
env_spec:
  project_path: "."           # relative to repo root; builds cached uv env from uv.lock/pyproject.toml
  python: ""                  # optional explicit python executable path
env:
  OMP_NUM_THREADS: "4"
datasets:
  - name: main                # sets PERILEA_DATA_DIR (if 1 dataset) and PERILEA_DATA_MAIN_DIR
    path: /abs/path/to/dataset
    manifest_path: ""         # optional manifest file path
    exclude:
      - "*.tmp"
      - "cache/**"
base_weights:
  - name: pretrained          # cached into PERILEA_WEIGHTS_DIR
    path: /abs/path/to/weights.pt
result_files:                 # optional; overrides defaults (results.json, metrics.json, results.csv)
  - results.json
  - resolved_config.json
ignore_args:                  # optional args excluded from run fingerprints
  - "--log-interval"
```

## 2. Plan Specification (`perilea plan submit plan.yaml`)

Submit exactly one plan object. Unknown fields and trailing documents are rejected. A `.json` path requires JSON. Other extensions and stdin (`-`) accept JSON or YAML, including flow-style YAML.

### Full Example (Matrix + DAG + Fan-in + Research Intent)

```yaml
experiment: my-exp
name: ablation-loss-v2
variants:
  - baseline
  - focal_v2
matrix:
  seed: [0, 1, 2]
steps:
  - name: train
    kind: train                     # optional; defaults to step name
    scope: matrix                   # matrix (default) | plan
    gpus: 1
    gpu_memory_mib: 0               # 0/omitted = exclusive GPU; >0 = shared VRAM reservation
    nodes: []                       # optional step-level node filter (matrix scope only)
    stall_timeout_seconds: 1800     # optional log-idle threshold
    command:
      - python
      - train.py
      - --seed
      - "{seed}"                    # matrix axis placeholder
      - --data
      - "$PERILEA_DATA_DIR"
      - --out
      - "$PERILEA_OUTPUT_DIR"
    env:
      LOG_LEVEL: "info"
    venv_path: ""                   # optional explicit venv on Worker
    artifacts:
      - name: best_ckpt
        path: checkpoints/best.pt   # relative to PERILEA_OUTPUT_DIR
    result_files:                   # optional; omitting conventional names triggers a warning
      - results.json
      - resolved_config.json

  - name: eval
    after: ["train"]                # same-cell dependency on train
    uses:
      CKPT: "@train:best_ckpt"      # exposes local path as $PERILEA_REF_CKPT
    gpus: 1
    gpu_memory_mib: 8192            # profiled eval can share a high-VRAM GPU
    command:
      - python
      - eval.py
      - --seed
      - "{seed}"
      - --ckpt
      - "$PERILEA_REF_CKPT"
      - --out
      - "$PERILEA_OUTPUT_DIR/results.json"

  - name: report
    scope: plan                     # runs once on Hub local node; never specify `nodes`
    code: baseline                  # REQUIRED for scope: plan (variant name or git ref)
    after: ["all(eval)"]            # fan-in across all cells of eval
    on_upstream_failure: skip       # skip (default) | run_partial
    gpus: 0
    command:
      - python
      - report.py
      - --manifest
      - "$PERILEA_UPSTREAM_MANIFEST"
      - --out
      - "$PERILEA_OUTPUT_DIR/summary.md"

scheduling:
  nodes: ["auto"]                   # optional node pool
  prefer_same_node_for_deps: true
  reuse_completed: true             # default true
  max_retries: 1                    # automatic retries before slot fails & blocks downstream
  gpu_packing: auto                 # auto (default) | spread | pack

research:                           # optional; never enters run fingerprints or idempotency keys
  hypothesis: "Focal loss v2 reduces false positives at fixed 0.90 recall without losing mAP50."
  baseline: baseline
  changed_vars:
    loss_type: focal_v2
  changed_vars_by_arm: {}           # arms plans: expected vars per candidate arm (see Named Arms)
  controlled_vars:
    epochs: 30
    lr: 0.001
  primary_metric: mAP50
  primary_step: eval
  required_metrics: ["mAP50", "fp_per_image", "recall"]
  side_effect_metrics: ["fp_per_image", "latency_ms"]
  acceptance_criteria:
    - metric: mAP50
      step_name: eval
      comparator: gte               # gt | gte | lt | lte | eq
      threshold: 0.005
      against_baseline: true
    - metric: fp_per_image
      step_name: eval
      comparator: lte
      threshold: 0.035
      against_baseline: false
      condition:
        operating_point: fixed_recall
        target_recall: 0.90
  follows_judgment_id: ""           # optional prior judgment ID in same experiment
  addresses_questions:
    - "Does focal_v2 hold across all 3 seeds without single-seed dominance?"
  alternative_hypotheses:
    - name: threshold_shift
      description: "Gain comes only from confidence threshold shift."
      prediction: "fp_per_image improves at fixed_confidence but not fixed_recall."
      distinguishing_check: "Enforce operating_point=fixed_recall at target_recall=0.90."
  resource_budget:
    max_runs: 16
    max_gpu_runs: 12
    note: "Keep within single ablation budget"
```

### Key Plan Rules

For dataset names and reference aliases, uppercase the name and replace each character outside `A–Z`, `0–9` and `_` with `_`. For example, `train-set` gives `PERILEA_DATA_TRAIN_SET_DIR` and `best.ckpt` gives `PERILEA_REF_BEST_CKPT`. Names that collide after normalization are rejected within each category. The Worker expands variables once in command arguments only.

Run or step `result_files` override experiment settings, which override the defaults (`results.json`, `metrics.json`, `results.csv`). The Hub takes the first valid collected metrics object in order of `results.json`, then `metrics.json`. Keep each metrics or resolved config JSON object within 8 MiB.

- **Placement**: omitted GPU count defaults to zero. Request GPUs for positive VRAM reservations. Step nodes intersect the plan pool, with empty or auto inheriting it.
- **Matrix placeholders**: Use `{axis}` inside `command` args. Any matrix axis not referenced in at least one matrix-scoped step triggers a pre-submit warning.
- **Variable substitution**: `$PERILEA_*` and `${PERILEA_*}` are substituted once by the Worker; unresolved tokens remain unchanged.
- **Artifacts & `uses`**: Upstream artifact paths are relative to `$PERILEA_OUTPUT_DIR`. Downstream steps reference them with `uses: { ALIAS: "@<step>:<artifact_name>" }` and read `$PERILEA_REF_<ALIAS>`.
- **Fan-in (`scope: plan`)**: Must set `code` (a variant name or Git ref), cannot set `nodes` (always runs on a Hub local node), and receives `$PERILEA_UPSTREAM_MANIFEST`.
- **Reuse safety**: Active reuse requires matching GPU count, `gpu_memory_mib`, compatible node placement, and output declarations covering every requested `(artifact name, relative path)` pair and explicit step `result_files`; an incompatible active match blocks the slot. Completed reuse requires matching GPU count and present copies of every declared step artifact collected from the requested relative path and every explicit step `result_files`.

### Comparison Patterns

| Pattern | Plan shape | Compare |
| --- | --- | --- |
| 1. Code only | `variants: [base, cand]`, `matrix: {seed}` | `--baseline <variant>` → `cmp:v1:` |
| 2. Same-code sweep | `variants: [base]`, `matrix: {lr, wd, seed}` | `--group-by lr,wd [--baseline-value <json>]` → `cmp:v2:` |
| 3. Code + arguments | `arms: [...]`, `matrix: {seed}` | `--baseline <arm>` → `cmp:v2:` |

Without `--plan`, only observed cohorts appear. Named Arms form a cohort per plan. A variants plan forms a sweep cohort when at least one non-`seed` axis has more than one value. Other matrix runs belong to the general cohort. A shared run may also appear there through a general plan. An explicit baseline applies only to the general cohort in this mode.

### Same-Code Sweep (Pattern 2)

```yaml
experiment: my-exp
name: lr-wd-sweep
variants: [baseline]
matrix:
  lr: [0.001, 0.01]
  wd: [0.01, 0.1]
  seed: [1, 2]
steps:
  - name: train
    gpus: 1
    command: [python, train.py, --seed, "{seed}", --lr, "{lr}", --wd, "{wd}"]
    artifacts:
      - {name: best_ckpt, path: checkpoints/best.pt}
  - name: eval
    gpus: 1
    after: [train]
    uses: {CKPT: "@train:best_ckpt"}
    command: [python, eval.py, --seed, "{seed}", --ckpt, "$PERILEA_REF_CKPT"]
```

Both abbreviated plans assume training writes `checkpoints/best.pt` under the output directory and evaluation writes `results.json` there. Fetch by logical name `<run-id>:best_ckpt`.

- `perilea compare <exp> --plan <P> --step eval --group-by lr,wd` selects evaluation rows. Rows separate cohort, arm or variant, revision, step and group. Row means count observations. Paired deltas use successful matched residual cells after collapsing repeats, excluding the baseline row and missing pairs. Leave-one-out needs at least two matched cells. Add `--baseline-value '{"lr":0.001,"wd":0.01}'` (typed JSON with every group axis) for paired deltas and leave-one-out. See [CLI Reference](./cli-reference.md#comparison-conclusions--handover).
- In a `--group-by` comparison even with `--baseline-value`, `against_baseline` acceptance does not apply.

### Named Arms (`arms`)

Use `arms` instead of `variants` when candidates differ in both code and arguments, including a flag that only some candidates pass.

```yaml
experiment: my-exp
name: focal-gamma
arms:
  - name: base                      # label; unique in the plan
    code: base                      # existing variant whose code the arm runs
  - name: focal_g1
    code: focal
    vars: {gamma: 1}                # plan-only scalars: string, number, or boolean
    extra_args:                     # per matrix step argv appended to that step's command
      train: ["--gamma", "{gamma}"]
  - name: focal_g2
    code: focal
    vars: {gamma: 2}
    extra_args:
      train: ["--gamma", "{gamma}"]
matrix:
  seed: [1, 2, 3]
research:
  hypothesis: "Focal loss with gamma > 0 beats the old loss."
  baseline: base                    # must name an arm
  primary_metric: mAP50
  primary_step: eval
  changed_vars_by_arm:              # expected resolved_config.json values per candidate arm
    focal_g1: {gamma: 1}
    focal_g2: {gamma: 2}
steps:
  - name: train
    gpus: 1
    command: [python, train.py, --seed, "{seed}"]
    artifacts:
      - {name: best_ckpt, path: checkpoints/best.pt}
  - name: eval
    gpus: 1
    after: [train]
    uses: {CKPT: "@train:best_ckpt"}
    command: [python, eval.py, --seed, "{seed}", --ckpt, "$PERILEA_REF_CKPT"]
  - name: report
    scope: plan
    code: base
    after: ["all(eval)"]
    command: [python, report.py, --manifest, "$PERILEA_UPSTREAM_MANIFEST"]
```

- **Rules**: a plan declares `variants` or `arms`, never both. `code` names an existing variant of the experiment, and an arm `name` cannot be the name of another variant. `vars` keys cannot be matrix axes. `extra_args` keys name matrix-scoped steps. Every `{placeholder}` in the assembled command must be an arm var or a matrix axis.
- **Execution**: an arm's run gets `MatrixVars` = matrix cell ∪ arm `vars`. Steps without `extra_args` for the arm run the plain step command.
- **Reuse**: a matrix run's identity uses the arm's code and vars, not its name, so renaming an arm can preserve reuse when commands, inputs, bindings and placement remain compatible. Two arms with the same code, vars, and argv share runs, and the dry run warns that they are not independent observations. A `scope: plan` step of an arms plan never reuses a report of another plan.
- **Design verification**: expected changed vars come from arm `vars`, then matrix values, then `research.changed_vars_by_arm`, then `research.changed_vars`.
- **Compare and conclude**: `--group-by` does not apply to arms plans. Conclude on the experiment with `--plan` and `--evidence-id`, never on `<exp>/<arm>`.
- **Fresh seeds**: when an arm confirms a winner from a pattern 2 sweep, use seeds that the sweep did not use, and check `reused_count: 0`, `pending_downstream_count` and individual slots for deferred reuse.

## 3. Standard Output & Manifest Formats

### `$PERILEA_OUTPUT_DIR/results.json`

```json
{
  "mAP50": 0.742,
  "recall": 0.900,
  "fp_per_image": 0.031,
  "tiny_ap": null,
  "metric_context": {
    "fp_per_image": {
      "operating_point": "fixed_recall",
      "target_recall": 0.90
    }
  }
}
```

- Top-level numeric keys become ledger metrics.
- Use `null` (not `0`) for undefined metrics so `compare` flags them under `missing_metrics` instead of corrupting means.
- `metric_context.<metric>` is checked against `research.acceptance_criteria[].condition`.

### `$PERILEA_OUTPUT_DIR/resolved_config.json`

```json
{
  "loss_type": "focal_v2",
  "epochs": 30,
  "lr": 0.001,
  "seed": 0
}
```

Used by `design_verification` to verify `changed_vars` and `controlled_vars` against what the trainer actually applied.

### `$PERILEA_UPSTREAM_MANIFEST` (for `scope: plan` steps)

```json
{
  "plan_id": "01...",
  "experiment_id": "01...",
  "step_name": "report",
  "entries": [
    {
      "slot_id": "01...",
      "step_name": "eval",
      "variant_name": "focal_v2",
      "variant_id": "01...",
      "variant_revision": 1,
      "matrix_vars": {"seed": 0},
      "arm_name": "focal_g1",
      "arm_vars": {"gamma": 1},
      "run_id": "01...",
      "status": "succeeded",
      "hub_run_dir": "/path/to/hub/runs/01...",
      "output_log_path": "/path/to/hub/runs/01.../output.log",
      "result_paths": {
        "results.json": "/path/to/hub/runs/01.../results.json"
      }
    }
  ]
}
```

`variant_name` keeps the initial name of a renamed variant, as `PERILEA_RUN_NAME` does.

`arm_name` and `arm_vars` appear only in arms plans. `matrix_vars` then holds the matrix cell alone, without the arm vars.
