# Perilea CLI Reference

All Hub client commands support the persistent global flags:
- `--json` — print machine-readable JSON output (recommended for agents)
- `--hub-home <dir>` — Hub home directory containing `hub.sock` (default: `$PERILEA_HOME/hub` or `~/.perilea/hub`)

`perilea --version` or `perilea version` prints the binary version.

## Health & Status

```sh
perilea health --json
perilea status [<target> | --exp <exp> | --plan <id> | --run <id>] --json
```

Global status counts finished `scratch` runs but ignores their failures and health flags for `WARN`. Check the experiment, plan or run directly for those diagnostics. Active scratch issues and unresolved lost-run GPU reservations still raise global warnings.

## Find ledger IDs

```sh
perilea exp list [--include-archived] [--limit <n>] --json
perilea variant list <exp> [--include-archived] [--limit <n>] --json
perilea plan list [exp] [--include-archived] [--limit <n>] --json
perilea run list [exp] [--include-archived] [--limit <n>] --json
```

MCP `ledger_list` takes `kind` (`experiments`, `variants`, `plans` or `runs`), `include_archived` and `limit`. Omit `experiment_name` for experiments and supply it for variants. It is optional for plans and runs. Read `items` in order. If `truncated` is true, increase the limit or use zero for all entries. Upgrade and restart the Hub if it lacks list support.

## Experiments & Variants

```sh
# Upsert replaces the full config. CLI files and MCP accept ignore_args or fingerprint_ignore_args.
# --fingerprint-ignore-arg is an alias of --ignore-arg. Use one spelling.
perilea exp upsert <exp> --repo <path> \
  [--note <text>] \
  [--python <path>] [--env-project <relpath>] \
  [--env KEY=VALUE]... \
  [--dataset name=path]... [--dataset-exclude name=pattern]... \
  [--base-weight name=path]... \
  [--result-file <relpath>]... \
  [--ignore-arg <arg>]... [--fingerprint-ignore-arg <arg>]... --json

# Or from a YAML/JSON file or stdin (-) — cannot be combined with individual flags
perilea exp upsert <exp> --file <exp.yaml|-> --json

# Snapshot immutable variant revision (from working tree, --from-run, or --ref)
# Without --repo-path or --from-run, a cwd inside a linked worktree of the
# experiment repo selects that worktree; --ref resolves there first, then in the code store
perilea variant snapshot <exp>/<var> \
  [--parent <parent-var>] [--note <text>] \
  [--from-run <run-id> [--allow-unsuccessful] | --ref <git-ref>] \
  [--repo-path <dir>] \
  [--clean-only] \
  [--max-untracked-file-bytes <N>] [--max-untracked-total-bytes <N>] --json

# --from-run requires success in the same experiment unless --allow-unsuccessful
# (MCP allow_unsuccessful_run) waives status. It excludes --clean-only and --repo-path.
# Promotion omits worktree provenance. --ref ignores cleanliness and untracked limits.
# Output reports source_worktree,
# source_commit, and dirty for working-tree snapshots and for --ref snapshots that
# resolve in a worktree; any other --ref snapshot reports source_commit alone.

# Rename, archive, restore, or delete. Commands take the current name.
# delete works only on a target without any reference; archive hides it and blocks new work.
perilea exp rename <exp> <new-name> --json
perilea exp archive|unarchive|delete <exp> --json
perilea variant rename <exp>/<var> <new-name> --json
perilea variant archive|unarchive|delete <exp>/<var> --json

# Diff two variant revisions or run IDs (code + args/inputs)
perilea diff <refA> [<refB>] [--exp <exp>] --json

# Extract a run's immutable code snapshot into a local directory
# Use an empty directory. The extractor checks symlinks and rejects unsafe paths.
perilea checkout <run-id> --dir <dest-dir> --json
```

> Note: the lifecycle commands and `--include-archived` need a Hub that lists `ledger_lifecycle` in `perilea health --json` capabilities; otherwise the CLI fails before it sends anything. Old names still work for reads and are refused for new writes (idempotent `conclude` and `plan submit` replays with matching `--client-request-id` still return the original record). JSON name fields keep initial names (`current_names` and `CurrentName` give current names for display), and `PERILEA_RUN_NAME` keeps the initial name. MCP: `ledger_manage`.

## Single Runs & Smoke Runs

```sh
# Scratch verification from current working tree (default priority 100; excluded from compare)
# A cwd inside a linked worktree of the experiment repo selects that worktree unless --repo-path is set
perilea smoke <exp> [--base <var>] [--repo-path <dir>] \
  [--node <name>] [--gpus <N>] [--gpu <id>]... \
  [--gpu-memory-mib <MiB>] [--gpu-packing auto|spread|pack] \
  [--venv <path>] [--env KEY=VALUE]... \
  [--result-file <relpath>]... [--artifact name=path]... \
  [--stall-timeout <sec>] [--priority <N>] [--step <name>] [--kind <name>] \
  --json -- <cmd...>

# Single formal run for a saved variant
perilea run <exp>/<var> \
  [--matrix key=value]... \
  [--node <name>] [--gpus <N>] [--gpu <id>]... \
  [--gpu-memory-mib <MiB>] [--gpu-packing auto|spread|pack] \
  [--venv <path>] [--env KEY=VALUE]... \
  [--result-file <relpath>]... [--artifact name=path]... \
  [--stall-timeout <sec>] [--priority <N>] [--step <name>] [--kind <name>] \
  --json -- <cmd...>

# Cancel a single run
perilea cancel <run-id> [--timeout 30] --json
```

When you omit `--repo-path`, `smoke` and `variant snapshot` use the experiment repository path if the current directory is outside Git or in another repository. Git operational errors stop submission.

> Note: `--repo-path` and linked-worktree selection need a Hub that lists `worktree_repo_path` in `perilea health --json` capabilities; otherwise the CLI fails before it submits anything. MCP `smoke_run` and `variant_snapshot` take an explicit `repo_path` (a Hub host path) and never infer it from the working directory.

## Workspaces (CLI only)

```sh
# Open a detached worktree locked as perilea:<exp>/<var>; no branch is created.
# Start: --ref | --rev, else the latest saved variant revision, else the frontier HEAD.
# Default dir: <main-worktree-parent>/.perilea-worktrees/<repo-name>/<exp>/<var>
perilea workspace open <exp>/<var> [--dir <path>] [--ref <git-ref> | --rev <n>] --json

# List the experiment's workspaces from Git worktree metadata (path, head_commit, locked, dirty, missing)
perilea workspace list <exp> --json

# Remove a workspace after the safety checks pass
perilea workspace close <exp>/<var> [--discard-dirty] [--discard-ignored] --json
```

A refused `workspace close` changes nothing. Use `--discard-dirty` only to discard uncommitted or untracked changes and `--discard-ignored` only to discard gitignored files. Neither flag overrides these guards.

- Perilea must have locked the worktree.
- A branch, tag, remote-tracking ref, or permanent code store ref (variant revision or plan code ref) must hold the detached HEAD commit. Smoke and staging refs do not count. Run `variant snapshot` from the workspace to pin the commit.
- Wait for any snapshot in progress or active run using the workspace to finish.
- A pending or active slot of an active or paused plan can hold a workspace path before the first run or while a failed run awaits retry. A failed plan alone does not hold the workspace.

## Plans

```sh
perilea plan submit <plan.yaml|plan.json|-> [--scratch] [--dry-run] [--client-request-id <id>] --json
perilea plan preview <plan.yaml|plan.json|-> --json
# Preview a rehearsal with submit, then omit --dry-run to execute.
perilea plan submit plan.yaml --scratch --dry-run --json
perilea plan status <plan-id> --json
perilea plan pause <plan-id> --json
perilea plan resume <plan-id> --json
perilea plan cancel <plan-id> [--timeout 30] --json
perilea plan retry <run-id> [--slot <slot-id>] --json
perilea plan mark-lost <run-id> [--reason <text>] [--force-release] --json
```

- Submit exactly one plan object. Unknown fields and trailing documents are rejected. A `.json` path requires JSON. Other extensions and stdin (`-`) accept JSON or YAML, including flow-style YAML. Preview without a client request ID. Use a fresh ID for each submission. Replaying an ID can return the original plan.
- Use `mark-lost --force-release` only for an already lost run with an assigned node on a permanently dead host (check the assigned node and outstanding reservation first; unassigned lost runs return conflict, and a node-bound lost run without a remaining reservation is a no-op). It releases GPU and node reservations without killing the workload or changing the run status. The Hub must advertise `lost_force_release`.
- Plans with nonempty `research.metric_directions` require the `metric_directions` capability for preview and submission (this field does not trigger a ledger v4 upgrade).
- Before submitting a live plan that uses `--scratch`, nonempty `arms[].steps`, or `uses: run:<id>:<artifact>`, check the [ledger upgrade rules](./plan-and-exp-schema.md#ledger-upgrade).
- Read `.plan_slots` from `status --plan <id> --json` and `.slots` from `plan status <id> --json`. Both expose `.plan.Spec.scheduling.max_retries`, including the default `0` even if absent from storage. A research plan cancelled before its first binding can show `unverified` with `no_succeeded_runs`.
- Specify `--slot` from plan status for a shared run. Without it the Hub prefers the creating plan when selecting a binding.
- `plan retry` works on a cancelled run when its plan has one slot. A cancelled plan with two or more slots rejects it.

## Events & Logs

```sh
# Block until new events arrive or timeout elapses; resume after last_seq
# Experiment-only waits have no terminal condition. After terminal, check .run.Status or .plan.Status via `perilea status --run/--plan --json`.
perilea wait-event [--after-seq 0] [--plan <id>] [--run <id>] [--exp <name-or-id>] [--timeout 30] [--full] [--limit <n>] --json

# Read run logs
perilea logs <run-id> [--tail 100] [--grep <regex>] [--follow | -f] [--poll-interval 1s] [--raw] --json
perilea logs <id> --list-files --json
perilea logs <id> --file <relpath> [--tail N] [--raw] --json
```

- Use paths relative to `out/`. Listings return up to 1,000 paths. File reads prefer collected copies, then the live Worker (20 lines by default, at most 64 KiB). Check warnings and truncation. Neither read supplies evidence. File tails reject grep and follow.
- Use `--raw` to preserve carriage returns. Read-only MCP `logs_tail` accepts `run_id` with `list_files: true` or `file` and optional `tail_lines`. Set `raw: true` for unfolded log or file text.

- `wait-event` (MCP `wait_event`) summarizes `conclusion_recorded` as `judgment_id`, `decision` and `evidence_id`. Use `--full` (MCP `payload="full"`) for the original payload.
- `--limit` (MCP `limit`) defaults to zero for all matching events. Pass `last_seq` back as `--after-seq` and drain `has_more` even if `terminal` is true. For a run or plan, stop when `terminal` is true and `has_more` is false or absent.
- `logs --follow` prints every line written between two polls up to 10,000 lines and 16 MiB. Beyond that it warns on stderr that lines may be missing, also with `--json`. After the run ends, read the full log with `perilea artifact fetch <run-id>:output.log --out <file>`. A lost run has no collected log; `logs <run-id> --tail 10000` reads the newest lines while its Worker is reachable.
- With an older Worker that returns no line offsets, `--follow` keeps only the newest `max(--tail, 100)` lines per poll and gives no warning.

## Comparison, Conclusions & Handover

```sh
# Compare variants across cells with paired deltas, LOO sensitivity, missing metrics & side effects
perilea compare <exp> [--plan <plan-id>]... [--baseline <var|arm>] [--step <step>] [--all-revisions] [--include-archived] \
  [--group-by <axis,...>] [--baseline-value '<json-object>'] --json

# Record an evidence-bound judgment or update notes/conclusions
perilea conclude <exp>[/<var>] \
  [--decision <text>] [--rationale <text>] \
  [--limitation <text>]... [--next-question <text>]... \
  [--evidence-id <cmp:...>] [--more-evidence '<json-object>']... \
  [--plan <plan-id>] [--baseline <var|arm>] [--step <step>] [--all-revisions] [--include-archived] \
  [--group-by <axis,...>] [--baseline-value '<json-object>'] \
  [--supersedes <judgment-id>] \
  [--transition initial|maintained|revised|superseded] \
  [--transition-reason <text>] \
  [--note <text>] [--conclusion <text>] \
  [--pin-artifact <run-id>:<name>]... \
  [--client-request-id <id>] --json

# Restore experiment/variant handover brief
perilea brief <exp> [--variant <var>] [--full] [--judgment <id>] --json
```

Repeat `--plan` for independent reports in input order. Omission or one ID keeps the single report. MCP `compare` accepts either `plan_id` or a nonempty `plan_ids` array. IDs must be distinct and nonblank. Use each batch item’s `query` and `evidence_id` directly. Never pool the reports or infer the query from rows.

For a single judgment, repeat `--more-evidence` up to seven times alongside the primary `--evidence-id`. MCP `conclude.more_evidence` takes an array of `{compare_query, evidence_id}` objects. The alias `query` must agree with `compare_query` if both appear. Use distinct comparisons from one experiment. The Hub must advertise `multi_evidence_conclude`. The combined frozen payload limit is 8 MiB for multiple comparisons. A stale comparison or failed pin aborts the entire judgment. On retry, preserve the target, primary plan and ordered evidence IDs. Both brief modes cover linked plans, drift and run availability across all evidence.

`brief` defaults to a summary. Resolve `latest_judgment_id` in `history` or, for a listed variant, in `variant_judgments`. Legacy decisions can still use `latest_judgment`. The `evidence_id` refers to the stored comparison. Use `--full` (MCP `detail="full"`) for all details or `--judgment <id>` (MCP `judgment_id`) for one full entry in `history`.

`conclude --supersedes` also accepts `--supersedes-judgment-id`. MCP accepts `supersedes_judgment_id` or `supersedes`. Conflicting values fail.

Supply a note, conclusion or judgment flag. In the CLI, `--plan` links the judgment and is insufficient by itself. `initial` excludes `--supersedes`. A predecessor defaults the transition to `revised`. For `conclude`, use a ledger-wide unique `--client-request-id` (MCP `client_request_id`). Include the target, for example `<exp>-<var>-<id>` or `<exp>-<id>`. The format is optional. Reuse an ID only for a retry of the same judgment.

> Note: `--baseline`, `--step`, `--all-revisions`, `--include-archived`, `--group-by`, and `--baseline-value` on `conclude` require `--evidence-id` and must match the `compare` query that produced that `evidence_id`.

> Note: `--pin-artifact` needs a judgment flag or `--conclusion`. It pins with the judgment, or records nothing. Each artifact must belong to a run of the experiment and have a copy on the Hub or a local node; run `artifact pull` first for a remote-only file. MCP: `pin_artifacts` as `[{"run_id": ..., "name": ...}]`.

Comparison patterns:

| Pattern | Compare | Evidence | Conclude |
| --- | --- | --- | --- |
| Code-only `variants` | `--plan <P> --baseline <var>` | `cmp:v1:` or `cmp:v2:` | `<exp>` or `<exp>/<var>` |
| Same-code sweep | `--plan <P> --group-by lr,wd [--baseline-value '{"lr":0.001,"wd":0.01}']` | `cmp:v2:` | `<exp> --plan <P> --group-by ...`; `--decision hold` without a baseline |
| Named `arms` | `--plan <P> --baseline <arm>` | `cmp:v2:` | `<exp> --plan <P>` only; `<exp>/<arm>` fails |
| Experiment-wide | no `--plan` | `cmp:v1:` or `cmp:v2:` | `<exp>` |

- `--include-archived` adds archived variants to an experiment-wide comparison (no `--plan`); a plan comparison always includes them. MCP: `include_archived` on `compare` and in `conclude`'s `compare_query`.
- `--group-by` requires `--plan`, names declared matrix axes, and does not combine with an arms plan. `--baseline-value` requires `--group-by` and gives a value for every group axis as typed JSON (`1e-3` matches `0.001`; `"0.001"` does not).
- Without `--plan`, only observed cohorts appear. Each Named Arm plan and each sweep plan (more than one value on a non-`seed` axis) gets its own cohort. When successful runs for the same variant, revision and step conflict in execution conditions, each participating ordinary plan moves its current slots into a separate `kind: "plan"` cohort. A shared run can also appear in the general cohort through an unsplit plan.
- The experiment-wide `--baseline` applies to general and ordinary plan cohorts. Named Arm cohorts ignore it. Sweep cohorts use no baseline. Without an applicable query baseline, an ungrouped plan comparison or an ordinary or Named Arm plan cohort uses `research.baseline` for interpretation only, with no row delta.
- Pass the returned `evidence_id` unchanged to `conclude`. Named Arm, grouped and partitioned comparisons use `cmp:v2:`. So do plan comparisons with nonempty `research.metric_directions` and comparisons containing a blocked run or a cancelled run with a `shared_gpu:` warning. Other nonempty comparisons use `cmp:v1:`, including ungrouped variants plans without those triggers.
- Rows separate cohort, arm or variant, revision, step and group. Row means count observations. Residual cells omit the group axes. Paired deltas use successful matched residual cells after collapsing repeats, excluding the baseline row and missing pairs. Leave-one-out needs at least two matched cells. Without `--baseline-value`, grouped reports omit deltas and pairs but may include limitations and missing metrics.
- The CLI and MCP `compare` fail when the Hub does not echo the requested `group_by`, as an older Hub returns merged averages. Upgrade the Hub.
- MCP: `compare` takes `group_by` and `baseline_value`; `conclude` takes them in `compare_query`; `plan_submit` takes `spec.arms`.
- When you confirm a sweep winner with a new plan, use fresh seeds and check `reused_count: 0` in `plan submit --dry-run`, so reuse cannot turn exploratory runs into confirmatory evidence.

## Artifacts

Use logical names (`best_ckpt` for a declaration pointing to `checkpoints/best.pt`). Pull and judgment pinning require the Hub capability `artifact_protection`.

```sh
perilea artifact list <run-id> --json
perilea artifact pin <run-id>:<name> --json      # or --id <artifact-id>
perilea artifact unpin <run-id>:<name> --json    # or --id <artifact-id>
perilea artifact pull <run-id>:<name> --json     # verified Hub copy of a Worker file
perilea artifact fetch <run-id>:<name> [--out <local-path>] --json
```

## Nodes, Service Lifecycle, Backup & Garbage Collection

```sh
perilea node list --json
# Local (default) and persistent need a work root. Both remote modes need an SSH target.
perilea node register <name> --mode local|persistent|ephemeral [--work-root <path>] [--ssh-target <target>] --json
perilea node sync <exp> [--nodes n1,n2] --json
perilea node upgrade (<name> | --all) --json
perilea node update <name> --max-gpu-runs <n> --json  # 0 = no limit
perilea node drain <name> --json
perilea node undrain <name> --json
perilea node retire <name> --json
perilea node teardown <name> [--policy pull_best|pull_all|pull_pinned|none] --json

# Service lifecycle, hot backup, and bundled skill sync
perilea hub start [--home <dir>] [--dist-dir <dir>] [--poll-interval 15s] [--disconnect-timeout 1m]
perilea worker start [--root <dir>]
perilea worker dial-stdio [--root <dir>]
perilea mcp [--hub <socket-or-address>]  # prefer the local socket or SSH over cleartext HTTP
perilea up [--restart] [--wait-timeout 15s] [--work-root <path>] [--node-name <name>] [--dist-dir <dir>] --json
perilea down [--work-root <path>] --json
perilea hub install [--home <dir>] [--poll-interval 15s] [--disconnect-timeout 1m] [--dist-dir <dir>] --json
perilea worker install [--root <dir>] --json
perilea backup [--out <archive.tar.gz>] --json
perilea skill install [--target auto|all|antigravity|codex|agents | --dir <path>] [--dry-run] --json

# GC intersects filters. Require positive age, --smoke, --run-outputs or --superseded.
# Preview first with --dry-run (pinned and active-input artifacts stay protected)
perilea gc [--exp <exp>] [--older-than 30d|12h] [--superseded] [--smoke | --run-outputs] [--dry-run] --json

# Preview unregistered out/ and work/ files of failed or cancelled formal runs.
# Remote previews appear as protected. Live cleanup can delete remote files.
perilea gc --run-outputs --dry-run --json
```

- MCP has no tools for Hub or service lifecycle commands, `node upgrade`, `backup`, `health`, `workspace`, `gc` or standalone `run` submission. Use the CLI. `perilea mcp --hub` selects a Hub socket or HTTP address.
- `--dist-dir` defaults to `$PERILEA_DIST_DIR`. `perilea hub start --poll-interval` sets the base Worker polling interval (default 15s; active runs probe faster at 5s with full polls every third tick and targeted wakeups, and repeated offline failures back off).
- On the Hub, `GET /v1/health` reports status, version, home and capabilities. `GET /v1/backup` streams a gzipped tar archive of `hub.db`, `manifest.json` and, when refs exist, `code.bundle`. A successful `perilea backup` replaces the destination atomically. A failed or interrupted backup leaves an existing file unchanged.
- `gc --run-outputs` requires the `run_outputs_gc` capability in `perilea health --json`.
- On success, `node register --json` returns the node object directly in local mode. In remote SSH modes (`persistent` and `ephemeral`), it returns an envelope with the node under `node` and the SSH checks under `preflight`.
- `node sync` and `gc` print the full report and exit with code 1 if any node or collection item fails. Read the report even on failure, including with `--json`. MCP `node_sync` sets `isError` and keeps the full report.
- `node update --max-gpu-runs` caps the concurrent GPU runs on a node. Queued GPU runs wait for capacity. At the limit, a new `smoke` or `run` with explicit `--gpu` IDs fails with a conflict and creates no run. Missing assets can fail first. Active run reuse and CPU runs are unaffected. A lower limit stops no active run.
- `node upgrade` fails when the restarted Worker version differs from the Hub version. `--all` tries every non-retired persistent remote node, then exits nonzero with each failure. With `--json`, successful nodes are in `results` and failed nodes are in `failures` (`node`, `error`). The CLI omits `failures` on success.
