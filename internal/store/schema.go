package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

const schemaVersion = 3

func (s *Store) migrate(ctx context.Context) error {
	// An up-to-date ledger needs no write lock.
	if current, err := s.schemaCurrent(ctx); err != nil || current {
		return err
	}
	return s.writeTx(ctx, true, func(tx *Tx) error {
		var version int
		if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return err
		}
		var steps []string
		switch version {
		case schemaVersion, featureVersion:
		case 0:
			steps = []string{schemaV1, migrationV2, migrationV3}
		case 1:
			steps = []string{migrationV2, migrationV3}
		case 2:
			steps = []string{migrationV3}
		default:
			return fmt.Errorf("unsupported schema version %d (want %d)", version, schemaVersion)
		}
		for _, step := range steps {
			if _, err := tx.ExecContext(ctx, step); err != nil {
				return err
			}
		}
		for _, index := range secondaryIndexes {
			if _, err := tx.ExecContext(ctx, "CREATE INDEX IF NOT EXISTS "+index.name+" ON "+index.on); err != nil {
				return fmt.Errorf("create index %s: %w", index.name, err)
			}
		}
		if len(steps) == 0 {
			return nil
		}
		_, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", schemaVersion))
		return err
	})
}

func (s *Store) schemaCurrent(ctx context.Context) (bool, error) {
	names := make([]string, len(secondaryIndexes))
	for i, index := range secondaryIndexes {
		names[i] = index.name
	}
	list, err := json.Marshal(names)
	if err != nil {
		return false, err
	}
	var version, indexes int
	err = s.writer.QueryRowContext(ctx, `SELECT user_version,
		(SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name IN (SELECT value FROM json_each(?)))
		FROM pragma_user_version`, string(list)).Scan(&version, &indexes)
	if err != nil {
		return false, err
	}
	if version == featureVersion {
		if err := checkRequiredFeatures(ctx, s.writer); err != nil {
			return false, err
		}
		s.hasV4.Store(true)
	}
	return (version == schemaVersion || version == featureVersion) && indexes == len(secondaryIndexes), nil
}

// secondaryIndexes change no stored data, so they are added without a schema version change
// and older version 3 binaries can still open the ledger. A new definition needs a new name.
var secondaryIndexes = []struct{ name, on string }{
	{"idx_runs_status_priority", "runs(status, priority DESC, created_at)"},
	{"idx_runs_node_status", "runs(node_id, status, id)"},
	{"idx_runs_plan", "runs(created_by_plan_id, id) WHERE created_by_plan_id IS NOT NULL"},
	{"idx_runs_exp_var_rev_id", "runs(experiment_id, variant_id, variant_revision, id)"},
	{"idx_events_experiment_seq", "events(experiment_id, seq) WHERE experiment_id IS NOT NULL"},
	{"idx_events_run_seq", "events(run_id, seq) WHERE run_id IS NOT NULL"},
	{"idx_events_conclusions", "events(experiment_id, seq) WHERE type = 'conclusion_recorded'"},
	{"idx_events_conclusion_request", "events(json_extract(payload_json, '$.client_request_id')) WHERE type = 'conclusion_recorded'"},
	{"idx_artifact_loc_path", "artifact_locations(location_kind, node_id, abs_path) WHERE state IN ('present', 'deleting')"},
	{"idx_artifact_loc_node_state", "artifact_locations(node_id, state)"},
	{"idx_artifact_loc_state", "artifact_locations(state, id)"},
	{"idx_run_deps_sha", "run_deps(artifact_sha256)"},
	{"idx_run_deps_upstream_name", "run_deps(depends_on_run_id, artifact_name)"},
	{"idx_plans_experiment_created", "plans(experiment_id, created_at, id)"},
}

// migrationV2 adds per-GPU VRAM reservations. A fresh ledger applies it after schemaV1,
// so fresh and upgraded ledgers have the same runs column order.
const migrationV2 = `ALTER TABLE runs ADD COLUMN gpu_memory_mib INTEGER NOT NULL DEFAULT 0;`

// migrationV3 adds the name tables. experiments.name and variants.name keep the initial name,
// and each target has exactly one current name row. Existing names become current names.
const migrationV3 = `
CREATE TABLE experiment_names (
  name TEXT PRIMARY KEY NOT NULL,
  experiment_id TEXT NOT NULL REFERENCES experiments(id),
  is_current INTEGER NOT NULL CHECK (is_current IN (0, 1)),
  created_at TEXT NOT NULL              -- when the target got this name
);
CREATE UNIQUE INDEX idx_experiment_names_current ON experiment_names(experiment_id) WHERE is_current = 1;

CREATE TABLE variant_names (
  experiment_id TEXT NOT NULL REFERENCES experiments(id),
  name TEXT NOT NULL,
  variant_id TEXT NOT NULL REFERENCES variants(id),
  is_current INTEGER NOT NULL CHECK (is_current IN (0, 1)),
  created_at TEXT NOT NULL,
  PRIMARY KEY (experiment_id, name)
);
CREATE UNIQUE INDEX idx_variant_names_current ON variant_names(variant_id) WHERE is_current = 1;

INSERT INTO experiment_names (name, experiment_id, is_current, created_at)
  SELECT name, id, 1, created_at FROM experiments;
INSERT INTO variant_names (experiment_id, name, variant_id, is_current, created_at)
  SELECT experiment_id, name, id, 1, created_at FROM variants;

ALTER TABLE nodes ADD COLUMN max_concurrent_gpu_runs INTEGER NOT NULL DEFAULT 0;
`

// schemaV1 is the initial version 1 SQLite ledger schema. migrationV2 and migrationV3 extend it.
const schemaV1 = `
CREATE TABLE experiments (
  id TEXT PRIMARY KEY NOT NULL,
  name TEXT UNIQUE NOT NULL,
  note TEXT,
  conclusion TEXT,
  repo_path TEXT NOT NULL,
  config_json TEXT NOT NULL,            -- env_spec, datasets, base_weights, result_files, ignore_args
  created_at TEXT NOT NULL,
  archived_at TEXT
);

CREATE TABLE variants (
  id TEXT PRIMARY KEY NOT NULL,
  experiment_id TEXT NOT NULL REFERENCES experiments(id),
  name TEXT NOT NULL,
  parent_variant_id TEXT REFERENCES variants(id),
  note TEXT,
  conclusion TEXT,
  snapshot_commit TEXT NOT NULL,
  code_tree_hash TEXT NOT NULL,
  revision INTEGER NOT NULL DEFAULT 1,
  source_branch TEXT,
  source_commit TEXT,
  created_at TEXT NOT NULL,
  archived_at TEXT,
  UNIQUE (experiment_id, name)
);

CREATE TABLE variant_revisions (
  variant_id TEXT NOT NULL REFERENCES variants(id),
  revision INTEGER NOT NULL,
  snapshot_commit TEXT NOT NULL,
  code_tree_hash TEXT NOT NULL,
  git_ref TEXT NOT NULL,                -- refs/perilea/<variant_id>/r<rev>
  source_branch TEXT,
  source_commit TEXT,
  created_at TEXT NOT NULL,
  PRIMARY KEY (variant_id, revision)
);

CREATE TABLE plans (
  id TEXT PRIMARY KEY NOT NULL,
  experiment_id TEXT NOT NULL REFERENCES experiments(id),
  client_request_id TEXT UNIQUE,        -- 제출 응답 유실 시 재전송 멱등 보장
  name TEXT,
  spec_json TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('active','paused','completed','failed','cancelled')),
  created_at TEXT NOT NULL
);

CREATE TABLE nodes (
  id TEXT PRIMARY KEY NOT NULL,
  name TEXT NOT NULL,
  mode TEXT NOT NULL CHECK (mode IN ('local','persistent','ephemeral')),
  ssh_target TEXT,
  work_root TEXT NOT NULL,
  instance_id TEXT,                     -- 워커 기동별 고유 ID (재기동·Reconcile 판별)
  gpus_json TEXT NOT NULL,
  resources_json TEXT,
  cache_json TEXT,
  status TEXT NOT NULL CHECK (status IN ('online','degraded','offline','draining','retired')),
  last_heartbeat_at TEXT,
  retired_at TEXT
);
CREATE UNIQUE INDEX idx_nodes_active_name ON nodes(name) WHERE retired_at IS NULL;

CREATE TABLE runs (
  id TEXT PRIMARY KEY NOT NULL,         -- ULID
  experiment_id TEXT NOT NULL REFERENCES experiments(id),
  variant_id TEXT REFERENCES variants(id), -- scope='plan'|'scratch' Run은 NULL
  base_variant_id TEXT REFERENCES variants(id), -- scope='scratch'의 참고·diff 기준 Variant (선택)
  created_by_plan_id TEXT REFERENCES plans(id),
  seq_scope_id TEXT NOT NULL,           -- matrix면 variant_id, plan이면 created_by_plan_id, scratch면 'scratch:'||experiment_id
  seq_num INTEGER NOT NULL,             -- seq_scope_id 내 r1, r2, ...
  scope TEXT NOT NULL DEFAULT 'matrix' CHECK (scope IN ('matrix','plan','scratch')),
  priority INTEGER NOT NULL DEFAULT 0,  -- smoke 기본 100, 일반 0 (비선점 큐 우선순위)
  step_name TEXT NOT NULL,              -- train | eval | report | smoke | custom
  kind TEXT NOT NULL,                   -- train | eval | report | smoke | ...
  attempt INTEGER NOT NULL DEFAULT 1,
  retry_of_run_id TEXT REFERENCES runs(id),
  superseded_by TEXT REFERENCES runs(id),
  idempotency_key TEXT NOT NULL,
  variant_revision INTEGER,             -- scope='plan'|'scratch' Run은 NULL
  snapshot_commit TEXT NOT NULL,
  code_tree_hash TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  matrix_vars_json TEXT NOT NULL,       -- {"seed": 39, ...}
  command_json TEXT NOT NULL,
  declared_env_hash TEXT NOT NULL,
  actual_env_json TEXT,                 -- 워커 preflight 실측 Python/PyTorch/CUDA
  dataset_manifests_json TEXT NOT NULL,
  base_weights_json TEXT NOT NULL,      -- {"yolov5m.pt": "<sha256>"}
  node_id TEXT REFERENCES nodes(id),
  gpu_ids_json TEXT,
  status TEXT NOT NULL CHECK (status IN (
    'queued','blocked','assigned','preparing','running',
    'succeeded','failed','cancelled','lost'
  )),
  health_flags_json TEXT NOT NULL DEFAULT '[]', -- ["stalled","detached","resource_pressure","oom_suspected"]
  last_state_seq INTEGER NOT NULL DEFAULT 0,    -- 워커 상태 보고 단조 순번
  exit_code INTEGER,
  term_signal TEXT,                     -- SIGKILL | SIGTERM | ...
  failure_reason TEXT,
  metrics_json TEXT,
  warnings_json TEXT,
  created_at TEXT NOT NULL,
  started_at TEXT,
  ended_at TEXT,
  CHECK (
    (scope = 'matrix'  AND variant_id IS NOT NULL AND variant_revision IS NOT NULL) OR
    (scope = 'plan'    AND variant_id IS NULL     AND created_by_plan_id IS NOT NULL) OR
    (scope = 'scratch' AND variant_id IS NULL     AND variant_revision IS NULL)
  ),
  UNIQUE (seq_scope_id, seq_num, attempt)
);
CREATE INDEX idx_runs_idem_status ON runs(idempotency_key, status)
  WHERE superseded_by IS NULL AND scope != 'scratch';
CREATE UNIQUE INDEX idx_runs_active_idem ON runs(idempotency_key)
  WHERE superseded_by IS NULL AND scope != 'scratch'
    AND status IN ('queued','assigned','preparing','running');
CREATE INDEX idx_runs_queue_priority ON runs(priority DESC, created_at) WHERE status = 'queued';
CREATE INDEX idx_runs_exp_var_rev ON runs(experiment_id, variant_id, variant_revision, status);

CREATE TABLE plan_slots (
  id TEXT PRIMARY KEY NOT NULL,
  plan_id TEXT NOT NULL REFERENCES plans(id),
  step_name TEXT NOT NULL,
  scope TEXT NOT NULL CHECK (scope IN ('matrix','plan')),
  variant_id TEXT REFERENCES variants(id),
  variant_key TEXT NOT NULL DEFAULT '', -- matrix면 variant_id, plan이면 ''
  matrix_key TEXT NOT NULL DEFAULT '',  -- canonical matrix vars JSON
  current_run_id TEXT REFERENCES runs(id), -- 하류 슬롯은 선행 성공 후 확정 가능
  reused INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL CHECK (status IN ('pending','active','succeeded','failed','blocked','cancelled')),
  UNIQUE (plan_id, step_name, variant_key, matrix_key)
);
CREATE INDEX idx_plan_slots_run ON plan_slots(current_run_id);

CREATE TABLE plan_slot_deps (
  slot_id TEXT NOT NULL REFERENCES plan_slots(id),
  depends_on_slot_id TEXT NOT NULL REFERENCES plan_slots(id),
  alias TEXT NOT NULL DEFAULT '',
  artifact_name TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (slot_id, depends_on_slot_id, alias, artifact_name)
);
CREATE INDEX idx_plan_slot_deps_up ON plan_slot_deps(depends_on_slot_id);

CREATE TABLE run_deps (
  run_id TEXT NOT NULL REFERENCES runs(id),
  depends_on_run_id TEXT NOT NULL REFERENCES runs(id),
  artifact_name TEXT NOT NULL DEFAULT '', -- 빈 문자열이면 단순 순서 의존
  artifact_sha256 TEXT NOT NULL DEFAULT '',
  alias TEXT NOT NULL DEFAULT '',         -- 예: "WEIGHTS" → PERILEA_REF_WEIGHTS
  PRIMARY KEY (run_id, depends_on_run_id, alias, artifact_name)
);
CREATE INDEX idx_run_deps_upstream ON run_deps(depends_on_run_id);

CREATE TABLE artifacts (
  id TEXT PRIMARY KEY NOT NULL,
  run_id TEXT NOT NULL REFERENCES runs(id),
  name TEXT NOT NULL,                   -- 논리 이름 (예: "best.pt")
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  pinned INTEGER NOT NULL DEFAULT 0,    -- 1이면 perilea gc 삭제 대상에서 보호
  created_at TEXT NOT NULL,
  UNIQUE (run_id, name)
);
CREATE INDEX idx_artifacts_sha ON artifacts(sha256);

CREATE TABLE artifact_locations (
  id TEXT PRIMARY KEY NOT NULL,
  artifact_id TEXT NOT NULL REFERENCES artifacts(id),
  location_kind TEXT NOT NULL CHECK (location_kind IN ('hub','worker')),
  node_id TEXT REFERENCES nodes(id),    -- location_kind='hub'이면 NULL
  abs_path TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('present','deleting','deleted')),
  updated_at TEXT NOT NULL,
  CHECK (
    (location_kind = 'hub'    AND node_id IS NULL) OR
    (location_kind = 'worker' AND node_id IS NOT NULL)
  )
);
CREATE INDEX idx_artifact_loc_art ON artifact_locations(artifact_id, state);

CREATE TABLE events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  ts TEXT NOT NULL,
  experiment_id TEXT REFERENCES experiments(id),
  plan_id TEXT REFERENCES plans(id),
  run_id TEXT REFERENCES runs(id),
  type TEXT NOT NULL,                   -- run_succeeded | run_failed | run_stalled | plan_completed | ...
  payload_json TEXT NOT NULL
);
CREATE INDEX idx_events_plan_seq ON events(plan_id, seq);
`

const (
	featureVersion           = 4
	FeatureHubExternalInputs = "hub_external_inputs"
	FeatureArmStepResources  = "arm_step_resources"
	FeatureScratchDAGPlans   = "scratch_dag_plans"
)

func knownFeature(name string) bool {
	switch name {
	case FeatureHubExternalInputs, FeatureArmStepResources, FeatureScratchDAGPlans:
		return true
	}
	return false
}

func checkRequiredFeatures(ctx context.Context, q rowsQuerier) error {
	rows, err := q.QueryContext(ctx, "SELECT feature FROM ledger_features")
	if err != nil {
		return fmt.Errorf("read required ledger_features: %w", err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var feature string
		if err := rows.Scan(&feature); err != nil {
			return err
		}
		if !knownFeature(feature) {
			return fmt.Errorf("unknown required ledger feature %q; upgrade the Hub", feature)
		}
		found = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("v4 ledger missing required features")
	}
	return nil
}

// Check in the transaction that consumes the result. A second process may
// have enabled a feature since Open, even on an already-v4 ledger.
func checkedVersion(ctx context.Context, q sqlQuerier, migrating bool) (int, error) {
	var v int
	if err := q.QueryRowContext(ctx, "PRAGMA user_version").Scan(&v); err != nil {
		return 0, err
	}
	if v == featureVersion {
		return v, checkRequiredFeatures(ctx, q)
	}
	if v != schemaVersion && !(migrating && v >= 0 && v < schemaVersion) {
		return 0, fmt.Errorf("unsupported schema version %d (want 3 or 4)", v)
	}
	return v, nil
}

// EnsureV4Feature installs the downgrade fence in the same transaction as the feature.
func (tx *Tx) EnsureV4Feature(ctx context.Context, feature string) error {
	if !knownFeature(feature) {
		return fmt.Errorf("unknown ledger feature %q", feature)
	}
	if !tx.hasV4 {
		if _, err := tx.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS ledger_features (
  feature TEXT PRIMARY KEY NOT NULL,
  enabled_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS plan_external_inputs (
  plan_id TEXT NOT NULL REFERENCES plans(id),
  step_name TEXT NOT NULL,
  artifact_id TEXT NOT NULL REFERENCES artifacts(id),
  PRIMARY KEY (plan_id, step_name, artifact_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_plan_external_inputs_artifact ON plan_external_inputs(artifact_id);
 `); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO ledger_features(feature,enabled_at) VALUES (?,?)", feature, formatTime(time.Now())); err != nil {
		return err
	}
	if !tx.hasV4 {
		if _, err := tx.ExecContext(ctx, "PRAGMA user_version = 4"); err != nil {
			return err
		}
		tx.hasV4 = true
	}
	return nil
}

// readLedger pins the feature check and the dependent read to one WAL snapshot.
func readLedger[T any](ctx context.Context, s *Store, read func(*sql.Tx, bool) (T, error)) (T, error) {
	var zero T
	tx, err := s.reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	v, err := checkedVersion(ctx, tx, false)
	if err != nil {
		return zero, err
	}
	if v == featureVersion {
		s.hasV4.Store(true)
	}
	return read(tx, v == featureVersion)
}
