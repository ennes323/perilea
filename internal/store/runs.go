package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

const runColumns = `id, experiment_id, variant_id, base_variant_id, created_by_plan_id,
	seq_scope_id, seq_num, scope, priority, step_name, kind, attempt, retry_of_run_id,
	superseded_by, idempotency_key, variant_revision, snapshot_commit, code_tree_hash,
	fingerprint, matrix_vars_json, command_json, declared_env_hash, actual_env_json,
	dataset_manifests_json, base_weights_json, node_id, gpu_ids_json, gpu_memory_mib, status,
	health_flags_json, last_state_seq, exit_code, term_signal, failure_reason,
	metrics_json, warnings_json, created_at, started_at, ended_at`

func (s *Store) CreateRun(ctx context.Context, run domain.Run) (domain.Run, error) {
	var saved domain.Run
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = insertRun(ctx, tx, run)
		return err
	})
	if err != nil {
		return domain.Run{}, err
	}
	return saved, nil
}

func insertRun(ctx context.Context, tx *Tx, run domain.Run) (domain.Run, error) {
	if run.ExperimentID == "" || !run.Scope.Valid() || run.StepName == "" || run.Kind == "" ||
		run.SnapshotCommit == "" || run.CodeTreeHash == "" || run.Fingerprint == "" ||
		run.IdempotencyKey == "" || run.DeclaredEnvHash == "" {
		return domain.Run{}, fmt.Errorf("%w: missing run fields or invalid scope", domain.ErrInvalidArgument)
	}
	if run.Status == "" {
		run.Status = domain.RunStatusQueued
	}
	if !run.Status.Valid() {
		return domain.Run{}, fmt.Errorf("%w: invalid run status %q", domain.ErrInvalidArgument, run.Status)
	}
	if run.GPUMemoryMiB < 0 {
		return domain.Run{}, fmt.Errorf("%w: gpu_memory_mib must be nonnegative", domain.ErrInvalidArgument)
	}
	if err := validateHealthFlags(run.HealthFlags); err != nil {
		return domain.Run{}, err
	}
	if run.ID == "" {
		run.ID = domain.NewULID()
	}
	if run.CreatedAt.IsZero() {
		run.CreatedAt = time.Now().UTC()
	}
	if run.Attempt <= 0 {
		run.Attempt = 1
	}
	if run.SeqScopeID == "" {
		switch run.Scope {
		case domain.RunScopeMatrix:
			run.SeqScopeID = run.VariantID
		case domain.RunScopePlan:
			run.SeqScopeID = run.CreatedByPlanID
		case domain.RunScopeScratch:
			run.SeqScopeID = "scratch:" + run.ExperimentID
		}
	}
	if run.MatrixVars == nil {
		run.MatrixVars = map[string]any{}
	}
	if run.Command == nil {
		run.Command = []string{}
	}
	if run.DatasetManifests == nil {
		run.DatasetManifests = map[string]string{}
	}
	if run.BaseWeightsSHA256 == nil {
		run.BaseWeightsSHA256 = map[string]string{}
	}
	if run.GPUIDs == nil {
		run.GPUIDs = []string{}
	}
	if run.HealthFlags == nil {
		run.HealthFlags = []domain.HealthFlag{}
	}
	if run.Warnings == nil {
		run.Warnings = []string{}
	}
	var matrixVars, command, datasets, weights, gpuIDs, flags, warnings string
	for _, column := range []struct {
		name string
		data any
		dest *string
	}{
		{"matrix_vars_json", run.MatrixVars, &matrixVars},
		{"command_json", run.Command, &command},
		{"dataset_manifests_json", run.DatasetManifests, &datasets},
		{"base_weights_json", run.BaseWeightsSHA256, &weights},
		{"gpu_ids_json", run.GPUIDs, &gpuIDs},
		{"health_flags_json", run.HealthFlags, &flags},
		{"warnings_json", run.Warnings, &warnings},
	} {
		data, err := json.Marshal(column.data)
		if err != nil {
			return domain.Run{}, fmt.Errorf("encode %s: %w", column.name, err)
		}
		*column.dest = string(data)
	}

	if run.SeqNum <= 0 {
		if err := tx.QueryRowContext(ctx, nextSeqNumSQL, run.SeqScopeID).Scan(&run.SeqNum); err != nil {
			return domain.Run{}, err
		}
	}
	return scanRun(tx.QueryRowContext(ctx, `
		INSERT INTO runs (`+runColumns+`) VALUES (
			?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
		) RETURNING `+runColumns,
		run.ID, run.ExperimentID, nullableString(run.VariantID), nullableString(run.BaseVariantID),
		nullableString(run.CreatedByPlanID), run.SeqScopeID, run.SeqNum, run.Scope, run.Priority,
		run.StepName, run.Kind, run.Attempt, nullableString(run.RetryOfRunID), nullableString(run.SupersededBy),
		run.IdempotencyKey, run.VariantRevision, run.SnapshotCommit, run.CodeTreeHash, run.Fingerprint,
		matrixVars, command, run.DeclaredEnvHash, nullableString(string(run.ActualEnv)),
		datasets, weights, nullableString(run.NodeID), gpuIDs, run.GPUMemoryMiB, run.Status, flags, run.LastStateSeq, run.ExitCode,
		nullableString(run.TermSignal), nullableString(run.FailureReason), nullableString(string(run.Metrics)),
		warnings, formatTime(run.CreatedAt), nullableTime(run.StartedAt), nullableTime(run.EndedAt)))
}

const nextSeqNumSQL = "SELECT COALESCE(MAX(seq_num), 0) + 1 FROM runs WHERE seq_scope_id = ?"

// Only public detail and list reads need the source commit. Scratch DAGs
// inherit it from the immutable plan, never a mutable variant or sidecar.
const runDetailColumns = runColumns + `, CASE
 WHEN scope!='scratch' OR created_by_plan_id IS NULL THEN ''
 WHEN base_variant_id IS NULL THEN snapshot_commit
 ELSE COALESCE((SELECT json_extract(spec_json,'$.hub_variants."' || base_variant_id || '".SourceCommit')
 FROM plans WHERE id=created_by_plan_id),'') END`

func (s *Store) GetRunByID(ctx context.Context, id string) (domain.Run, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) (domain.Run, error) {
		run, err := scanRunDetail(tx.QueryRowContext(ctx, "SELECT "+runDetailColumns+" FROM runs WHERE id = ?", id))
		return run, mapLookupError(err, "run", id)
	})
}

const terminalRunIDsSQL = `SELECT id FROM runs r WHERE id IN (SELECT value FROM json_each(?))
 AND status IN ('succeeded','failed','cancelled','lost','blocked')`

// GetRunsByIDs returns the runs that exist, keyed by ID. An absent ID has no entry.
func (s *Store) GetRunsByIDs(ctx context.Context, ids []string) (map[string]domain.Run, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) (map[string]domain.Run, error) {
		return getRunsByIDs(ctx, tx, ids)
	})
}

// GetRunsByIDs reads inside the transaction.
func (tx *Tx) GetRunsByIDs(ctx context.Context, ids []string) (map[string]domain.Run, error) {
	return getRunsByIDs(ctx, tx, ids)
}

func getRunsByIDs(ctx context.Context, q rowsQuerier, ids []string) (map[string]domain.Run, error) {
	return getByIDs(ctx, q, scanRunDetail, func(run domain.Run) string { return run.ID }, runsByIDsSQL, ids)
}

const runsByIDsSQL = "SELECT " + runDetailColumns + " FROM runs WHERE id IN (SELECT value FROM json_each(?))"

func (s *Store) ListRunsByStatus(ctx context.Context, statuses ...domain.RunStatus) ([]domain.Run, error) {
	query, args := runsByStatusQuery(statuses)
	return queryList(ctx, s.reader, scanRun, query, args...)
}

func runsByStatusQuery(statuses []domain.RunStatus) (string, []any) {
	query := "SELECT " + runColumns + " FROM runs"
	var args []any
	switch {
	case len(statuses) == 1 && statuses[0] == domain.RunStatusQueued:
		// The partial index needs a literal status. Without INDEXED BY, SQLite prefers
		// idx_runs_status_priority.
		query += " INDEXED BY idx_runs_queue_priority WHERE status = 'queued'"
	case len(statuses) > 0:
		query += " WHERE status IN (?" + strings.Repeat(", ?", len(statuses)-1) + ")"
		for _, status := range statuses {
			args = append(args, status)
		}
	}
	// rowid keeps ties in insertion order whichever index SQLite picks.
	return query + " ORDER BY priority DESC, created_at ASC, rowid ASC", args
}

type RunFilter struct {
	ExcludeArchived   bool
	ExperimentID      string
	VariantID         string
	PlanID            string
	NodeID            string
	Scope             domain.RunScope
	StepName          string
	Statuses          []domain.RunStatus
	IncludeSuperseded bool
	IncludeScratch    bool
	OlderThan         *time.Time
	Limit             int
	// LatestRevisionOnly keeps the runs of each variant's current revision. It drops
	// plan and scratch runs, which have no variant.
	LatestRevisionOnly bool
}

func (s *Store) ListRunsFiltered(ctx context.Context, filter RunFilter) ([]domain.Run, error) {
	query, args := runsFilteredQuery(filter)
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) ([]domain.Run, error) {
		return queryList(ctx, tx, scanRunDetail, query, args...)
	})
}

// ListRunsFiltered reads inside the transaction.
func (tx *Tx) ListRunsFiltered(ctx context.Context, filter RunFilter) ([]domain.Run, error) {
	query, args := runsFilteredQuery(filter)
	return queryList(ctx, tx, scanRunDetail, query, args...)
}

func runsFilteredQuery(filter RunFilter) (string, []any) {
	var conditions []string
	var args []any
	if filter.ExcludeArchived {
		conditions = append(conditions, `NOT EXISTS (SELECT 1 FROM experiments e WHERE e.id=runs.experiment_id AND e.archived_at IS NOT NULL)`,
			`NOT EXISTS (SELECT 1 FROM variants v WHERE v.id IN (runs.variant_id,runs.base_variant_id) AND v.archived_at IS NOT NULL)`)
	}
	if !filter.IncludeSuperseded {
		conditions = append(conditions, "superseded_by IS NULL")
	}
	if !filter.IncludeScratch && filter.Scope != domain.RunScopeScratch {
		conditions = append(conditions, "scope != 'scratch'")
	}
	if filter.Scope != "" {
		conditions = append(conditions, "scope = ?")
		args = append(args, filter.Scope)
	}
	if filter.ExperimentID != "" {
		conditions = append(conditions, "experiment_id = ?")
		args = append(args, filter.ExperimentID)
	}
	if filter.VariantID != "" {
		conditions = append(conditions, "variant_id = ?")
		args = append(args, filter.VariantID)
	}
	if filter.PlanID != "" {
		conditions = append(conditions, `(created_by_plan_id = ? OR id IN (
			SELECT current_run_id FROM plan_slots WHERE plan_id = ? AND current_run_id IS NOT NULL))`)
		args = append(args, filter.PlanID, filter.PlanID)
	}
	if filter.NodeID != "" {
		conditions = append(conditions, "node_id = ?")
		args = append(args, filter.NodeID)
	}
	if filter.StepName != "" {
		conditions = append(conditions, "step_name = ?")
		args = append(args, filter.StepName)
	}
	if len(filter.Statuses) > 0 {
		conditions = append(conditions, "status IN (?"+strings.Repeat(", ?", len(filter.Statuses)-1)+")")
		for _, status := range filter.Statuses {
			args = append(args, status)
		}
	}
	if filter.OlderThan != nil {
		conditions = append(conditions, "created_at < ?")
		args = append(args, formatTime(*filter.OlderThan))
	}

	if filter.LatestRevisionOnly {
		conditions = append(conditions, `EXISTS (SELECT 1 FROM variants v
			WHERE v.id = runs.variant_id AND v.revision = runs.variant_revision)`)
	}

	query := "SELECT " + runDetailColumns + " FROM runs"
	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}
	query += " ORDER BY created_at DESC, id DESC"
	if filter.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, filter.Limit)
	}
	return query, args
}

// ListActiveRunsByNodeIDs keeps ListActiveRunsByNode order within each node.
func (s *Store) ListActiveRunsByNodeIDs(ctx context.Context, ids []string) (map[string][]domain.Run, error) {
	return listActiveRunsByNodeIDs(ctx, s.reader, ids)
}

// ListActiveRunsByNodeIDs reads inside the transaction.
func (tx *Tx) ListActiveRunsByNodeIDs(ctx context.Context, ids []string) (map[string][]domain.Run, error) {
	return listActiveRunsByNodeIDs(ctx, tx, ids)
}

func listActiveRunsByNodeIDs(ctx context.Context, q rowsQuerier, ids []string) (map[string][]domain.Run, error) {
	runs, err := listByKeys(ctx, q, scanRun, activeRunsByNodeIDsSQL, ids)
	if err != nil {
		return nil, err
	}
	byNode := make(map[string][]domain.Run)
	for _, run := range runs {
		byNode[run.NodeID] = append(byNode[run.NodeID], run)
	}
	return byNode, nil
}

const activeRunsByNodeIDsSQL = "SELECT " + runColumns + ` FROM runs
 WHERE node_id IN (SELECT value FROM json_each(?)) AND status IN ('assigned','preparing','running')
 ORDER BY node_id,created_at,rowid`

// VisitRunDiagnostics streams only current runs' diagnostic fields, in the
// supplied experiment order and newest first within each experiment.
func (s *Store) VisitRunDiagnostics(ctx context.Context, experimentIDs []string, visit func(int, domain.Run)) error {
	return visitRunDiagnostics(ctx, s.reader, experimentIDs, visit)
}

// VisitRunDiagnostics reads inside the transaction.
func (tx *Tx) VisitRunDiagnostics(ctx context.Context, experimentIDs []string, visit func(int, domain.Run)) error {
	return visitRunDiagnostics(ctx, tx, experimentIDs, visit)
}

func visitRunDiagnostics(ctx context.Context, q rowsQuerier, experimentIDs []string, visit func(int, domain.Run)) error {
	ids, err := json.Marshal(experimentIDs)
	if err != nil {
		return err
	}
	rows, err := q.QueryContext(ctx, runDiagnosticsSQL, string(ids))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var index int
		var run domain.Run
		var flags []byte
		if err := rows.Scan(&index, &run.ID, &run.Scope, &run.Status, &flags, &run.FailureReason); err != nil {
			return err
		}
		if len(flags) > 0 {
			if err := json.Unmarshal(flags, &run.HealthFlags); err != nil {
				return err
			}
		}
		visit(index, run)
	}
	return rows.Err()
}

const runDiagnosticsSQL = `SELECT e.key,r.id,r.scope,r.status,r.health_flags_json,COALESCE(r.failure_reason,'')
 FROM json_each(?) e CROSS JOIN runs r ON r.experiment_id=e.value
 WHERE r.superseded_by IS NULL ORDER BY e.key,r.created_at DESC,r.id DESC`

// Only an unconfirmed operator loss reserves resources. Worker-confirmed
// losses and historical rows have no marker, even after a Hub restart.
const LostReservationEvent = "run_lost_reserved"
const LostReleaseEvent = "run_lost_released"
const unresolvedLostSQL = `r.status='lost' AND r.node_id IS NOT NULL AND EXISTS
 (SELECT 1 FROM events e WHERE e.run_id=r.id AND e.type='` + LostReservationEvent + `') AND NOT EXISTS
 (SELECT 1 FROM events e WHERE e.run_id=r.id AND e.type='` + LostReleaseEvent + `')`
const reservedSQL = `r.status IN ('assigned','preparing','running','lost') AND
 (r.status!='lost' OR (` + unresolvedLostSQL + `))`

func (s *Store) ListNodeReservations(ctx context.Context, nodeID string) ([]domain.Run, error) {
	return queryList(ctx, s.reader, scanRun, "SELECT "+runColumns+" FROM runs r WHERE r.node_id=? AND "+reservedSQL+" ORDER BY created_at,rowid", nodeID)
}

func (s *Store) ListLostReservations(ctx context.Context) ([]domain.Run, error) {
	return queryList(ctx, s.reader, scanRun, "SELECT "+runColumns+" FROM runs r WHERE "+unresolvedLostSQL+" ORDER BY created_at,rowid")
}

func (s *Store) HasLostReservation(ctx context.Context, runID string) (bool, error) {
	var held bool
	err := s.reader.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM runs r WHERE r.id=? AND "+unresolvedLostSQL+")", runID).Scan(&held)
	return held, err
}

const settledRunIDsSQL = terminalRunIDsSQL + " AND NOT (" + unresolvedLostSQL + ")"

// ListSettledRunIDs skips only terminal records that no longer need exit reports.
func (s *Store) ListSettledRunIDs(ctx context.Context, ids []string) ([]string, error) {
	return listByKeys(ctx, s.reader, func(row rowScanner) (string, error) {
		var id string
		err := row.Scan(&id)
		return id, err
	}, settledRunIDsSQL, ids)
}

func (s *Store) ListActiveRunsByNode(ctx context.Context, nodeID string) ([]domain.Run, error) {
	return queryList(ctx, s.reader, scanRun, activeRunsByNodeSQL, nodeID)
}

const activeRunsByNodeSQL = "SELECT " + runColumns + ` FROM runs
	WHERE node_id = ? AND status IN ('assigned', 'preparing', 'running')
	ORDER BY created_at ASC, rowid ASC`

// AssignRunWithMemory atomically assigns a queued run to nodeID and gpuIDs.
// gpuMemoryMiB == 0 reserves each GPU exclusively; gpuMemoryMiB > 0 shares each GPU
// provided no exclusive run holds it and total reserved MiB fits within gpuTotalMiB[gpuID].
// Returns (run, sharedWithExisting, err). When sharedWithExisting is true and sharedWarning != "",
// sharedWarning is appended (deduplicated) to the assigned run and to co-scheduled active runs on those GPUs.
func (s *Store) AssignRunWithMemory(
	ctx context.Context,
	runID, nodeID string,
	gpuIDs []string,
	gpuMemoryMiB int64,
	gpuTotalMiB map[string]int64,
	sharedWarning string,
) (domain.Run, bool, error) {
	if gpuMemoryMiB < 0 {
		return domain.Run{}, false, fmt.Errorf("%w: gpu_memory_mib must be nonnegative", domain.ErrInvalidArgument)
	}
	if gpuMemoryMiB > 0 && len(gpuIDs) == 0 {
		return domain.Run{}, false, fmt.Errorf("%w: gpu_memory_mib requires at least one GPU", domain.ErrInvalidArgument)
	}
	if gpuIDs == nil {
		gpuIDs = []string{}
	}
	gpus, err := json.Marshal(gpuIDs)
	if err != nil {
		return domain.Run{}, false, err
	}

	var saved domain.Run
	var shared bool
	err = s.WriteTx(ctx, func(tx *Tx) error {
		var status domain.RunStatus
		if err := tx.QueryRowContext(ctx, "SELECT status FROM runs WHERE id = ?", runID).Scan(&status); err != nil {
			return mapLookupError(err, "run", runID)
		}
		if status != domain.RunStatusQueued {
			return fmt.Errorf("%w: run %s is %s, expected queued", domain.ErrConflict, runID, status)
		}
		var activeNodeID string
		var limit int
		if err := tx.QueryRowContext(ctx, "SELECT id, max_concurrent_gpu_runs FROM nodes WHERE id = ? AND retired_at IS NULL AND status != ?",
			nodeID, domain.NodeStatusRetired).Scan(&activeNodeID, &limit); err != nil {
			return mapLookupError(err, "node", nodeID)
		}
		coScheduled, err := checkGPUReservations(ctx, tx, activeNodeID, gpuIDs, string(gpus), gpuMemoryMiB, gpuTotalMiB)
		if err != nil {
			return err
		}
		if limit > 0 && len(gpuIDs) > 0 {
			var active int
			if err := tx.QueryRowContext(ctx, `
				SELECT COUNT(*) FROM runs r WHERE node_id = ? AND `+reservedSQL+`
				  AND json_array_length(gpu_ids_json) > 0`, activeNodeID).Scan(&active); err != nil {
				return err
			}
			if active >= limit {
				return fmt.Errorf("%w: node %s already holds its limit of %d GPU runs", domain.ErrConflict, activeNodeID, limit)
			}
		}
		shared = len(coScheduled) > 0
		saved, err = scanRun(tx.QueryRowContext(ctx, `
			UPDATE runs SET status = ?, node_id = ?, gpu_ids_json = ?, gpu_memory_mib = ? WHERE id = ? RETURNING `+runColumns,
			domain.RunStatusAssigned, activeNodeID, string(gpus), gpuMemoryMiB, runID))
		if err != nil || !shared || sharedWarning == "" {
			return err
		}
		ids, err := json.Marshal(append(coScheduled, runID))
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE runs SET warnings_json = json_insert(COALESCE(warnings_json, '[]'), '$[#]', ?)
			WHERE id IN (SELECT value FROM json_each(?))
			  AND NOT EXISTS (SELECT 1 FROM json_each(COALESCE(runs.warnings_json, '[]')) w WHERE w.value = ?)`,
			sharedWarning, string(ids), sharedWarning); err != nil {
			return err
		}
		saved, err = scanRun(tx.QueryRowContext(ctx, "SELECT "+runColumns+" FROM runs WHERE id = ?", runID))
		return err
	})
	if err != nil {
		return domain.Run{}, false, err
	}
	return saved, shared, nil
}

// checkGPUReservations returns the active runs on nodeID that share any of gpuIDs, or a
// conflict when the requested reservation does not fit.
func checkGPUReservations(
	ctx context.Context, tx *Tx, nodeID string, gpuIDs []string, gpuIDsJSON string,
	gpuMemoryMiB int64, gpuTotalMiB map[string]int64,
) ([]string, error) {
	if len(gpuIDs) == 0 {
		return nil, nil
	}
	type usage struct {
		exclusive bool
		reserved  int64
		holders   int
	}
	held := make(map[string]*usage, len(gpuIDs))
	for _, id := range gpuIDs {
		if held[id] != nil {
			return nil, fmt.Errorf("%w: GPU %s is requested more than once", domain.ErrInvalidArgument, id)
		}
		held[id] = &usage{}
	}
	rows, err := tx.QueryContext(ctx, gpuHoldersSQL, nodeID, gpuIDsJSON)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var coScheduled []string
	for rows.Next() {
		var runID, gpuID string
		var mib int64
		if err := rows.Scan(&runID, &mib, &gpuID); err != nil {
			return nil, err
		}
		u := held[gpuID]
		u.holders++
		if mib < 0 || mib > math.MaxInt64-u.reserved {
			return nil, fmt.Errorf("%w: GPU %s has invalid total reserved VRAM", domain.ErrConflict, gpuID)
		}
		u.reserved += mib
		u.exclusive = u.exclusive || mib == 0
		if !slices.Contains(coScheduled, runID) {
			coScheduled = append(coScheduled, runID)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, id := range gpuIDs {
		u := held[id]
		switch {
		case gpuMemoryMiB == 0 && u.holders > 0:
			return nil, fmt.Errorf("%w: GPU %s is already assigned on node %s", domain.ErrConflict, id, nodeID)
		case gpuMemoryMiB == 0:
		case u.exclusive:
			return nil, fmt.Errorf("%w: GPU %s is exclusively assigned", domain.ErrConflict, id)
		case gpuTotalMiB[id] <= 0:
			return nil, fmt.Errorf("%w: GPU %s total VRAM is unknown; cannot share", domain.ErrConflict, id)
		case gpuMemoryMiB > gpuTotalMiB[id]-u.reserved:
			return nil, fmt.Errorf("%w: GPU %s reserved VRAM %d+%d MiB exceeds total %d MiB",
				domain.ErrConflict, id, u.reserved, gpuMemoryMiB, gpuTotalMiB[id])
		}
	}
	return coScheduled, nil
}

const gpuHoldersSQL = `
	SELECT r.id, CASE WHEN r.status='lost' THEN 0 ELSE r.gpu_memory_mib END, held.value FROM runs r, json_each(r.gpu_ids_json) held
	WHERE r.node_id = ? AND ` + reservedSQL + `
	  AND held.value IN (SELECT value FROM json_each(?))
	ORDER BY r.created_at, r.id`

// MarkRunLostWithEvent records an operator loss and reserves any assigned
// node in the same transaction. Worker reports use the normal terminal path.
func (s *Store) MarkRunLostWithEvent(ctx context.Context, runID, reason string, endedAt time.Time, event domain.Event) (domain.Run, domain.Event, error) {
	var saved domain.Run
	var savedEvent domain.Event
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var status domain.RunStatus
		if err := tx.QueryRowContext(ctx, "SELECT status FROM runs WHERE id = ?", runID).Scan(&status); err != nil {
			return mapLookupError(err, "run", runID)
		}
		if status.IsTerminal() {
			return fmt.Errorf("%w: run %s already terminal (%s)", domain.ErrConflict, runID, status)
		}
		var err error
		saved, err = scanRun(tx.QueryRowContext(ctx, `
			UPDATE runs SET status = ?, failure_reason = ?, ended_at = ?, last_state_seq = MAX(last_state_seq + 1, 1)
			WHERE id = ? RETURNING `+runColumns,
			domain.RunStatusLost, nullableString(reason), formatTime(endedAt), runID))
		if err != nil {
			return err
		}
		prepared := event
		if prepared.ExperimentID == "" {
			prepared.ExperimentID = saved.ExperimentID
		}
		if prepared.PlanID == "" {
			prepared.PlanID = saved.CreatedByPlanID
		}
		if prepared.RunID == "" {
			prepared.RunID = saved.ID
		}
		if prepared.Type == "" {
			prepared.Type = "run_lost"
		}
		if len(prepared.Payload) == 0 {
			payload, err := json.Marshal(map[string]string{"node_id": saved.NodeID})
			if err != nil {
				return err
			}
			prepared.Payload = payload
		}
		savedEvent, err = appendEvent(ctx, tx, prepared)
		if err == nil && saved.NodeID != "" {
			prepared.Type = LostReservationEvent
			_, err = appendEvent(ctx, tx, prepared)
		}
		return err
	})
	if err != nil {
		return domain.Run{}, domain.Event{}, err
	}
	return saved, savedEvent, nil
}

type UpdateRunStateParams struct {
	RunID         string
	Status        domain.RunStatus
	StateSeq      int64
	StartedAt     *time.Time
	EndedAt       *time.Time
	ExitCode      *int
	TermSignal    string
	FailureReason string
	Metrics       json.RawMessage
	HealthFlags   []domain.HealthFlag
	Warnings      []string
	ActualEnv     json.RawMessage
}

func (s *Store) UpdateRunState(ctx context.Context, params UpdateRunStateParams) (domain.Run, bool, error) {
	run, _, applied, err := s.updateRunState(ctx, params, nil)
	return run, applied, err
}

// TransitionRunTerminalWithEvent records a terminal run update and its event together.
func (s *Store) TransitionRunTerminalWithEvent(ctx context.Context, params UpdateRunStateParams, event domain.Event) (domain.Run, domain.Event, bool, error) {
	return s.updateRunState(ctx, params, &event)
}

func (s *Store) updateRunState(ctx context.Context, params UpdateRunStateParams, event *domain.Event) (domain.Run, domain.Event, bool, error) {
	encoded, err := encodeStateReport(params)
	if err != nil {
		return domain.Run{}, domain.Event{}, false, err
	}
	var run domain.Run
	var savedEvent domain.Event
	var applied bool
	err = s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		run, savedEvent, applied, err = applyRunState(ctx, tx, params, encoded, event)
		return err
	})
	if err != nil {
		if !applied && run.Status.IsTerminal() && errors.Is(err, domain.ErrConflict) {
			return run, domain.Event{}, false, err
		}
		return domain.Run{}, domain.Event{}, false, err
	}
	return run, savedEvent, applied, nil
}

// stateReportJSON holds the JSON columns of a report, encoded before the write lock is taken.
type stateReportJSON struct {
	flags, warnings sql.NullString
}

func encodeStateReport(params UpdateRunStateParams) (stateReportJSON, error) {
	var encoded stateReportJSON
	if params.HealthFlags != nil {
		data, err := json.Marshal(params.HealthFlags)
		if err != nil {
			return encoded, err
		}
		encoded.flags = nullableString(string(data))
	}
	if params.Warnings != nil {
		data, err := json.Marshal(params.Warnings)
		if err != nil {
			return encoded, err
		}
		encoded.warnings = nullableString(string(data))
	}
	return encoded, nil
}

// applyRunState applies one report inside tx. The returned run is the updated one, the
// unchanged one for a stale report, or the terminal one that caused a conflict.
func applyRunState(
	ctx context.Context, tx *Tx, params UpdateRunStateParams, encoded stateReportJSON, event *domain.Event,
) (domain.Run, domain.Event, bool, error) {
	fail := func(run domain.Run, err error) (domain.Run, domain.Event, bool, error) {
		return run, domain.Event{}, false, err
	}
	current := func() (domain.Run, error) {
		return scanRun(tx.QueryRowContext(ctx, "SELECT "+runColumns+" FROM runs WHERE id = ?", params.RunID))
	}
	// The values of each assignment in updateRunStateSQL, in the same order.
	values := []any{
		nullableString(string(params.Status)), params.StateSeq,
		nullableTime(params.StartedAt), nullableTime(params.EndedAt), params.ExitCode,
		nullableString(params.TermSignal), nullableString(params.FailureReason), nullableString(string(params.Metrics)),
		encoded.flags, encoded.warnings, nullableString(string(params.ActualEnv)), params.RunID,
	}

	var status domain.RunStatus
	var lastSeq int64
	var unchanged bool
	if err := tx.QueryRowContext(ctx, runStateCheckSQL, values...).Scan(&status, &lastSeq, &unchanged); err != nil {
		return fail(domain.Run{}, mapLookupError(err, "run", params.RunID))
	}
	if params.Status != "" && !params.Status.Valid() {
		return fail(domain.Run{}, fmt.Errorf("%w: invalid run status %q", domain.ErrInvalidArgument, params.Status))
	}
	if err := validateHealthFlags(params.HealthFlags); err != nil {
		return fail(domain.Run{}, err)
	}
	if status.IsTerminal() {
		run, err := current()
		if err != nil {
			return fail(domain.Run{}, err)
		}
		return fail(run, fmt.Errorf("%w: run %s already terminal (%s)", domain.ErrConflict, params.RunID, status))
	}
	if event != nil && !params.Status.IsTerminal() {
		return fail(domain.Run{}, fmt.Errorf("%w: expected terminal run status, got %q", domain.ErrInvalidArgument, params.Status))
	}
	if params.StateSeq > 0 && params.StateSeq < lastSeq {
		run, err := current()
		return run, domain.Event{}, false, err
	}
	// A repeated report is applied but needs no write. A terminal report always changes status.
	if unchanged {
		run, err := current()
		return run, domain.Event{}, err == nil, err
	}

	run, err := scanRun(tx.QueryRowContext(ctx, updateRunStateSQL, values...))
	if err != nil {
		return fail(domain.Run{}, err)
	}
	var savedEvent domain.Event
	if event != nil {
		prepared, err := prepareEvent(*event)
		if err != nil {
			return fail(domain.Run{}, err)
		}
		savedEvent, err = appendEvent(ctx, tx, prepared)
		if err != nil {
			return fail(domain.Run{}, err)
		}
	}
	return run, savedEvent, true, nil
}

// Both statements number their parameters alike, so one argument list serves them.
const (
	runStateCheckSQL = `SELECT status, last_state_seq,
		status IS COALESCE(?1, status) AND last_state_seq >= ?2
		AND started_at IS COALESCE(started_at, ?3) AND ended_at IS COALESCE(?4, ended_at)
		AND exit_code IS COALESCE(?5, exit_code) AND term_signal IS COALESCE(?6, term_signal)
		AND failure_reason IS COALESCE(?7, failure_reason) AND metrics_json IS COALESCE(?8, metrics_json)
		AND health_flags_json IS COALESCE(?9, health_flags_json) AND warnings_json IS COALESCE(?10, warnings_json)
		AND actual_env_json IS COALESCE(?11, actual_env_json)
		FROM runs WHERE id = ?12`
	updateRunStateSQL = `UPDATE runs SET status = COALESCE(?1, status), last_state_seq = MAX(last_state_seq, ?2),
		started_at = COALESCE(started_at, ?3), ended_at = COALESCE(?4, ended_at),
		exit_code = COALESCE(?5, exit_code), term_signal = COALESCE(?6, term_signal),
		failure_reason = COALESCE(?7, failure_reason), metrics_json = COALESCE(?8, metrics_json),
		health_flags_json = COALESCE(?9, health_flags_json), warnings_json = COALESCE(?10, warnings_json),
		actual_env_json = COALESCE(?11, actual_env_json)
		WHERE id = ?12 RETURNING ` + runColumns
)

func (s *Store) SetRunHealthFlags(ctx context.Context, runID string, flags []domain.HealthFlag) (domain.Run, error) {
	if err := validateHealthFlags(flags); err != nil {
		return domain.Run{}, err
	}
	if flags == nil {
		flags = []domain.HealthFlag{}
	}
	data, err := json.Marshal(flags)
	if err != nil {
		return domain.Run{}, err
	}
	var saved domain.Run
	err = s.WriteTx(ctx, func(tx *Tx) error {
		var status domain.RunStatus
		if err := tx.QueryRowContext(ctx, "SELECT status FROM runs WHERE id = ?", runID).Scan(&status); err != nil {
			return mapLookupError(err, "run", runID)
		}
		if status.IsTerminal() {
			return fmt.Errorf("%w: run %s already terminal (%s)", domain.ErrConflict, runID, status)
		}
		var err error
		saved, err = scanRun(tx.QueryRowContext(ctx,
			"UPDATE runs SET health_flags_json = ? WHERE id = ? RETURNING "+runColumns, string(data), runID))
		return err
	})
	if err != nil {
		return domain.Run{}, err
	}
	return saved, nil
}

func validateHealthFlags(flags []domain.HealthFlag) error {
	for _, flag := range flags {
		if !flag.Valid() {
			return fmt.Errorf("%w: invalid run health flag %q", domain.ErrInvalidArgument, flag)
		}
	}
	return nil
}

func scanRun(row rowScanner) (domain.Run, error)       { return scanRunFields(row, false) }
func scanRunDetail(row rowScanner) (domain.Run, error) { return scanRunFields(row, true) }
func scanRunFields(row rowScanner, detail bool) (domain.Run, error) {
	var run domain.Run
	var variantID, baseVariantID, planID, retryID, supersededBy, nodeID sql.NullString
	var termSignal, failureReason, startedAt, endedAt sql.NullString
	var createdAt string
	var matrixVars, command, datasets, weights, gpuIDs, flags, warnings []byte
	fields := []any{
		&run.ID, &run.ExperimentID, &variantID, &baseVariantID, &planID, &run.SeqScopeID,
		&run.SeqNum, &run.Scope, &run.Priority, &run.StepName, &run.Kind, &run.Attempt, &retryID, &supersededBy,
		&run.IdempotencyKey, &run.VariantRevision, &run.SnapshotCommit, &run.CodeTreeHash, &run.Fingerprint,
		&matrixVars, &command, &run.DeclaredEnvHash, (*[]byte)(&run.ActualEnv), &datasets, &weights, &nodeID,
		&gpuIDs, &run.GPUMemoryMiB, &run.Status, &flags, &run.LastStateSeq, &run.ExitCode, &termSignal, &failureReason,
		(*[]byte)(&run.Metrics), &warnings, &createdAt, &startedAt, &endedAt}
	if detail {
		fields = append(fields, &run.SourceCommit)
	}
	if err := row.Scan(fields...); err != nil {
		return domain.Run{}, err
	}
	run.VariantID, run.BaseVariantID, run.CreatedByPlanID = variantID.String, baseVariantID.String, planID.String
	run.RetryOfRunID, run.SupersededBy, run.NodeID = retryID.String, supersededBy.String, nodeID.String
	run.TermSignal, run.FailureReason = termSignal.String, failureReason.String

	// Most columns are empty, so those skip the decoder. A NULL column leaves a nil value.
	// matrix_vars_json is the only untyped column, whose large integers must not become float64.
	var err error
	switch {
	case matrixVars == nil:
	case string(matrixVars) == "{}":
		run.MatrixVars = map[string]any{}
	default:
		err = domain.UnmarshalJSONNumbers(matrixVars, &run.MatrixVars)
	}
	if err != nil {
		return domain.Run{}, fmt.Errorf("decode matrix_vars_json for run %q: %w", run.ID, err)
	}
	for _, decode := range []func() error{
		func() error { return decodeList("command_json", command, &run.Command) },
		func() error { return decodeObject("dataset_manifests_json", datasets, &run.DatasetManifests) },
		func() error { return decodeObject("base_weights_json", weights, &run.BaseWeightsSHA256) },
		func() error { return decodeList("gpu_ids_json", gpuIDs, &run.GPUIDs) },
		func() error { return decodeList("health_flags_json", flags, &run.HealthFlags) },
		func() error { return decodeList("warnings_json", warnings, &run.Warnings) },
	} {
		if err := decode(); err != nil {
			return domain.Run{}, fmt.Errorf("%w for run %q", err, run.ID)
		}
	}

	run.CreatedAt, err = time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return domain.Run{}, fmt.Errorf("parse created_at: %w", err)
	}
	run.StartedAt, err = parseOptionalTime("started_at", startedAt)
	if err != nil {
		return domain.Run{}, err
	}
	run.EndedAt, err = parseOptionalTime("ended_at", endedAt)
	return run, err
}

func decodeList[S ~[]E, E any](column string, data []byte, dest *S) error {
	switch {
	case data == nil:
	case string(data) == "[]":
		*dest = S{}
	default:
		if err := json.Unmarshal(data, dest); err != nil {
			return fmt.Errorf("decode %s: %w", column, err)
		}
	}
	return nil
}

func decodeObject[M ~map[K]V, K comparable, V any](column string, data []byte, dest *M) error {
	switch {
	case data == nil:
	case string(data) == "{}":
		*dest = M{}
	default:
		if err := json.Unmarshal(data, dest); err != nil {
			return fmt.Errorf("decode %s: %w", column, err)
		}
	}
	return nil
}
