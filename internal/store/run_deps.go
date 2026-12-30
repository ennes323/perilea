package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ennes323/perilea/internal/domain"
)

const selectReusableRuns = `SELECT ` + runColumns + ` FROM runs
	WHERE idempotency_key = ? AND superseded_by IS NULL AND scope != 'scratch'
	  AND status IN ('queued', 'assigned', 'preparing', 'running', 'succeeded')
	ORDER BY (status = 'succeeded') DESC, created_at DESC, id DESC`

const selectReusableRun = selectReusableRuns + ` LIMIT 1`

const selectReusableRunByID = `SELECT ` + runColumns + ` FROM runs
	WHERE id = ? AND idempotency_key = ? AND superseded_by IS NULL AND scope != 'scratch'
	  AND status IN ('queued', 'assigned', 'preparing', 'running', 'succeeded')`

func (s *Store) ListReusableRunsByIdempotencyKey(ctx context.Context, key string) ([]domain.Run, error) {
	return queryList(ctx, s.reader, scanRun, selectReusableRuns, key)
}

type BindSlotRunParams struct {
	SlotID         string
	Run            domain.Run
	ReuseCompleted bool
	ReuseRunID     string
	Deps           []domain.RunDep
}

func (s *Store) BindSlotRun(ctx context.Context, params BindSlotRunParams) (domain.Run, bool, error) {
	var run domain.Run
	var reused bool
	err := s.WriteTx(ctx, func(tx *Tx) error {
		slot, err := scanPlanSlot(tx.QueryRowContext(ctx, "SELECT "+planSlotColumns+" FROM plan_slots WHERE id = ?", params.SlotID))
		if err != nil {
			return mapLookupError(err, "plan slot", params.SlotID)
		}
		if slot.CurrentRunID != "" {
			run, err = scanRun(tx.QueryRowContext(ctx, "SELECT "+runColumns+" FROM runs WHERE id = ?", slot.CurrentRunID))
			reused = slot.Reused
			return mapLookupError(err, "run", slot.CurrentRunID)
		}
		if err := tx.checkSlotInputs(ctx, slot.ID, params.Run.ExperimentID); err != nil {
			return err
		}
		if params.ReuseCompleted && params.Run.Scope != domain.RunScopeScratch {
			if params.ReuseRunID != "" {
				run, err = scanRun(tx.QueryRowContext(ctx, selectReusableRunByID, params.ReuseRunID, params.Run.IdempotencyKey))
			} else {
				run, err = scanRun(tx.QueryRowContext(ctx, selectReusableRun, params.Run.IdempotencyKey))
			}
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			reused = err == nil
		}
		status := domain.PlanSlotStatusActive
		if reused {
			if run.Status == domain.RunStatusSucceeded {
				status = domain.PlanSlotStatusSucceeded
			}
		} else {
			run, err = insertRun(ctx, tx, params.Run)
			if err != nil {
				return err
			}
			if err := insertRunDeps(ctx, tx, run.ID, params.Deps); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx, "UPDATE plan_slots SET current_run_id = ?, reused = ?, status = ? WHERE id = ?",
			run.ID, reused, status, slot.ID)
		return err
	})
	if err != nil {
		return domain.Run{}, false, err
	}
	return run, reused, nil
}

func insertRunDeps(ctx context.Context, tx *Tx, runID string, deps []domain.RunDep) error {
	return insertRows(ctx, tx, "INSERT INTO run_deps (run_id, depends_on_run_id, artifact_name, artifact_sha256, alias)", deps,
		func(dep domain.RunDep) []any {
			return []any{runID, dep.DependsOnRunID, dep.ArtifactName, dep.ArtifactSHA256, dep.Alias}
		})
}

const selectRunDeps = "SELECT run_id, depends_on_run_id, artifact_name, artifact_sha256, alias FROM run_deps"

func (s *Store) ListRunDeps(ctx context.Context, runID string) ([]domain.RunDep, error) {
	return queryList(ctx, s.reader, scanRunDep,
		selectRunDeps+" WHERE run_id = ? ORDER BY depends_on_run_id, alias, artifact_name", runID)
}

// ListRunDepsByRunIDs groups dependencies by run ID, each group in ListRunDeps order.
// A run with no dependency has no entry.
func (s *Store) ListRunDepsByRunIDs(ctx context.Context, runIDs []string) (map[string][]domain.RunDep, error) {
	return listRunDepsByRunIDs(ctx, s.reader, runIDs)
}

// ListRunDepsByRunIDs reads the same ordered groups inside the transaction.
func (tx *Tx) ListRunDepsByRunIDs(ctx context.Context, runIDs []string) (map[string][]domain.RunDep, error) {
	return listRunDepsByRunIDs(ctx, tx, runIDs)
}

func listRunDepsByRunIDs(ctx context.Context, q rowsQuerier, runIDs []string) (map[string][]domain.RunDep, error) {
	deps, err := listByKeys(ctx, q, scanRunDep, runDepsByRunIDsSQL, runIDs)
	if err != nil {
		return nil, err
	}
	byRun := make(map[string][]domain.RunDep)
	for _, dep := range deps {
		byRun[dep.RunID] = append(byRun[dep.RunID], dep)
	}
	return byRun, nil
}

const runDepsByRunIDsSQL = selectRunDeps + ` WHERE run_id IN (SELECT value FROM json_each(?))
	ORDER BY run_id, depends_on_run_id, alias, artifact_name`

func scanRunDep(row rowScanner) (domain.RunDep, error) {
	var dep domain.RunDep
	err := row.Scan(&dep.RunID, &dep.DependsOnRunID, &dep.ArtifactName, &dep.ArtifactSHA256, &dep.Alias)
	return dep, err
}

// CommitRetryParams selects a fresh attempt with NewRun or attaches a slot to
// OldRunID's existing replacement with RetryRunID. Only a fresh attempt emits Event.
type CommitRetryParams struct {
	OldRunID          string
	SlotID            string
	SlotExpectedRunID string // Defaults to OldRunID. May name an earlier attempt still bound to SlotID.
	ReopenSlotIDs     []string
	NewRun            domain.Run
	Deps              []domain.RunDep
	RetryRunID        string
	Event             *domain.Event
}

type CommitRetryResult struct {
	Run   domain.Run
	Plan  domain.Plan  // Zero for a standalone retry.
	Event domain.Event // Zero when no event was inserted.
}

// CommitRetry publishes the attempt, slot changes, plan reactivation and event together.
func (s *Store) CommitRetry(ctx context.Context, params CommitRetryParams) (CommitRetryResult, error) {
	var result CommitRetryResult
	shared := params.RetryRunID != ""
	if params.SlotID == "" && (shared || len(params.ReopenSlotIDs) != 0 || params.SlotExpectedRunID != "") {
		return result, fmt.Errorf("%w: retry slot options require a slot ID", domain.ErrInvalidArgument)
	}
	if params.SlotExpectedRunID == "" {
		params.SlotExpectedRunID = params.OldRunID
	}
	var event domain.Event
	if !shared && params.Event != nil {
		var err error
		event, err = prepareTransitionEvent(*params.Event, "run_retried")
		if err != nil {
			return result, err
		}
	}
	err := s.WriteTx(ctx, func(tx *Tx) error {
		old, err := scanRun(tx.QueryRowContext(ctx, "SELECT "+runColumns+" FROM runs WHERE id = ?", params.OldRunID))
		if err != nil {
			return mapLookupError(err, "run", params.OldRunID)
		}
		if !old.Status.IsTerminal() || old.SupersededBy != params.RetryRunID {
			return fmt.Errorf("%w: run %s is %s with replacement %q", domain.ErrConflict, old.ID, old.Status, old.SupersededBy)
		}
		if err := tx.checkSlotInputs(ctx, params.SlotID, old.ExperimentID); err != nil {
			return err
		}
		if params.SlotExpectedRunID != old.ID {
			if err := checkRetryChain(ctx, tx, params.SlotExpectedRunID, old.ID); err != nil {
				return err
			}
		}
		if shared {
			result.Run, err = scanRun(tx.QueryRowContext(ctx, "SELECT "+runColumns+" FROM runs WHERE id = ?", params.RetryRunID))
			if err != nil {
				return mapLookupError(err, "run", params.RetryRunID)
			}
		} else {
			result.Run, err = insertRetry(ctx, tx, old, params.NewRun, params.Deps)
			if err != nil {
				return err
			}
		}
		if params.SlotID != "" {
			result.Plan, err = bindRetry(ctx, tx, params, result.Run)
			if err != nil {
				return err
			}
		}
		if event.Type != "" {
			event.ExperimentID, event.PlanID, event.RunID = result.Run.ExperimentID, result.Run.CreatedByPlanID, result.Run.ID
			if params.SlotID != "" {
				event.PlanID = result.Plan.ID
			}
			result.Event, err = appendEvent(ctx, tx, event)
		}
		return err
	})
	if err != nil {
		return CommitRetryResult{}, err
	}
	return result, nil
}

func checkRetryChain(ctx context.Context, tx *Tx, expected, old string) error {
	// UNION visits each run ID at most once, even if a damaged chain cycles.
	var reachable bool
	err := tx.QueryRowContext(ctx, `WITH RECURSIVE chain(id) AS (
		VALUES (?1)
		UNION
		SELECT r.superseded_by FROM runs r JOIN chain c ON r.id = c.id
		WHERE r.superseded_by IS NOT NULL
	)
	SELECT EXISTS(SELECT 1 FROM chain WHERE id = ?2) FROM runs WHERE id = ?1`, expected, old).Scan(&reachable)
	if err != nil {
		return mapLookupError(err, "run", expected)
	}
	if !reachable {
		return fmt.Errorf("%w: run %s is not a replacement of run %s", domain.ErrConflict, old, expected)
	}
	return nil
}

func insertRetry(ctx context.Context, tx *Tx, old, run domain.Run, deps []domain.RunDep) (domain.Run, error) {
	run.SeqScopeID, run.SeqNum = old.SeqScopeID, old.SeqNum
	run.Attempt, run.RetryOfRunID = old.Attempt+1, old.ID
	run.Status = domain.RunStatusQueued
	saved, err := insertRun(ctx, tx, run)
	if err != nil {
		return domain.Run{}, err
	}
	if err := insertRunDeps(ctx, tx, saved.ID, deps); err != nil {
		return domain.Run{}, err
	}
	_, err = tx.ExecContext(ctx, "UPDATE runs SET superseded_by = ? WHERE id = ?", saved.ID, old.ID)
	return saved, err
}

func bindRetry(ctx context.Context, tx *Tx, params CommitRetryParams, run domain.Run) (domain.Plan, error) {
	// Leave unsuccessful attempts active for the Hub to evaluate its retry budget.
	status := domain.PlanSlotStatusActive
	if run.Status == domain.RunStatusSucceeded {
		status = domain.PlanSlotStatusSucceeded
	}
	var planID string
	err := tx.QueryRowContext(ctx, `UPDATE plan_slots SET current_run_id = ?, reused = ?, status = ?
		WHERE id = ? AND current_run_id = ? RETURNING plan_id`,
		run.ID, params.RetryRunID != "", status, params.SlotID, params.SlotExpectedRunID).Scan(&planID)
	if errors.Is(err, sql.ErrNoRows) {
		var id string
		if err := tx.QueryRowContext(ctx, "SELECT id FROM plan_slots WHERE id = ?", params.SlotID).Scan(&id); err != nil {
			return domain.Plan{}, mapLookupError(err, "plan slot", params.SlotID)
		}
		return domain.Plan{}, fmt.Errorf("%w: slot %s no longer references run %s", domain.ErrConflict, params.SlotID, params.SlotExpectedRunID)
	}
	if err != nil {
		return domain.Plan{}, err
	}
	plan, err := tx.GetPlanByID(ctx, planID)
	if err != nil {
		return domain.Plan{}, err
	}
	if plan.Status == domain.PlanStatusCancelled {
		var multiple bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM plan_slots WHERE plan_id = ? AND id != ?)",
			planID, params.SlotID).Scan(&multiple); err != nil {
			return domain.Plan{}, err
		}
		if multiple {
			return domain.Plan{}, fmt.Errorf("%w: plan %s is cancelled", domain.ErrConflict, planID)
		}
	}
	if len(params.ReopenSlotIDs) > 0 {
		reopen, err := json.Marshal(params.ReopenSlotIDs)
		if err != nil {
			return domain.Plan{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE plan_slots SET status = 'pending', current_run_id = NULL, reused = 0
			WHERE plan_id = ? AND id IN (SELECT value FROM json_each(?)) AND status = 'blocked'`, planID, string(reopen)); err != nil {
			return domain.Plan{}, err
		}
	}
	switch plan.Status {
	case domain.PlanStatusFailed, domain.PlanStatusCompleted, domain.PlanStatusCancelled:
		return updatePlanStatus(ctx, tx, planID, domain.PlanStatusActive)
	}
	return plan, nil
}
