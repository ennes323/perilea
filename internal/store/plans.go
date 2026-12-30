package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

const planColumns = "id, experiment_id, client_request_id, name, spec_json, status, created_at"
const planSlotColumns = "id, plan_id, step_name, scope, variant_id, variant_key, matrix_key, current_run_id, reused, status"
const selectPlanSlots = "SELECT " + planSlotColumns + " FROM plan_slots WHERE plan_id = ? ORDER BY rowid"

func (s *Store) CreatePlanWithSlots(ctx context.Context, plan domain.Plan, slots []domain.PlanSlot, deps []domain.PlanSlotDep) (domain.Plan, []domain.PlanSlot, bool, error) {
	if plan.ExperimentID == "" || len(plan.Spec) == 0 {
		return domain.Plan{}, nil, false, fmt.Errorf("%w: plan experiment and spec are required", domain.ErrInvalidArgument)
	}
	var savedPlan domain.Plan
	var savedSlots []domain.PlanSlot
	var existed bool
	err := s.WriteTx(ctx, func(tx *Tx) error {
		if plan.ClientRequestID != "" {
			var err error
			savedPlan, err = scanPlan(tx.QueryRowContext(ctx,
				"SELECT "+planColumns+" FROM plans WHERE client_request_id = ?", plan.ClientRequestID))
			if err == nil {
				existed = true
				savedSlots, err = queryList(ctx, tx, scanPlanSlot, selectPlanSlots, savedPlan.ID)
				return err
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		if plan.ID == "" {
			plan.ID = domain.NewULID()
		}
		if plan.Status == "" {
			plan.Status = domain.PlanStatusActive
		}
		if plan.CreatedAt.IsZero() {
			plan.CreatedAt = time.Now().UTC()
		}
		var err error
		savedPlan, err = scanPlan(tx.QueryRowContext(ctx, `
			INSERT INTO plans (`+planColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING `+planColumns,
			plan.ID, plan.ExperimentID, nullableString(plan.ClientRequestID), nullableString(plan.Name),
			string(plan.Spec), plan.Status, formatTime(plan.CreatedAt)))
		if err != nil {
			return err
		}
		var saved domain.SavedPlanSpec
		if err := domain.UnmarshalJSONNumbers(plan.Spec, &saved); err != nil {
			return err
		}
		if saved.Scratch {
			if err := tx.EnsureV4Feature(ctx, FeatureScratchDAGPlans); err != nil {
				return err
			}
		}
		if saved.HasArmResources() {
			if err := tx.EnsureV4Feature(ctx, FeatureArmStepResources); err != nil {
				return err
			}
		}
		if len(saved.HubExternalInputs) > 0 {
			if err := tx.EnsureV4Feature(ctx, FeatureHubExternalInputs); err != nil {
				return err
			}
			for _, in := range saved.HubExternalInputs {
				if err := tx.checkExternalInput(ctx, plan.ExperimentID, in); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO plan_external_inputs(plan_id,step_name,artifact_id) VALUES(?,?,?)", plan.ID, in.Step, in.ArtifactID); err != nil {
					return err
				}
			}
		}
		savedSlots, err = insertPlanSlots(ctx, tx, savedPlan.ID, slots)
		if err != nil {
			return err
		}
		return insertRows(ctx, tx, "INSERT INTO plan_slot_deps (slot_id, depends_on_slot_id, alias, artifact_name)", deps,
			func(dep domain.PlanSlotDep) []any {
				return []any{dep.SlotID, dep.DependsOnSlotID, dep.Alias, dep.ArtifactName}
			})
	})
	if err != nil {
		return domain.Plan{}, nil, false, err
	}
	return savedPlan, savedSlots, existed, nil
}

// insertPlanSlots returns the slots as a later read would, in input order.
func insertPlanSlots(ctx context.Context, tx *Tx, planID string, slots []domain.PlanSlot) ([]domain.PlanSlot, error) {
	var saved []domain.PlanSlot
	for _, slot := range slots {
		if slot.ID == "" {
			slot.ID = domain.NewULID()
		}
		if slot.Status == "" {
			slot.Status = domain.PlanSlotStatusPending
		}
		slot.PlanID = planID
		saved = append(saved, slot)
	}
	err := insertRows(ctx, tx, "INSERT INTO plan_slots ("+planSlotColumns+")", saved, func(slot domain.PlanSlot) []any {
		return []any{slot.ID, slot.PlanID, slot.StepName, slot.Scope, nullableString(slot.VariantID), slot.VariantKey,
			slot.MatrixKey, nullableString(slot.CurrentRunID), slot.Reused, slot.Status}
	})
	return saved, err
}

// GetPlansByIDs returns the plans that exist, keyed by ID. An absent ID has no entry.
func (s *Store) GetPlansByIDs(ctx context.Context, ids []string) (map[string]domain.Plan, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) (map[string]domain.Plan, error) { return getPlansByIDs(ctx, tx, ids) })
}

// GetPlansByIDs reads inside the transaction.
func (tx *Tx) GetPlansByIDs(ctx context.Context, ids []string) (map[string]domain.Plan, error) {
	return getPlansByIDs(ctx, tx, ids)
}

func getPlansByIDs(ctx context.Context, q rowsQuerier, ids []string) (map[string]domain.Plan, error) {
	return getByIDs(ctx, q, scanPlan, func(plan domain.Plan) string { return plan.ID }, plansByIDsSQL, ids)
}

const plansByIDsSQL = "SELECT " + planColumns + " FROM plans WHERE id IN (SELECT value FROM json_each(?))"

func (s *Store) GetPlanByID(ctx context.Context, id string) (domain.Plan, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) (domain.Plan, error) { return getPlanByID(ctx, tx, id) })
}

// GetPlanByID reads inside the transaction.
func (tx *Tx) GetPlanByID(ctx context.Context, id string) (domain.Plan, error) {
	return getPlanByID(ctx, tx, id)
}

func getPlanByID(ctx context.Context, q sqlQuerier, id string) (domain.Plan, error) {
	plan, err := scanPlan(q.QueryRowContext(ctx, "SELECT "+planColumns+" FROM plans WHERE id = ?", id))
	return plan, mapLookupError(err, "plan", id)
}

func (s *Store) GetPlanByClientRequestID(ctx context.Context, clientReqID string) (domain.Plan, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) (domain.Plan, error) {
		plan, err := scanPlan(tx.QueryRowContext(ctx,
			"SELECT "+planColumns+" FROM plans WHERE client_request_id = ?", clientReqID))
		return plan, mapLookupError(err, "plan", clientReqID)
	})
}

// ListActivePlans preserves experiment initial-name order and ListPlans tie breaks.
func (s *Store) ListActivePlans(ctx context.Context) ([]domain.Plan, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) ([]domain.Plan, error) { return listActivePlans(ctx, tx) })
}

// ListActivePlans reads inside the transaction.
func (tx *Tx) ListActivePlans(ctx context.Context) ([]domain.Plan, error) {
	return listActivePlans(ctx, tx)
}

func listActivePlans(ctx context.Context, q rowsQuerier) ([]domain.Plan, error) {
	return queryList(ctx, q, scanPlan, `SELECT p.id,p.experiment_id,p.client_request_id,p.name,p.spec_json,p.status,p.created_at
 FROM plans p JOIN experiments e ON e.id=p.experiment_id
 WHERE p.status='active' ORDER BY e.name,p.created_at DESC,p.id DESC`)
}

// ListPlanIndex omits saved specs, which may contain large submission snapshots.
func (s *Store) ListPlanIndex(ctx context.Context, experimentID string, includeArchived bool, limit int) ([]domain.Plan, error) {
	query := `SELECT p.id,p.experiment_id,NULL,p.name,CASE WHEN json_extract(p.spec_json,'$.hub_scratch')=1 THEN '{"hub_scratch":true}' ELSE NULL END,p.status,p.created_at
 FROM plans p JOIN experiments e ON e.id=p.experiment_id WHERE (? OR e.archived_at IS NULL)`
	args := []any{includeArchived}
	if experimentID != "" {
		query += " AND p.experiment_id=?"
		args = append(args, experimentID)
	}
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) ([]domain.Plan, error) {
		return queryList(ctx, tx, scanPlan, query+" ORDER BY p.created_at DESC,p.id DESC LIMIT ?", append(args, limit)...)
	})
}

func (s *Store) ListPlans(ctx context.Context, experimentID string, statuses ...domain.PlanStatus) ([]domain.Plan, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) ([]domain.Plan, error) { return listPlans(ctx, tx, experimentID, statuses) })
}

// ListPlans reads inside the transaction.
func (tx *Tx) ListPlans(ctx context.Context, experimentID string, statuses ...domain.PlanStatus) ([]domain.Plan, error) {
	return listPlans(ctx, tx, experimentID, statuses)
}

func listPlans(ctx context.Context, q rowsQuerier, experimentID string, statuses []domain.PlanStatus) ([]domain.Plan, error) {
	query, args := plansQuery(experimentID, statuses)
	return queryList(ctx, q, scanPlan, query, args...)
}

func plansQuery(experimentID string, statuses []domain.PlanStatus) (string, []any) {
	query := "SELECT " + planColumns + " FROM plans WHERE experiment_id = ?"
	args := []any{experimentID}
	if len(statuses) > 0 {
		query += " AND status IN (?" + strings.Repeat(", ?", len(statuses)-1) + ")"
		for _, status := range statuses {
			args = append(args, status)
		}
	}
	return query + " ORDER BY created_at DESC, id DESC", args
}

func (s *Store) UpdatePlanStatusWithEvent(ctx context.Context, planID string, status domain.PlanStatus, event domain.Event) (domain.Plan, domain.Event, error) {
	expected := "plan_" + string(status)
	if status == domain.PlanStatusActive {
		expected = "plan_resumed"
	}
	return s.writePlanChange(ctx, event, expected, func(tx *Tx) (domain.Plan, error) {
		return updatePlanStatus(ctx, tx, planID, status)
	})
}

// writePlanChange derives event targets from the affected plan and returns
// neither the plan nor the event unless both writes commit.
func (s *Store) writePlanChange(ctx context.Context, event domain.Event, expected string, change func(*Tx) (domain.Plan, error)) (domain.Plan, domain.Event, error) {
	event, err := prepareTransitionEvent(event, expected)
	if err != nil {
		return domain.Plan{}, domain.Event{}, err
	}
	var plan domain.Plan
	var saved domain.Event
	err = s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		plan, err = change(tx)
		if err != nil {
			return err
		}
		event.ExperimentID, event.PlanID, event.RunID = plan.ExperimentID, plan.ID, ""
		saved, err = appendEvent(ctx, tx, event)
		return err
	})
	if err != nil {
		return domain.Plan{}, domain.Event{}, err
	}
	return plan, saved, nil
}

func updatePlanStatus(ctx context.Context, tx *Tx, planID string, status domain.PlanStatus) (domain.Plan, error) {
	plan, err := scanPlan(tx.QueryRowContext(ctx, "UPDATE plans SET status = ? WHERE id = ? RETURNING "+planColumns, status, planID))
	return plan, mapLookupError(err, "plan", planID)
}

// ListPlanSlotsByPlanIDs keeps insertion order within each plan.
func (s *Store) ListPlanSlotsByPlanIDs(ctx context.Context, ids []string) (map[string][]domain.PlanSlot, error) {
	return listPlanSlotsByPlanIDs(ctx, s.reader, ids)
}

// ListPlanSlotsByPlanIDs reads inside the transaction.
func (tx *Tx) ListPlanSlotsByPlanIDs(ctx context.Context, ids []string) (map[string][]domain.PlanSlot, error) {
	return listPlanSlotsByPlanIDs(ctx, tx, ids)
}

func listPlanSlotsByPlanIDs(ctx context.Context, q rowsQuerier, ids []string) (map[string][]domain.PlanSlot, error) {
	slots, err := listByKeys(ctx, q, scanPlanSlot, slotsByPlanIDsSQL, ids)
	if err != nil {
		return nil, err
	}
	byPlan := make(map[string][]domain.PlanSlot)
	for _, slot := range slots {
		byPlan[slot.PlanID] = append(byPlan[slot.PlanID], slot)
	}
	return byPlan, nil
}

const slotsByPlanIDsSQL = "SELECT " + planSlotColumns + ` FROM plan_slots
 WHERE plan_id IN (SELECT value FROM json_each(?)) ORDER BY plan_id,rowid`

func (s *Store) ListPlanSlots(ctx context.Context, planID string) ([]domain.PlanSlot, error) {
	return queryList(ctx, s.reader, scanPlanSlot, selectPlanSlots, planID)
}

// ListPlanSlots reads inside the transaction.
func (tx *Tx) ListPlanSlots(ctx context.Context, planID string) ([]domain.PlanSlot, error) {
	return queryList(ctx, tx, scanPlanSlot, selectPlanSlots, planID)
}

const selectExperimentMatrixSlots = `SELECT s.id, s.plan_id, s.step_name, s.scope, s.variant_id, s.variant_key,
	s.matrix_key, s.current_run_id, s.reused, s.status
	FROM plan_slots AS s JOIN plans AS p ON p.id = s.plan_id
	WHERE p.experiment_id = ? AND s.scope = 'matrix' AND s.current_run_id IS NOT NULL`

const orderExperimentMatrixSlots = " ORDER BY s.plan_id, s.step_name, s.variant_key, s.matrix_key, s.id"

// ListExperimentMatrixSlots returns the matrix-scope slots of every plan of the
// experiment that are bound to a run, optionally limited to one step.
func (s *Store) ListExperimentMatrixSlots(ctx context.Context, experimentID, stepName string) ([]domain.PlanSlot, error) {
	return listExperimentMatrixSlots(ctx, s.reader, experimentID, stepName)
}

// ListExperimentMatrixSlots reads inside the transaction.
func (tx *Tx) ListExperimentMatrixSlots(ctx context.Context, experimentID, stepName string) ([]domain.PlanSlot, error) {
	return listExperimentMatrixSlots(ctx, tx, experimentID, stepName)
}

func listExperimentMatrixSlots(ctx context.Context, q rowsQuerier, experimentID, stepName string) ([]domain.PlanSlot, error) {
	query := selectExperimentMatrixSlots
	args := []any{experimentID}
	if stepName != "" {
		query += " AND s.step_name = ?"
		args = append(args, stepName)
	}
	return queryList(ctx, q, scanPlanSlot, query+orderExperimentMatrixSlots, args...)
}

func (s *Store) ListPlanSlotDeps(ctx context.Context, planID string) ([]domain.PlanSlotDep, error) {
	return queryList(ctx, s.reader, func(row rowScanner) (domain.PlanSlotDep, error) {
		var dep domain.PlanSlotDep
		err := row.Scan(&dep.SlotID, &dep.DependsOnSlotID, &dep.Alias, &dep.ArtifactName)
		return dep, err
	}, `SELECT slot_id, depends_on_slot_id, alias, artifact_name FROM plan_slot_deps
		WHERE slot_id IN (SELECT id FROM plan_slots WHERE plan_id = ?)
		ORDER BY slot_id, depends_on_slot_id, alias, artifact_name`, planID)
}

func (s *Store) GetPlanSlotByID(ctx context.Context, slotID string) (domain.PlanSlot, error) {
	slot, err := scanPlanSlot(s.reader.QueryRowContext(ctx, "SELECT "+planSlotColumns+" FROM plan_slots WHERE id = ?", slotID))
	return slot, mapLookupError(err, "plan slot", slotID)
}

func (s *Store) ListSlotsByRunID(ctx context.Context, runID string) ([]domain.PlanSlot, error) {
	return queryList(ctx, s.reader, scanPlanSlot,
		"SELECT "+planSlotColumns+" FROM plan_slots WHERE current_run_id = ? ORDER BY id", runID)
}

func (s *Store) UpdatePlanSlotStatuses(ctx context.Context, updates map[string]domain.PlanSlotStatus) error {
	return s.WriteTx(ctx, func(tx *Tx) error {
		for id, status := range updates {
			if _, err := updatePlanSlotStatus(ctx, tx, id, status); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) UpdatePlanSlotStatusesWithEvent(ctx context.Context, updates map[string]domain.PlanSlotStatus, event domain.Event) (domain.Event, error) {
	if len(updates) == 0 {
		return domain.Event{}, fmt.Errorf("%w: expected slots to block", domain.ErrInvalidArgument)
	}
	ids := slices.Sorted(maps.Keys(updates))
	for _, id := range ids {
		if updates[id] != domain.PlanSlotStatusBlocked {
			return domain.Event{}, fmt.Errorf("%w: expected blocked slot status", domain.ErrInvalidArgument)
		}
	}
	_, saved, err := s.writePlanChange(ctx, event, "plan_slot_blocked", func(tx *Tx) (domain.Plan, error) {
		var planID string
		for _, id := range ids {
			owner, err := updatePlanSlotStatus(ctx, tx, id, domain.PlanSlotStatusBlocked)
			if err != nil {
				return domain.Plan{}, err
			}
			if planID != "" && planID != owner {
				return domain.Plan{}, fmt.Errorf("%w: slot event spans multiple plans", domain.ErrInvalidArgument)
			}
			planID = owner
		}
		return tx.GetPlanByID(ctx, planID)
	})
	return saved, err
}

func updatePlanSlotStatus(ctx context.Context, tx *Tx, id string, status domain.PlanSlotStatus) (string, error) {
	var planID string
	err := tx.QueryRowContext(ctx, "UPDATE plan_slots SET status = ? WHERE id = ? RETURNING plan_id", status, id).Scan(&planID)
	return planID, mapLookupError(err, "plan slot", id)
}

func (s *Store) CancelPlanAndFindUnreferencedRunsWithEvent(ctx context.Context, planID string, event domain.Event) (domain.Plan, []string, domain.Event, error) {
	var runs []string
	plan, saved, err := s.writePlanChange(ctx, event, "plan_cancelled", func(tx *Tx) (domain.Plan, error) {
		var plan domain.Plan
		var err error
		plan, runs, err = cancelPlan(ctx, tx, planID)
		return plan, err
	})
	if err != nil {
		return domain.Plan{}, nil, domain.Event{}, err
	}
	return plan, runs, saved, nil
}

func cancelPlan(ctx context.Context, tx *Tx, planID string) (domain.Plan, []string, error) {
	plan, err := updatePlanStatus(ctx, tx, planID, domain.PlanStatusCancelled)
	if err != nil {
		return domain.Plan{}, nil, err
	}
	// The plan is already cancelled, so only other live plans can still hold a run.
	runs, err := queryList(ctx, tx, func(row rowScanner) (string, error) {
		var id string
		err := row.Scan(&id)
		return id, err
	}, unreferencedRunsSQL, planID)
	if err != nil {
		return domain.Plan{}, nil, err
	}
	_, err = tx.ExecContext(ctx, "UPDATE plan_slots SET status = ? WHERE plan_id = ? AND status IN ('pending', 'active')",
		domain.PlanSlotStatusCancelled, planID)
	return plan, runs, err
}

const unreferencedRunsSQL = `SELECT DISTINCT c.current_run_id FROM plan_slots c
	WHERE c.plan_id = ? AND c.status IN ('pending', 'active') AND c.current_run_id IS NOT NULL
	  AND NOT EXISTS (SELECT 1 FROM plan_slots s JOIN plans p ON p.id = s.plan_id
		WHERE s.current_run_id = c.current_run_id AND s.status = 'active' AND p.status IN ('active', 'paused'))
	ORDER BY c.current_run_id`

// PendingPlanCancellations rechecks sharing at redelivery, including a plan that
// bound the same run after the initial cancellation attempt.
func (s *Store) PendingPlanCancellations(ctx context.Context, planID string) ([]string, error) {
	return queryList(ctx, s.reader, func(row rowScanner) (string, error) {
		var id string
		err := row.Scan(&id)
		return id, err
	}, pendingCancellationsSQL, planID)
}

const pendingCancellationsSQL = `SELECT DISTINCT r.id FROM plan_slots c JOIN runs r ON c.current_run_id = r.id
	WHERE c.plan_id = ? AND c.status = 'cancelled'
	AND r.status IN ('queued', 'assigned', 'preparing', 'running')
	AND NOT EXISTS (SELECT 1 FROM plan_slots s JOIN plans p ON s.plan_id = p.id
		WHERE s.current_run_id = r.id AND s.status = 'active' AND p.status IN ('active', 'paused'))
	ORDER BY r.id`

const countActiveSlotsByRunSQL = `SELECT COUNT(*) FROM plan_slots s JOIN plans p ON p.id = s.plan_id
	WHERE s.current_run_id = ? AND s.status = 'active' AND p.status IN ('active', 'paused')`

func (s *Store) CountActiveSlotsByRun(ctx context.Context, runID string) (int, error) {
	var count int
	err := s.reader.QueryRowContext(ctx, countActiveSlotsByRunSQL, runID).Scan(&count)
	return count, err
}

func scanPlan(row rowScanner) (domain.Plan, error) {
	var plan domain.Plan
	var requestID, name sql.NullString
	var createdAt string
	if err := row.Scan(&plan.ID, &plan.ExperimentID, &requestID, &name, (*[]byte)(&plan.Spec), &plan.Status, &createdAt); err != nil {
		return domain.Plan{}, err
	}
	plan.ClientRequestID, plan.Name = requestID.String, name.String
	var err error
	plan.CreatedAt, err = time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return domain.Plan{}, fmt.Errorf("parse created_at: %w", err)
	}
	return plan, nil
}

func scanPlanSlot(row rowScanner) (domain.PlanSlot, error) {
	var slot domain.PlanSlot
	var variantID, runID sql.NullString
	if err := row.Scan(&slot.ID, &slot.PlanID, &slot.StepName, &slot.Scope, &variantID, &slot.VariantKey,
		&slot.MatrixKey, &runID, &slot.Reused, &slot.Status); err != nil {
		return domain.PlanSlot{}, err
	}
	slot.VariantID, slot.CurrentRunID = variantID.String, runID.String
	return slot, nil
}

// Serialize the final availability check with deletion and publication.
func (tx *Tx) checkExternalInput(ctx context.Context, experimentID string, in domain.SavedPlanExternalInput) error {
	var ok bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM artifacts a JOIN runs r ON r.id=a.run_id
 WHERE a.id=? AND a.run_id=? AND a.name=? AND a.sha256=? AND r.experiment_id=? AND
 EXISTS(SELECT 1 FROM artifact_locations l WHERE l.artifact_id=a.id AND l.state='present'))`, in.ArtifactID, in.RunID, in.ArtifactName, in.SHA256, experimentID).Scan(&ok)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: %w: %s/%s", ErrExternalInput, domain.ErrPrecondition, in.RunID, in.ArtifactName)
	}
	return nil
}

// ErrExternalInput indicates that a pinned producer artifact can no longer be bound.
var ErrExternalInput = errors.New("external input changed or unavailable")

func (tx *Tx) checkSlotInputs(ctx context.Context, slotID, experimentID string) error {
	if !tx.hasV4 || slotID == "" {
		return nil
	}
	var step string
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT s.step_name,json_extract(p.spec_json,'$.hub_external_inputs') FROM plan_slots s JOIN plans p ON s.plan_id=p.id WHERE s.id=?`, slotID).Scan(&step, &raw)
	if err != nil {
		return mapLookupError(err, "plan slot", slotID)
	}
	if len(raw) == 0 {
		return nil
	}
	var inputs []domain.SavedPlanExternalInput
	if err := domain.UnmarshalJSONNumbers(raw, &inputs); err != nil {
		return err
	}
	for _, in := range inputs {
		if in.Step == step {
			if err := tx.checkExternalInput(ctx, experimentID, in); err != nil {
				return err
			}
		}
	}
	return nil
}
