package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/ennes323/perilea/internal/domain"
)

// writableName refuses a write through an old name or to an archived target.
func writableName(kind, requested, current string, archivedAt *time.Time) error {
	if requested != current {
		return fmt.Errorf("%w: %s %q was renamed to %q", domain.ErrPrecondition, kind, requested, current)
	}
	if archivedAt != nil {
		return fmt.Errorf("%w: %s %q is archived", domain.ErrPrecondition, kind, current)
	}
	return validateLedgerPath(kind, requested)
}

// Artifact names may be relative paths. Keep ordinary dots in names, but
// never accept segments that path cleaning would discard or resolve.
func validateLedgerPath(kind, name string) error {
	for part := range strings.SplitSeq(name, "/") {
		if part == "." || part == ".." || part == "" || strings.ContainsRune(part, 0) {
			return fmt.Errorf("%w: unsafe %s name %q", domain.ErrInvalidArgument, kind, name)
		}
	}
	return nil
}

func validateNewName(kind, name string) error {
	if name == "" || strings.TrimSpace(name) != name || strings.ContainsAny(name, "/@") ||
		strings.ContainsFunc(name, unicode.IsControl) {
		return fmt.Errorf("%w: new %s name %q must be non-empty without surrounding spaces, '/', '@', or control characters",
			domain.ErrInvalidArgument, kind, name)
	}
	return validateLedgerPath(kind, name)
}

// RenameExperiment makes newName the current name. The earlier names stay reserved for the
// experiment, and a rename back to one of them reuses its row.
func (s *Store) RenameExperiment(ctx context.Context, id, newName string) (domain.Experiment, bool, error) {
	if err := validateNewName("experiment", newName); err != nil {
		return domain.Experiment{}, false, err
	}
	var exp domain.Experiment
	var changed bool
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		if exp, err = getExperimentByID(ctx, tx, id); err != nil || exp.DisplayName() == newName {
			return err
		}
		var owner string
		err = tx.QueryRowContext(ctx, "SELECT experiment_id FROM experiment_names WHERE name = ?", newName).Scan(&owner)
		if err == nil && owner != id {
			return fmt.Errorf("%w: experiment name %q belongs to experiment %s", domain.ErrConflict, newName, owner)
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err := checkExperimentIDName(ctx, tx, id, newName); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			"UPDATE experiment_names SET is_current = 0 WHERE experiment_id = ? AND is_current = 1", id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO experiment_names (name, experiment_id, is_current, created_at)
			VALUES (?, ?, 1, ?) ON CONFLICT (name) DO UPDATE SET is_current = 1`,
			newName, id, formatTime(time.Now())); err != nil {
			return err
		}
		changed = true
		exp, err = getExperimentByID(ctx, tx, id)
		return err
	})
	if err != nil {
		return domain.Experiment{}, false, err
	}
	return exp, changed, nil
}

// RenameVariant makes newName the current name within the variant's experiment. The earlier
// names stay reserved for the variant, and a rename back to one of them reuses its row.
func (s *Store) RenameVariant(ctx context.Context, id, newName string) (domain.Variant, bool, error) {
	if err := validateNewName("variant", newName); err != nil {
		return domain.Variant{}, false, err
	}
	var variant domain.Variant
	var changed bool
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		if variant, err = getVariantByID(ctx, tx, id); err != nil || variant.DisplayName() == newName {
			return err
		}
		var owner string
		err = tx.QueryRowContext(ctx, "SELECT variant_id FROM variant_names WHERE experiment_id = ? AND name = ?",
			variant.ExperimentID, newName).Scan(&owner)
		if err == nil && owner != id {
			return fmt.Errorf("%w: variant name %q belongs to variant %s", domain.ErrConflict, newName, owner)
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			"UPDATE variant_names SET is_current = 0 WHERE variant_id = ? AND is_current = 1", id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO variant_names (experiment_id, name, variant_id, is_current, created_at)
			VALUES (?, ?, ?, 1, ?) ON CONFLICT (experiment_id, name) DO UPDATE SET is_current = 1`,
			variant.ExperimentID, newName, id, formatTime(time.Now())); err != nil {
			return err
		}
		changed = true
		variant, err = getVariantByID(ctx, tx, id)
		return err
	})
	if err != nil {
		return domain.Variant{}, false, err
	}
	return variant, changed, nil
}

// reference is one kind of row that blocks a lifecycle action. Its query selects an example ID.
type reference struct{ kind, query string }

// refuseReferenced fails with the first reference found, so the caller writes nothing.
func refuseReferenced(ctx context.Context, tx *Tx, action, target string, refs []reference, args ...any) error {
	for _, ref := range refs {
		var id string
		err := tx.QueryRowContext(ctx, ref.query+" LIMIT 1", args...).Scan(&id)
		if err == nil {
			return fmt.Errorf("%w: cannot %s %s: %s %s refers to it", domain.ErrPrecondition, action, target, ref.kind, id)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	return nil
}

const (
	unfinishedRun = "status IN ('queued', 'assigned', 'preparing', 'running')"

	// The variant queries bind ?1 to the variant ID and ?2 to its experiment ID.
	variantNames = "(SELECT name FROM variant_names WHERE variant_id = ?1)"
	// variantInPlan matches a slot of the plan or a variant ID or name in its saved spec.
	// In a plan with arms, the research baseline and changed_vars_by_arm keys are arm names.
	variantInPlan = `(EXISTS (SELECT 1 FROM plan_slots WHERE plan_slots.plan_id = plans.id AND plan_slots.variant_id = ?1)
		OR EXISTS (SELECT 1 FROM json_each(plans.spec_json, '$.hub_variants') WHERE key = ?1)
		OR EXISTS (SELECT 1 FROM json_each(plans.spec_json, '$.hub_step_code') WHERE json_extract(value, '$.Key') = ?1)
		OR EXISTS (SELECT 1 FROM json_each(plans.spec_json, '$.variants') WHERE value IN ` + variantNames + `)
		OR EXISTS (SELECT 1 FROM json_each(plans.spec_json, '$.arms') WHERE json_extract(value, '$.code') IN ` + variantNames + `)
		OR (COALESCE(json_array_length(plans.spec_json, '$.arms'), 0) = 0
			AND (json_extract(plans.spec_json, '$.research.baseline') IN ` + variantNames + `
				OR EXISTS (SELECT 1 FROM json_each(plans.spec_json, '$.research.changed_vars_by_arm') WHERE key IN ` + variantNames + `))))`
)

var (
	experimentArchiveRefs = []reference{
		{"run", "SELECT id FROM runs WHERE experiment_id = ?1 AND " + unfinishedRun},
		{"plan", "SELECT id FROM plans WHERE experiment_id = ?1 AND status IN ('active', 'paused')"},
	}
	experimentDeleteRefs = []reference{
		{"conclusion of experiment", "SELECT id FROM experiments WHERE id = ?1 AND COALESCE(conclusion, '') != ''"},
		{"variant", "SELECT id FROM variants WHERE experiment_id = ?1"},
		{"plan", "SELECT id FROM plans WHERE experiment_id = ?1"},
		{"run", "SELECT id FROM runs WHERE experiment_id = ?1"},
		{"event", "SELECT seq FROM events WHERE experiment_id = ?1"},
	}
	variantArchiveRefs = []reference{
		{"run", "SELECT id FROM runs WHERE experiment_id = ?2 AND (variant_id = ?1 OR base_variant_id = ?1) AND " + unfinishedRun},
		{"plan", "SELECT id FROM plans WHERE experiment_id = ?2 AND status IN ('active', 'paused') AND " + variantInPlan},
	}
	variantDeleteRefs = []reference{
		{"run", "SELECT id FROM runs WHERE experiment_id = ?2 AND (variant_id = ?1 OR base_variant_id = ?1)"},
		{"conclusion of variant", "SELECT id FROM variants WHERE id = ?1 AND COALESCE(conclusion, '') != ''"},
		{"plan", "SELECT id FROM plans WHERE experiment_id = ?2 AND " + variantInPlan},
		// A saved plan keeps the parent of each variant, which a later snapshot can change. A parent does not run, so archive ignores it.
		{"plan", `SELECT id FROM plans WHERE experiment_id = ?2 AND EXISTS (SELECT 1 FROM json_each(plans.spec_json, '$.hub_variants')
			WHERE json_extract(value, '$.ParentVariantID') = ?1)`},
		{"child variant", "SELECT id FROM variants WHERE experiment_id = ?2 AND parent_variant_id = ?1"},
		// json_tree covers the primary evidence and each more_evidence snapshot,
		// including nested cohort references by ID or initial name.
		{"conclusion", `SELECT COALESCE(json_extract(payload_json, '$.id'), seq) FROM events
			WHERE experiment_id = ?2 AND type = 'conclusion_recorded' AND EXISTS (SELECT 1 FROM json_tree(events.payload_json)
				WHERE (key = 'variant_id' AND atom = ?1) OR (key IN ('variant_name', 'baseline_variant') AND atom IN ` + variantNames + `))`},
	}
)

// ArchiveExperiment refuses while a run of the experiment is unfinished or one of its plans is active or paused.
func (s *Store) ArchiveExperiment(ctx context.Context, id string, at time.Time) (domain.Experiment, bool, error) {
	var exp domain.Experiment
	var changed bool
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		if exp, err = getExperimentByID(ctx, tx, id); err != nil || exp.ArchivedAt != nil {
			return err
		}
		target := fmt.Sprintf("experiment %q", exp.DisplayName())
		if err := refuseReferenced(ctx, tx, "archive", target, experimentArchiveRefs, id); err != nil {
			return err
		}
		changed = true
		exp, err = scanExperiment(tx.QueryRowContext(ctx,
			"UPDATE experiments SET archived_at = ? WHERE id = ? RETURNING "+experimentColumns, formatTime(at), id))
		return err
	})
	if err != nil {
		return domain.Experiment{}, false, err
	}
	return exp, changed, nil
}

func (s *Store) UnarchiveExperiment(ctx context.Context, id string) (domain.Experiment, bool, error) {
	var exp domain.Experiment
	var changed bool
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		if exp, err = getExperimentByID(ctx, tx, id); err != nil || exp.ArchivedAt == nil {
			return err
		}
		changed = true
		exp, err = scanExperiment(tx.QueryRowContext(ctx,
			"UPDATE experiments SET archived_at = NULL WHERE id = ? RETURNING "+experimentColumns, id))
		return err
	})
	if err != nil {
		return domain.Experiment{}, false, err
	}
	return exp, changed, nil
}

// DeleteExperiment removes an experiment with no variants, plans, runs, or events, and frees its names.
// It returns the experiment as it was.
func (s *Store) DeleteExperiment(ctx context.Context, id string) (domain.Experiment, error) {
	var exp domain.Experiment
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		if exp, err = getExperimentByID(ctx, tx, id); err != nil {
			return err
		}
		target := fmt.Sprintf("experiment %q", exp.DisplayName())
		if err := refuseReferenced(ctx, tx, "delete", target, experimentDeleteRefs, id); err != nil {
			return err
		}
		for _, stmt := range []string{"DELETE FROM experiment_names WHERE experiment_id = ?", "DELETE FROM experiments WHERE id = ?"} {
			if _, err := tx.ExecContext(ctx, stmt, id); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return domain.Experiment{}, err
	}
	return exp, nil
}

// ArchiveVariant refuses while an unfinished run uses the variant or an active or paused plan refers to it.
func (s *Store) ArchiveVariant(ctx context.Context, id string, at time.Time) (domain.Variant, bool, error) {
	var variant domain.Variant
	var changed bool
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		if variant, err = getVariantByID(ctx, tx, id); err != nil || variant.ArchivedAt != nil {
			return err
		}
		target := fmt.Sprintf("variant %q", variant.DisplayName())
		if err := refuseReferenced(ctx, tx, "archive", target, variantArchiveRefs, id, variant.ExperimentID); err != nil {
			return err
		}
		changed = true
		variant, err = scanVariant(tx.QueryRowContext(ctx,
			"UPDATE variants SET archived_at = ? WHERE id = ? RETURNING "+variantColumns, formatTime(at), id))
		return err
	})
	if err != nil {
		return domain.Variant{}, false, err
	}
	return variant, changed, nil
}

// UnarchiveVariant refuses while the variant's experiment is archived.
func (s *Store) UnarchiveVariant(ctx context.Context, id string) (domain.Variant, bool, error) {
	var variant domain.Variant
	var changed bool
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		if variant, err = getVariantByID(ctx, tx, id); err != nil || variant.ArchivedAt == nil {
			return err
		}
		exp, err := getExperimentByID(ctx, tx, variant.ExperimentID)
		if err != nil {
			return err
		}
		if exp.ArchivedAt != nil {
			return fmt.Errorf("%w: variant %q belongs to archived experiment %q (%s); unarchive the experiment first",
				domain.ErrPrecondition, variant.DisplayName(), exp.DisplayName(), exp.ID)
		}
		changed = true
		variant, err = scanVariant(tx.QueryRowContext(ctx,
			"UPDATE variants SET archived_at = NULL WHERE id = ? RETURNING "+variantColumns, id))
		return err
	})
	if err != nil {
		return domain.Variant{}, false, err
	}
	return variant, changed, nil
}

// DeleteVariant removes a variant that nothing refers to, with its revisions, and frees its names.
// It returns the variant as it was. The Git refs of its revisions stay.
func (s *Store) DeleteVariant(ctx context.Context, id string) (domain.Variant, error) {
	var variant domain.Variant
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		if variant, err = getVariantByID(ctx, tx, id); err != nil {
			return err
		}
		target := fmt.Sprintf("variant %q", variant.DisplayName())
		if err := refuseReferenced(ctx, tx, "delete", target, variantDeleteRefs, id, variant.ExperimentID); err != nil {
			return err
		}
		for _, stmt := range []string{
			"DELETE FROM variant_revisions WHERE variant_id = ?",
			"DELETE FROM variant_names WHERE variant_id = ?",
			"DELETE FROM variants WHERE id = ?",
		} {
			if _, err := tx.ExecContext(ctx, stmt, id); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return domain.Variant{}, err
	}
	return variant, nil
}
