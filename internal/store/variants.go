package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

// variantColumns reads CurrentName from the name table only when it differs from the initial name.
const variantColumns = `variants.id, variants.experiment_id, variants.name,
	NULLIF((SELECT n.name FROM variant_names n WHERE n.variant_id = variants.id AND n.is_current = 1), variants.name),
	parent_variant_id, note, conclusion, snapshot_commit, code_tree_hash, revision, source_branch, source_commit, created_at, archived_at`
const revisionColumns = "variant_id, revision, snapshot_commit, code_tree_hash, git_ref, source_branch, source_commit, created_at"

type UpsertVariantSnapshotParams struct {
	ExperimentID   string
	Name           string
	SnapshotCommit string
	CodeTreeHash   string
	SourceBranch   string
	SourceCommit   string

	// Nil preserves the existing value. An empty string clears it.
	ParentVariantID *string
	Note            *string
}

func (s *Store) UpsertVariantSnapshot(ctx context.Context, params UpsertVariantSnapshotParams) (domain.Variant, domain.VariantRevision, error) {
	if params.ExperimentID == "" || params.Name == "" || params.SnapshotCommit == "" || params.CodeTreeHash == "" {
		return domain.Variant{}, domain.VariantRevision{}, fmt.Errorf(
			"%w: experiment ID, variant name, snapshot commit, and code tree hash are required", domain.ErrInvalidArgument)
	}

	var variant domain.Variant
	var rev domain.VariantRevision
	err := s.WriteTx(ctx, func(tx *Tx) error {
		exp, err := getExperimentByID(ctx, tx, params.ExperimentID)
		if err != nil {
			return err
		}
		if exp.ArchivedAt != nil {
			return fmt.Errorf("%w: experiment %q is archived", domain.ErrPrecondition, exp.DisplayName())
		}
		existing, err := getVariantByName(ctx, tx, exp.ID, params.Name)
		found := err == nil
		if found {
			if err := writableName("variant", params.Name, existing.DisplayName(), existing.ArchivedAt); err != nil {
				return err
			}
		} else if !errors.Is(err, domain.ErrNotFound) {
			return err
		} else if err := validateNewName("variant", params.Name); err != nil {
			return err
		}
		if params.ParentVariantID != nil && *params.ParentVariantID != "" {
			var parentExperimentID string
			if err := tx.QueryRowContext(ctx, "SELECT experiment_id FROM variants WHERE id = ?",
				*params.ParentVariantID).Scan(&parentExperimentID); err != nil {
				return mapLookupError(err, "parent variant", *params.ParentVariantID)
			}
			if parentExperimentID != exp.ID {
				return fmt.Errorf("%w: parent variant belongs to a different experiment", domain.ErrInvalidArgument)
			}
			if found {
				if err := checkVariantParentCycle(ctx, tx, existing.ID, *params.ParentVariantID); err != nil {
					return err
				}
			}
		}

		now := time.Now().UTC()
		if found {
			variant, err = scanVariant(tx.QueryRowContext(ctx, `
				UPDATE variants SET
					parent_variant_id = CASE WHEN ? IS NULL THEN parent_variant_id ELSE NULLIF(?, '') END,
					note = COALESCE(?, note),
					snapshot_commit = ?,
					code_tree_hash = ?,
					revision = revision + 1,
					source_branch = NULLIF(?, ''),
					source_commit = NULLIF(?, '')
				WHERE id = ? RETURNING `+variantColumns,
				params.ParentVariantID, params.ParentVariantID, params.Note, params.SnapshotCommit, params.CodeTreeHash,
				params.SourceBranch, params.SourceCommit, existing.ID))
		} else {
			variant, err = scanVariant(tx.QueryRowContext(ctx, `
				INSERT INTO variants (id, experiment_id, name, parent_variant_id, note,
					snapshot_commit, code_tree_hash, source_branch, source_commit, created_at)
				VALUES (?, ?, ?, NULLIF(?, ''), ?, ?, ?, NULLIF(?, ''), NULLIF(?, ''), ?)
				RETURNING `+variantColumns,
				domain.NewULID(), exp.ID, params.Name, params.ParentVariantID, params.Note,
				params.SnapshotCommit, params.CodeTreeHash, params.SourceBranch, params.SourceCommit, formatTime(now)))
			if err == nil {
				_, err = tx.ExecContext(ctx, `INSERT INTO variant_names (experiment_id, name, variant_id, is_current, created_at)
					VALUES (?, ?, ?, 1, ?)`, exp.ID, params.Name, variant.ID, formatTime(now))
			}
		}
		if err != nil {
			return err
		}

		rev = domain.VariantRevision{
			VariantID:      variant.ID,
			Revision:       variant.Revision,
			SnapshotCommit: variant.SnapshotCommit,
			CodeTreeHash:   variant.CodeTreeHash,
			GitRef:         domain.VariantGitRef(variant.ID, variant.Revision),
			SourceBranch:   variant.SourceBranch,
			SourceCommit:   variant.SourceCommit,
			CreatedAt:      now,
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO variant_revisions ("+revisionColumns+`)
			VALUES (?, ?, ?, ?, ?, NULLIF(?, ''), NULLIF(?, ''), ?)`,
			rev.VariantID, rev.Revision, rev.SnapshotCommit, rev.CodeTreeHash, rev.GitRef,
			rev.SourceBranch, rev.SourceCommit, formatTime(rev.CreatedAt))
		return err
	})
	if err != nil {
		return domain.Variant{}, domain.VariantRevision{}, err
	}
	return variant, rev, nil
}

func checkVariantParentCycle(ctx context.Context, tx *Tx, targetID, candidateParentID string) error {
	seen := map[string]struct{}{targetID: {}}
	curr := candidateParentID
	for curr != "" {
		if _, cycle := seen[curr]; cycle {
			return fmt.Errorf("%w: parent_variant_id creates a cycle", domain.ErrInvalidArgument)
		}
		seen[curr] = struct{}{}
		var next sql.NullString
		err := tx.QueryRowContext(ctx, "SELECT parent_variant_id FROM variants WHERE id = ?", curr).Scan(&next)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if !next.Valid {
			return nil
		}
		curr = next.String
	}
	return nil
}

// GetVariantsByIDs returns the variants that exist, keyed by ID.
func (s *Store) GetVariantsByIDs(ctx context.Context, ids []string) (map[string]domain.Variant, error) {
	return getVariantsByIDs(ctx, s.reader, ids)
}

// GetVariantsByIDs reads inside the transaction.
func (tx *Tx) GetVariantsByIDs(ctx context.Context, ids []string) (map[string]domain.Variant, error) {
	return getVariantsByIDs(ctx, tx, ids)
}

func getVariantsByIDs(ctx context.Context, q rowsQuerier, ids []string) (map[string]domain.Variant, error) {
	return getByIDs(ctx, q, scanVariant, func(v domain.Variant) string { return v.ID },
		variantsByIDsSQL, ids)
}

const variantsByIDsSQL = "SELECT " + variantColumns + " FROM variants WHERE id IN (SELECT value FROM json_each(?))"

func (s *Store) GetVariantByID(ctx context.Context, id string) (domain.Variant, error) {
	return getVariantByID(ctx, s.reader, id)
}

// GetVariantByID reads inside the transaction.
func (tx *Tx) GetVariantByID(ctx context.Context, id string) (domain.Variant, error) {
	return getVariantByID(ctx, tx, id)
}

func getVariantByID(ctx context.Context, q sqlQuerier, id string) (domain.Variant, error) {
	variant, err := scanVariant(q.QueryRowContext(ctx, "SELECT "+variantColumns+" FROM variants WHERE id = ?", id))
	return variant, mapLookupError(err, "variant", id)
}

func (s *Store) GetVariantByName(ctx context.Context, experimentID, name string) (domain.Variant, error) {
	return getVariantByName(ctx, s.reader, experimentID, name)
}

// GetVariantByName reads inside the transaction.
func (tx *Tx) GetVariantByName(ctx context.Context, experimentID, name string) (domain.Variant, error) {
	return getVariantByName(ctx, tx, experimentID, name)
}

func getVariantByName(ctx context.Context, q sqlQuerier, experimentID, name string) (domain.Variant, error) {
	variant, err := scanVariant(q.QueryRowContext(ctx, "SELECT "+variantColumns+
		" FROM variants WHERE id = (SELECT variant_id FROM variant_names WHERE experiment_id = ? AND name = ?)", experimentID, name))
	return variant, mapLookupError(err, "variant", experimentID+"/"+name)
}

func (s *Store) ListVariants(ctx context.Context, experimentID string, includeArchived bool) ([]domain.Variant, error) {
	return listVariants(ctx, s.reader, experimentID, includeArchived)
}

// ListVariants reads inside the transaction.
func (tx *Tx) ListVariants(ctx context.Context, experimentID string, includeArchived bool) ([]domain.Variant, error) {
	return listVariants(ctx, tx, experimentID, includeArchived)
}

func listVariants(ctx context.Context, q rowsQuerier, experimentID string, includeArchived bool) ([]domain.Variant, error) {
	return queryList(ctx, q, scanVariant, "SELECT "+variantColumns+`
		FROM variants WHERE experiment_id = ? AND (? OR archived_at IS NULL) ORDER BY variants.name`, experimentID, includeArchived)
}

func (s *Store) UpdateVariantNotes(ctx context.Context, id string, note, conclusion *string) (domain.Variant, error) {
	var variant domain.Variant
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		variant, err = scanVariant(tx.QueryRowContext(ctx, `
			UPDATE variants SET note = COALESCE(?, note), conclusion = COALESCE(?, conclusion)
			WHERE id = ? RETURNING `+variantColumns, note, conclusion, id))
		return mapLookupError(err, "variant", id)
	})
	if err != nil {
		return domain.Variant{}, err
	}
	return variant, nil
}

// GetVariantRevision returns the latest revision when revision is nonpositive.
func (s *Store) GetVariantRevision(ctx context.Context, variantID string, revision int) (domain.VariantRevision, error) {
	query := "SELECT " + revisionColumns + " FROM variant_revisions WHERE variant_id = ?"
	args := []any{variantID}
	key := variantID
	if revision <= 0 {
		query += " ORDER BY revision DESC LIMIT 1"
	} else {
		query += " AND revision = ?"
		args = append(args, revision)
		key = fmt.Sprintf("%s@%d", variantID, revision)
	}
	rev, err := scanRevision(s.reader.QueryRowContext(ctx, query, args...))
	return rev, mapLookupError(err, "variant revision", key)
}

func (s *Store) ListVariantRevisions(ctx context.Context, variantID string) ([]domain.VariantRevision, error) {
	return queryList(ctx, s.reader, scanRevision,
		"SELECT "+revisionColumns+" FROM variant_revisions WHERE variant_id = ? ORDER BY revision ASC", variantID)
}

func scanVariant(row rowScanner) (domain.Variant, error) {
	var variant domain.Variant
	var current, parent, note, conclusion, branch, commit, archived sql.NullString
	var created string
	if err := row.Scan(&variant.ID, &variant.ExperimentID, &variant.Name, &current, &parent, &note, &conclusion,
		&variant.SnapshotCommit, &variant.CodeTreeHash, &variant.Revision, &branch, &commit, &created, &archived); err != nil {
		return domain.Variant{}, err
	}
	variant.CurrentName, variant.ParentVariantID, variant.Note, variant.Conclusion = current.String, parent.String, note.String, conclusion.String
	variant.SourceBranch, variant.SourceCommit = branch.String, commit.String
	var err error
	variant.CreatedAt, variant.ArchivedAt, err = parseTimes(created, archived)
	return variant, err
}

func scanRevision(row rowScanner) (domain.VariantRevision, error) {
	var revision domain.VariantRevision
	var branch, commit sql.NullString
	var created string
	if err := row.Scan(&revision.VariantID, &revision.Revision, &revision.SnapshotCommit, &revision.CodeTreeHash,
		&revision.GitRef, &branch, &commit, &created); err != nil {
		return domain.VariantRevision{}, err
	}
	revision.SourceBranch, revision.SourceCommit = branch.String, commit.String
	var err error
	revision.CreatedAt, err = time.Parse(time.RFC3339Nano, created)
	if err != nil {
		return domain.VariantRevision{}, fmt.Errorf("parse variant revision created_at: %w", err)
	}
	return revision, nil
}

// ListGlobalExperimentStatus reads visible experiments and counts without
// loading variant records or plan specs. Paused plans are still unfinished.
func (s *Store) ListGlobalExperimentStatus(ctx context.Context) ([]domain.ExperimentStatusSummary, error) {
	return listGlobalExperimentStatus(ctx, s.reader)
}

// ListGlobalExperimentStatus reads inside the transaction.
func (tx *Tx) ListGlobalExperimentStatus(ctx context.Context) ([]domain.ExperimentStatusSummary, error) {
	return listGlobalExperimentStatus(ctx, tx)
}

func listGlobalExperimentStatus(ctx context.Context, q rowsQuerier) ([]domain.ExperimentStatusSummary, error) {
	return queryList(ctx, q, func(row rowScanner) (domain.ExperimentStatusSummary, error) {
		var exp domain.ExperimentStatusSummary
		err := row.Scan(&exp.ExperimentID, &exp.Name, &exp.CurrentName, &exp.Note, &exp.Conclusion, &exp.VariantCount, &exp.ActivePlans)
		return exp, err
	}, `SELECT e.id,e.name,COALESCE(NULLIF(n.name,e.name),''),COALESCE(e.note,''),COALESCE(e.conclusion,''),
 (SELECT COUNT(*) FROM variants v WHERE v.experiment_id=e.id AND v.archived_at IS NULL),
 (SELECT COUNT(*) FROM plans p WHERE p.experiment_id=e.id AND p.status IN ('active','paused'))
 FROM experiments e LEFT JOIN experiment_names n ON n.experiment_id=e.id AND n.is_current=1
 WHERE e.archived_at IS NULL ORDER BY e.name`)
}
