package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

// experimentColumns reads CurrentName from the name table only when it differs from the initial name.
const experimentColumns = `experiments.id, experiments.name,
	NULLIF((SELECT n.name FROM experiment_names n WHERE n.experiment_id = experiments.id AND n.is_current = 1), experiments.name),
	note, conclusion, repo_path, config_json, created_at, archived_at`

// Experiment names and IDs share the lookup namespace.
func checkExperimentIDName(ctx context.Context, tx *Tx, id, name string) error {
	var owner string
	err := tx.QueryRowContext(ctx, "SELECT id FROM experiments WHERE id = ?", name).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if owner != id {
		return fmt.Errorf("%w: experiment name %q is the ID of another experiment", domain.ErrConflict, name)
	}
	return nil
}

func (s *Store) UpsertExperiment(ctx context.Context, exp domain.Experiment) (domain.Experiment, error) {
	if exp.Name == "" || exp.RepoPath == "" {
		return domain.Experiment{}, fmt.Errorf("%w: experiment name and repository path are required", domain.ErrInvalidArgument)
	}
	for _, dataset := range exp.Config.Datasets {
		if err := validateLedgerPath("dataset", dataset.Name); err != nil {
			return domain.Experiment{}, err
		}
	}
	config, err := json.Marshal(exp.Config)
	if err != nil {
		return domain.Experiment{}, fmt.Errorf("encode experiment config: %w", err)
	}
	var saved domain.Experiment
	err = s.WriteTx(ctx, func(tx *Tx) error {
		existing, err := getExperimentByName(ctx, tx, exp.Name)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return err
		}
		if err := checkExperimentIDName(ctx, tx, existing.ID, exp.Name); err != nil {
			return err
		}
		if err == nil {
			if err := writableName("experiment", exp.Name, existing.DisplayName(), existing.ArchivedAt); err != nil {
				return err
			}
			saved, err = scanExperiment(tx.QueryRowContext(ctx, `
				UPDATE experiments SET
					repo_path = ?,
					config_json = ?,
					note = CASE WHEN ? != '' THEN ? ELSE note END,
					conclusion = CASE WHEN ? != '' THEN ? ELSE conclusion END
				WHERE id = ? RETURNING `+experimentColumns,
				exp.RepoPath, string(config), exp.Note, exp.Note, exp.Conclusion, exp.Conclusion, existing.ID))
			return err
		}
		if err := validateNewName("experiment", exp.Name); err != nil {
			return err
		}
		if exp.ID == "" {
			exp.ID = domain.NewULID()
		}
		if exp.CreatedAt.IsZero() {
			exp.CreatedAt = time.Now().UTC()
		}
		saved, err = scanExperiment(tx.QueryRowContext(ctx, `
			INSERT INTO experiments (id, name, note, conclusion, repo_path, config_json, created_at, archived_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING `+experimentColumns,
			exp.ID, exp.Name, exp.Note, exp.Conclusion, exp.RepoPath, string(config), formatTime(exp.CreatedAt), nullableTime(exp.ArchivedAt)))
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO experiment_names (name, experiment_id, is_current, created_at) VALUES (?, ?, 1, ?)",
			exp.Name, exp.ID, formatTime(exp.CreatedAt))
		return err
	})
	if err != nil {
		return domain.Experiment{}, err
	}
	return saved, nil
}

func (s *Store) GetExperimentByID(ctx context.Context, id string) (domain.Experiment, error) {
	return getExperimentByID(ctx, s.reader, id)
}

// GetExperimentsByIDs returns existing experiments once per ID, including archived ones.
func (s *Store) GetExperimentsByIDs(ctx context.Context, ids []string) (map[string]domain.Experiment, error) {
	return getByIDs(ctx, s.reader, scanExperiment, func(exp domain.Experiment) string { return exp.ID }, experimentsByIDsSQL, ids)
}

const experimentsByIDsSQL = "SELECT " + experimentColumns + " FROM experiments WHERE id IN (SELECT value FROM json_each(?))"

// GetExperimentByID reads inside the transaction.
func (tx *Tx) GetExperimentByID(ctx context.Context, id string) (domain.Experiment, error) {
	return getExperimentByID(ctx, tx, id)
}

func getExperimentByID(ctx context.Context, q sqlQuerier, id string) (domain.Experiment, error) {
	exp, err := scanExperiment(q.QueryRowContext(ctx, "SELECT "+experimentColumns+" FROM experiments WHERE id = ?", id))
	return exp, mapLookupError(err, "experiment", id)
}

func (s *Store) GetExperimentByName(ctx context.Context, name string) (domain.Experiment, error) {
	return getExperimentByName(ctx, s.reader, name)
}

// GetExperimentByName reads inside the transaction.
func (tx *Tx) GetExperimentByName(ctx context.Context, name string) (domain.Experiment, error) {
	return getExperimentByName(ctx, tx, name)
}

func getExperimentByName(ctx context.Context, q sqlQuerier, name string) (domain.Experiment, error) {
	exp, err := scanExperiment(q.QueryRowContext(ctx, "SELECT "+experimentColumns+
		" FROM experiments WHERE id = (SELECT experiment_id FROM experiment_names WHERE name = ?)", name))
	return exp, mapLookupError(err, "experiment", name)
}

func (s *Store) ListExperiments(ctx context.Context, includeArchived bool) ([]domain.Experiment, error) {
	return s.ListExperimentsLimited(ctx, includeArchived, -1)
}

func (s *Store) ListExperimentsLimited(ctx context.Context, includeArchived bool, limit int) ([]domain.Experiment, error) {
	return queryList(ctx, s.reader, scanExperiment,
		"SELECT "+experimentColumns+" FROM experiments WHERE (? OR archived_at IS NULL) ORDER BY experiments.name LIMIT ?", includeArchived, limit)
}

func scanExperiment(row rowScanner) (domain.Experiment, error) {
	var exp domain.Experiment
	var current, note, conclusion, archived sql.NullString
	var config, created string
	if err := row.Scan(&exp.ID, &exp.Name, &current, &note, &conclusion, &exp.RepoPath, &config, &created, &archived); err != nil {
		return domain.Experiment{}, err
	}
	if err := json.Unmarshal([]byte(config), &exp.Config); err != nil {
		return domain.Experiment{}, fmt.Errorf("decode config for experiment %q: %w", exp.ID, err)
	}
	exp.CurrentName, exp.Note, exp.Conclusion = current.String, note.String, conclusion.String
	var err error
	exp.CreatedAt, exp.ArchivedAt, err = parseTimes(created, archived)
	return exp, err
}
