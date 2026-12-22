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

type RecordConclusionParams struct {
	ExperimentID string
	// Empty targets the experiment; otherwise the variant must belong to ExperimentID.
	VariantID string
	// Nil preserves the existing value. An empty string clears it.
	Note       *string
	Conclusion *string
	// When non-nil, appended as a conclusion_recorded event in the same transaction.
	Record *domain.ConclusionRecord
	// Artifacts that Record adopts. They are pinned and listed on the record in the same transaction.
	PinArtifacts []domain.ArtifactRef
	// Reports whether a file of the given size is at a path on the Hub machine. Required with PinArtifacts.
	HasFile func(path string, size int64) bool
	// Runs inside the write transaction before any row changes; an error aborts the transaction.
	BeforeCommit func(tx *Tx) error
}

type RecordConclusionResult struct {
	Experiment domain.Experiment
	Variant    *domain.Variant
	Record     *domain.ConclusionRecord
	// True when Record.ClientRequestID matched an already recorded conclusion and nothing changed.
	Existed bool
}

func (s *Store) RecordConclusion(ctx context.Context, params RecordConclusionParams) (RecordConclusionResult, error) {
	if params.ExperimentID == "" {
		return RecordConclusionResult{}, fmt.Errorf("%w: experiment ID is required", domain.ErrInvalidArgument)
	}
	if len(params.PinArtifacts) > 0 && (params.Record == nil || params.HasFile == nil) {
		return RecordConclusionResult{}, fmt.Errorf("%w: PinArtifacts requires both Record and HasFile", domain.ErrInvalidArgument)
	}
	if rec := params.Record; rec != nil {
		if rec.Transition != "" && !rec.Transition.Valid() {
			return RecordConclusionResult{}, fmt.Errorf("%w: judgment transition %q", domain.ErrInvalidArgument, rec.Transition)
		}
		if rec.SupersedesJudgmentID != "" && rec.SupersedesJudgmentID == rec.ID {
			return RecordConclusionResult{}, fmt.Errorf("%w: judgment %q cannot supersede itself", domain.ErrInvalidArgument, rec.ID)
		}
	}
	var result RecordConclusionResult
	err := s.WriteTx(ctx, func(tx *Tx) error {
		result = RecordConclusionResult{}
		exp, err := scanExperiment(tx.QueryRowContext(ctx,
			"SELECT "+experimentColumns+" FROM experiments WHERE id = ?", params.ExperimentID))
		if err != nil {
			return mapLookupError(err, "experiment", params.ExperimentID)
		}
		result.Experiment = exp
		if params.VariantID != "" {
			variant, err := scanVariant(tx.QueryRowContext(ctx,
				"SELECT "+variantColumns+" FROM variants WHERE id = ?", params.VariantID))
			if err != nil {
				return mapLookupError(err, "variant", params.VariantID)
			}
			if variant.ExperimentID != params.ExperimentID {
				return fmt.Errorf("%w: variant %q in experiment %q", domain.ErrNotFound, params.VariantID, params.ExperimentID)
			}
			result.Variant = &variant
		}

		if params.Record != nil && params.Record.ClientRequestID != "" {
			id := params.Record.ClientRequestID
			record, found, err := findConclusion(ctx, tx, conclusionByRequestIDSQL, id, params.ExperimentID)
			if err != nil {
				return err
			}
			if found {
				if record.ExperimentID != params.ExperimentID || record.VariantID != params.VariantID {
					return fmt.Errorf("%w: client_request_id %q already recorded for a different target; use a unique ID that includes the target, such as <exp>-<var>-<id>",
						domain.ErrConflict, id)
				}
				result.Record = &record
				result.Existed = true
				return nil
			}
		}

		if params.Record != nil && params.Record.SupersedesJudgmentID != "" {
			id := params.Record.SupersedesJudgmentID
			_, found, err := findConclusion(ctx, tx, conclusionByIDSQL, params.ExperimentID, id)
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("%w: superseded judgment %q in experiment %q", domain.ErrNotFound, id, params.ExperimentID)
			}
		}

		if params.BeforeCommit != nil {
			if err := params.BeforeCommit(tx); err != nil {
				return err
			}
		}

		if result.Variant == nil {
			result.Experiment, err = scanExperiment(tx.QueryRowContext(ctx, `
				UPDATE experiments SET note = COALESCE(?, note), conclusion = COALESCE(?, conclusion)
				WHERE id = ? RETURNING `+experimentColumns, params.Note, params.Conclusion, params.ExperimentID))
			if err != nil {
				return mapLookupError(err, "experiment", params.ExperimentID)
			}
		} else {
			variant, err := scanVariant(tx.QueryRowContext(ctx, `
				UPDATE variants SET note = COALESCE(?, note), conclusion = COALESCE(?, conclusion)
				WHERE id = ? RETURNING `+variantColumns, params.Note, params.Conclusion, params.VariantID))
			if err != nil {
				return mapLookupError(err, "variant", params.VariantID)
			}
			result.Variant = &variant
		}

		if params.Record == nil {
			return nil
		}
		record := *params.Record
		for _, ref := range params.PinArtifacts {
			pinned, err := pinJudgedArtifact(ctx, tx, params.ExperimentID, ref, params.HasFile)
			if err != nil {
				return err
			}
			record.PinnedArtifacts = append(record.PinnedArtifacts, pinned)
		}
		if record.ID == "" {
			record.ID = domain.NewULID()
		}
		if record.RecordedAt.IsZero() {
			record.RecordedAt = time.Now().UTC()
		}
		record.EventSeq = 0
		record.ExperimentID, record.ExperimentName = exp.ID, exp.Name
		record.VariantID, record.VariantName = "", ""
		if result.Variant != nil {
			record.VariantID, record.VariantName = result.Variant.ID, result.Variant.Name
		}
		switch {
		case record.EvidenceStatus == "" && (record.Evidence != nil || record.EvidenceID != ""):
			record.EvidenceStatus = domain.EvidenceStatusRecorded
		case record.EvidenceStatus == "":
			record.EvidenceStatus = domain.EvidenceStatusUnrecorded
		case !record.EvidenceStatus.Valid():
			return fmt.Errorf("%w: evidence status %q", domain.ErrInvalidArgument, record.EvidenceStatus)
		}
		if record.EvidenceStatus == domain.EvidenceStatusRecorded && record.EvidenceID == "" {
			return fmt.Errorf("%w: recorded evidence requires an evidence ID", domain.ErrInvalidArgument)
		}

		ev := domain.Event{TS: record.RecordedAt, ExperimentID: exp.ID, Type: domain.EventTypeConclusionRecorded}
		planRef := record.PlanID
		if planRef == "" && record.Evidence != nil {
			planRef = record.Evidence.Query.PlanID
		}
		if planRef != "" {
			// A record may name a plan that no longer exists or never did; keep the FK column empty then.
			var planID string
			err := tx.QueryRowContext(ctx, "SELECT id FROM plans WHERE id = ?", planRef).Scan(&planID)
			if err == nil {
				ev.PlanID = planID
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		ev.Payload, err = json.Marshal(record)
		if err != nil {
			return fmt.Errorf("encode conclusion record: %w", err)
		}
		saved, err := appendEvent(ctx, tx, ev)
		if err != nil {
			return err
		}
		record.EventSeq = saved.Seq
		result.Record = &record
		return nil
	})
	if err != nil {
		return RecordConclusionResult{}, err
	}
	return result, nil
}

// ListConclusions returns conclusion records in ledger order. An empty variantID returns every
// record of the experiment, both experiment-level and variant-level.
func (s *Store) ListConclusions(ctx context.Context, experimentID, variantID string) ([]domain.ConclusionRecord, error) {
	if variantID == "" {
		return listConclusions(ctx, s.reader, experimentID)
	}
	return queryList(ctx, s.reader, scanConclusion, variantConclusionsSQL, experimentID, variantID)
}

// FindConclusionByID returns the recorded conclusion with the given judgment ID in the experiment.
func (s *Store) FindConclusionByID(ctx context.Context, experimentID, conclusionID string) (domain.ConclusionRecord, bool, error) {
	return findConclusion(ctx, s.reader, conclusionByIDSQL, experimentID, conclusionID)
}

// FindConclusionByEvidenceID returns the most recent record bound to the given evidence snapshot.
func (s *Store) FindConclusionByEvidenceID(ctx context.Context, experimentID, evidenceID string) (domain.ConclusionRecord, bool, error) {
	return findConclusion(ctx, s.reader, conclusionByEvidenceIDSQL, experimentID, evidenceID)
}

// GetLatestConclusionID returns the judgment ID of the most recent record, or "" when there is
// none. As in ListConclusions, an empty variantID covers every record of the experiment.
func (s *Store) GetLatestConclusionID(ctx context.Context, experimentID, variantID string) (string, error) {
	var id string
	err := s.reader.QueryRowContext(ctx, latestConclusionIDSQL, experimentID, variantID, variantID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return id, err
}

// GetLatestEvidenceConclusion returns the most recent record that carries an evidence snapshot,
// or nil when there is none.
func (s *Store) GetLatestEvidenceConclusion(ctx context.Context, experimentID string) (*domain.ConclusionRecord, error) {
	record, found, err := findConclusion(ctx, s.reader, latestEvidenceConclusionSQL, experimentID)
	if err != nil || !found {
		return nil, err
	}
	return &record, nil
}

// The type is a literal so that SQLite can use the partial idx_events_conclusions index.
const (
	conclusionsWhere      = " FROM events WHERE experiment_id = ? AND type = 'conclusion_recorded'"
	selectConclusions     = "SELECT " + eventColumns + conclusionsWhere
	allConclusionsSQL     = selectConclusions + " ORDER BY seq ASC"
	variantConclusionsSQL = selectConclusions +
		" AND json_extract(payload_json, '$.variant_id') = ? ORDER BY seq ASC"
	conclusionByIDSQL = selectConclusions +
		" AND json_extract(payload_json, '$.id') = ? ORDER BY seq DESC LIMIT 1"
	// Older ledgers allowed the same request ID in different experiments. Keep their replays valid.
	conclusionByRequestIDSQL = "SELECT " + eventColumns + " FROM events WHERE type = 'conclusion_recorded'" +
		" AND json_extract(payload_json, '$.client_request_id') = ? ORDER BY experiment_id = ? DESC, seq ASC LIMIT 1"
	conclusionByEvidenceIDSQL = selectConclusions +
		" AND COALESCE(json_extract(payload_json, '$.evidence_id'), '') = ?" +
		" AND json_extract(payload_json, '$.evidence') IS NOT NULL ORDER BY seq DESC LIMIT 1"
	latestEvidenceConclusionSQL = selectConclusions +
		" AND json_extract(payload_json, '$.evidence') IS NOT NULL ORDER BY seq DESC LIMIT 1"
	latestConclusionIDSQL = "SELECT COALESCE(json_extract(payload_json, '$.id'), '')" + conclusionsWhere +
		" AND (? = '' OR json_extract(payload_json, '$.variant_id') = ?) ORDER BY seq DESC LIMIT 1"
)

func listConclusions(ctx context.Context, db rowsQuerier, experimentID string) ([]domain.ConclusionRecord, error) {
	return queryList(ctx, db, scanConclusion, allConclusionsSQL, experimentID)
}

func findConclusion(ctx context.Context, db rowsQuerier, query string, args ...any) (domain.ConclusionRecord, bool, error) {
	records, err := queryList(ctx, db, scanConclusion, query, args...)
	if err != nil || len(records) == 0 {
		return domain.ConclusionRecord{}, false, err
	}
	return records[0], true, nil
}

func scanConclusion(row rowScanner) (domain.ConclusionRecord, error) {
	ev, err := scanEvent(row)
	if err != nil {
		return domain.ConclusionRecord{}, err
	}
	var rec domain.ConclusionRecord
	if err := domain.UnmarshalJSONNumbers(ev.Payload, &rec); err != nil {
		return domain.ConclusionRecord{}, fmt.Errorf("decode conclusion event %d: %w", ev.Seq, err)
	}
	rec.EventSeq = ev.Seq
	return rec, nil
}
