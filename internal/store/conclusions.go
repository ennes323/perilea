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
				if record.ExperimentID != params.ExperimentID || record.VariantID != params.VariantID || !sameEvidenceTarget(record, *params.Record) {
					return fmt.Errorf("%w: client_request_id %q already recorded for a different target; use a unique ID that includes the target, such as <exp>-<var>-<id>",
						domain.ErrConflict, id)
				}
				result.Record = &record
				result.Existed = true
				return nil
			}
		}

		var implicitID string
		if rec := params.Record; rec != nil {
			if id := rec.SupersedesJudgmentID; id != "" {
				_, found, err := findConclusion(ctx, tx, conclusionByIDSQL, params.ExperimentID, id)
				if err != nil {
					return err
				}
				if !found {
					return fmt.Errorf("%w: superseded judgment %q in experiment %q", domain.ErrNotFound, id, params.ExperimentID)
				}
			} else if rec.Transition != "" && rec.Transition != domain.JudgmentTransitionInitial {
				// An empty variant matches only experiment-level judgments.
				err := tx.QueryRowContext(ctx, latestTargetConclusionSQL, params.ExperimentID, params.VariantID).Scan(&implicitID)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				if implicitID == "" || implicitID == rec.ID {
					return fmt.Errorf("%w: transition %q requires an earlier judgment of the same target", domain.ErrInvalidArgument, rec.Transition)
				}
			}
		}

		if params.BeforeCommit != nil {
			if err := params.BeforeCommit(tx); err != nil {
				return err
			}
		}

		if rec := params.Record; rec != nil {
			if err := validateFrozenEvidence(*rec, exp.Name); err != nil {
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
		// BeforeCommit may have filled in the verified evidence.
		record := *params.Record
		if implicitID != "" {
			record.SupersedesJudgmentID = implicitID
		}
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

func sameEvidenceTarget(old, next domain.ConclusionRecord) bool {
	if old.EvidenceRequestDigest != "" || next.EvidenceRequestDigest != "" {
		return old.EvidenceRequestDigest == next.EvidenceRequestDigest
	}
	if len(old.MoreEvidence) == 0 && len(next.MoreEvidence) == 0 {
		return true
	}
	if old.PlanID != next.PlanID || len(old.MoreEvidence) != len(next.MoreEvidence) || old.EvidenceID != next.EvidenceID {
		return false
	}
	for i, ev := range old.MoreEvidence {
		if ev.EvidenceID != next.MoreEvidence[i].EvidenceID || !ev.Query.Equal(next.MoreEvidence[i].Query) {
			return false
		}
	}
	return true
}

func validateFrozenEvidence(rec domain.ConclusionRecord, experiment string) error {
	missingPrimary := rec.Evidence == nil || rec.EvidenceID == "" || rec.Evidence.EvidenceID != rec.EvidenceID
	if len(rec.MoreEvidence) >= domain.MaxConclusionEvidence || len(rec.MoreEvidence) > 0 && missingPrimary {
		return fmt.Errorf("%w: expected a primary comparison and at most 8 total evidences", domain.ErrInvalidArgument)
	}
	if rec.Evidence == nil {
		return nil
	}
	seen := map[string]bool{}
	for _, ev := range rec.Snapshots() {
		if len(rec.MoreEvidence) > 0 && (ev.EvidenceID == "" || seen[ev.EvidenceID] || ev.Query.Experiment != experiment) {
			return fmt.Errorf("%w: evidence must be distinct and belong to experiment %q", domain.ErrInvalidArgument, experiment)
		}
		seen[ev.EvidenceID] = true
	}
	if len(rec.MoreEvidence) == 0 {
		return nil
	}
	frozen, err := json.Marshal(struct {
		Evidence       *domain.CompareEvidence       `json:"evidence"`
		Interpretation *domain.CompareInterpretation `json:"interpretation,omitempty"`
		MoreEvidence   []domain.CompareEvidence      `json:"more_evidence,omitempty"`
	}{rec.Evidence, rec.Interpretation, rec.MoreEvidence})
	if err != nil {
		return err
	}
	if len(frozen) > domain.MaxFrozenEvidenceBytes {
		return fmt.Errorf("%w: frozen evidence exceeds 8 MiB", domain.ErrInvalidArgument)
	}
	return nil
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

// FindConclusionByClientRequestID returns the earliest match in experimentID,
// falling back to the earliest match elsewhere for cross-experiment conflict
// detection. A replay checks the experiment, variant and ordered multi-evidence target.
func (s *Store) FindConclusionByClientRequestID(ctx context.Context, experimentID, clientRequestID string) (domain.ConclusionRecord, bool, error) {
	if clientRequestID == "" {
		return domain.ConclusionRecord{}, false, nil
	}
	return findConclusion(ctx, s.reader, conclusionByRequestIDSQL, clientRequestID, experimentID)
}

// FindConclusionByEvidenceID returns the most recent record bound to the given evidence snapshot.
func (s *Store) FindConclusionByEvidenceID(ctx context.Context, experimentID, evidenceID string) (domain.ConclusionRecord, bool, error) {
	return findConclusion(ctx, s.reader, conclusionByEvidenceIDSQL, experimentID, evidenceID)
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
		" AND (COALESCE(json_extract(payload_json, '$.evidence_id'), '') = ?2" +
		" OR EXISTS (SELECT 1 FROM json_each(events.payload_json,'$.more_evidence') WHERE json_extract(value,'$.evidence_id') = ?2))" +
		" AND json_extract(payload_json, '$.evidence') IS NOT NULL ORDER BY seq DESC LIMIT 1"
	latestEvidenceConclusionSQL = selectConclusions +
		" AND json_extract(payload_json, '$.evidence') IS NOT NULL ORDER BY seq DESC LIMIT 1"
	latestTargetConclusionSQL = "SELECT COALESCE(json_extract(payload_json, '$.id'), '')" + conclusionsWhere +
		" AND COALESCE(json_extract(payload_json, '$.variant_id'), '') = ? ORDER BY seq DESC LIMIT 1"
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
