package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

const eventColumns = "seq, ts, experiment_id, plan_id, run_id, type, payload_json"

func (s *Store) AppendEvent(ctx context.Context, ev domain.Event) (domain.Event, error) {
	ev, err := prepareEvent(ev)
	if err != nil {
		return domain.Event{}, err
	}
	var saved domain.Event
	err = s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = appendEvent(ctx, tx, ev)
		return err
	})
	if err != nil {
		return domain.Event{}, err
	}
	return saved, nil
}

func prepareEvent(ev domain.Event) (domain.Event, error) {
	if ev.Type == "" {
		return domain.Event{}, fmt.Errorf("%w: event type is required", domain.ErrInvalidArgument)
	}
	if ev.TS.IsZero() {
		ev.TS = time.Now().UTC()
	}
	if len(ev.Payload) == 0 {
		ev.Payload = json.RawMessage("{}")
	}
	return ev, nil
}

func prepareTransitionEvent(ev domain.Event, expected string) (domain.Event, error) {
	if ev.Type != expected || (len(ev.Payload) != 0 && !json.Valid(ev.Payload)) {
		return domain.Event{}, fmt.Errorf("%w: expected a %s event with a valid JSON payload", domain.ErrInvalidArgument, expected)
	}
	return prepareEvent(ev)
}

func appendEvent(ctx context.Context, tx *Tx, ev domain.Event) (domain.Event, error) {
	err := tx.QueryRowContext(ctx, `
		INSERT INTO events (ts, experiment_id, plan_id, run_id, type, payload_json)
		VALUES (?, ?, ?, ?, ?, ?) RETURNING seq`,
		formatTime(ev.TS), nullableString(ev.ExperimentID), nullableString(ev.PlanID), nullableString(ev.RunID),
		ev.Type, string(ev.Payload)).Scan(&ev.Seq)
	if err != nil {
		return domain.Event{}, err
	}
	// Match what a later read returns: UTC without a monotonic reading, and an unshared payload.
	ev.TS = ev.TS.UTC().Round(0)
	ev.Payload = slices.Clone(ev.Payload)
	return ev, nil
}

func (s *Store) ListEvents(ctx context.Context, afterSeq int64, limit int) ([]domain.Event, error) {
	return s.ListEventsFiltered(ctx, EventFilter{AfterSeq: afterSeq, Limit: limit})
}

type EventFilter struct {
	AfterSeq     int64
	PlanID       string
	RunID        string
	ExperimentID string
	Limit        int
}

func (s *Store) ListEventsFiltered(ctx context.Context, filter EventFilter) ([]domain.Event, error) {
	query, args := eventsFilteredQuery(filter)
	return queryList(ctx, s.reader, scanEvent, query, args...)
}

func eventsFilteredQuery(filter EventFilter) (string, []any) {
	query := "SELECT " + eventColumns + " FROM events WHERE seq > ?"
	args := []any{filter.AfterSeq}
	if filter.PlanID != "" {
		query += " AND plan_id = ?"
		args = append(args, filter.PlanID)
	}
	if filter.RunID != "" {
		query += " AND run_id = ?"
		args = append(args, filter.RunID)
	}
	if filter.ExperimentID != "" {
		query += " AND experiment_id = ?"
		args = append(args, filter.ExperimentID)
	}
	if filter.Limit <= 0 {
		filter.Limit = -1
	}
	return query + " ORDER BY seq ASC LIMIT ?", append(args, filter.Limit)
}

func scanEvent(row rowScanner) (domain.Event, error) {
	var ev domain.Event
	var ts string
	var experimentID, planID, runID sql.NullString
	if err := row.Scan(&ev.Seq, &ts, &experimentID, &planID, &runID, &ev.Type, (*[]byte)(&ev.Payload)); err != nil {
		return domain.Event{}, err
	}
	ev.ExperimentID, ev.PlanID, ev.RunID = experimentID.String, planID.String, runID.String
	var err error
	ev.TS, err = time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return domain.Event{}, fmt.Errorf("parse event timestamp: %w", err)
	}
	return ev, nil
}
