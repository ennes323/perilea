package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

type rowScanner interface {
	Scan(...any) error
}

type rowsQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// sqlQuerier is implemented by *sql.DB and *Tx, so one read helper serves both a
// pooled read and a read inside a write transaction.
type sqlQuerier interface {
	rowsQuerier
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func queryList[T any](ctx context.Context, db rowsQuerier, scan func(rowScanner) (T, error), query string, args ...any) ([]T, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []T
	for rows.Next() {
		value, err := scan(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, rows.Err()
}

// getByIDs runs a query with one JSON array parameter and keys the rows by ID.
func getByIDs[T any](
	ctx context.Context, db rowsQuerier, scan func(rowScanner) (T, error), id func(T) string, query string, ids []string,
) (map[string]T, error) {
	rows, err := listByKeys(ctx, db, scan, query, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]T, len(rows))
	for _, row := range rows {
		byID[id(row)] = row
	}
	return byID, nil
}

// listByKeys binds keys as one JSON array, which stays within SQLite's parameter limit.
func listByKeys[T any](
	ctx context.Context, db rowsQuerier, scan func(rowScanner) (T, error), query string, keys []string,
) ([]T, error) {
	list, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	return queryList(ctx, db, scan, query, string(list))
}

// maxParameters keeps a statement within SQLite's traditional bound-parameter limit.
const maxParameters = 999

// insertRows appends "VALUES (...), ..." to prefix and inserts the items in order.
func insertRows[T any](ctx context.Context, tx *Tx, prefix string, items []T, values func(T) []any) error {
	if len(items) == 0 {
		return nil
	}
	width := len(values(items[0]))
	row := "(?" + strings.Repeat(", ?", width-1) + ")"
	for chunk := range slices.Chunk(items, maxParameters/width) {
		args := make([]any, 0, len(chunk)*width)
		for _, item := range chunk {
			args = append(args, values(item)...)
		}
		query := prefix + " VALUES " + row + strings.Repeat(", "+row, len(chunk)-1)
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			return err
		}
	}
	return nil
}

const sortableRFC3339Nano = "2006-01-02T15:04:05.000000000Z"

func formatTime(t time.Time) string {
	return t.UTC().Format(sortableRFC3339Nano)
}

func nullableString(value string) sql.NullString {
	return sql.NullString{String: value, Valid: value != ""}
}

func nullableTime(value *time.Time) sql.NullString {
	if value == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: formatTime(*value), Valid: true}
}

func parseOptionalTime(column string, value sql.NullString) (*time.Time, error) {
	if !value.Valid {
		return nil, nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, value.String)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", column, err)
	}
	return &parsed, nil
}

func parseTimes(created string, archived sql.NullString) (time.Time, *time.Time, error) {
	createdAt, err := time.Parse(time.RFC3339Nano, created)
	if err != nil {
		return time.Time{}, nil, fmt.Errorf("parse created_at: %w", err)
	}
	archivedAt, err := parseOptionalTime("archived_at", archived)
	if err != nil {
		return time.Time{}, nil, err
	}
	return createdAt, archivedAt, nil
}
