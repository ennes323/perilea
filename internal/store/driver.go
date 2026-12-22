package store

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/ennes323/perilea/internal/domain"

	"modernc.org/sqlite"
)

const DriverName = "sqlite"

// SQLite extended constraint result codes.
const (
	constraintCheck      = 19 | 1<<8
	constraintForeignKey = 19 | 3<<8
	constraintNotNull    = 19 | 5<<8
	constraintPrimaryKey = 19 | 6<<8
	constraintUnique     = 19 | 8<<8
)

func mapLookupError(err error, entity, key string) error {
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %s %q", domain.ErrNotFound, entity, key)
	}
	return err
}

func mapError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ErrNotFound
	}
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		switch sqliteErr.Code() {
		case constraintPrimaryKey, constraintUnique:
			return fmt.Errorf("%w: %w", domain.ErrConflict, err)
		case constraintCheck, constraintForeignKey, constraintNotNull:
			return fmt.Errorf("%w: %w", domain.ErrInvalidArgument, err)
		}
	}
	return err
}
