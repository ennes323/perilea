package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

type Store struct {
	hasV4  atomic.Bool
	writer *sql.DB
	reader *sql.DB

	weightMu       sync.Mutex
	pendingWeights map[string]int
}

func ledgerPragmas() url.Values {
	return url.Values{"_pragma": {"busy_timeout(5000)", "foreign_keys(1)", "cache_size(-32000)", "temp_store(MEMORY)"}}
}

func Open(ctx context.Context, dbPath string) (*Store, error) {
	if dbPath == "" {
		return nil, fmt.Errorf("%w: database path is required", domain.ErrInvalidArgument)
	}
	path, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, fmt.Errorf("resolve database path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create database directory: %w", err)
	}

	// SQLite derives new WAL and shared-memory permissions from the database.
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		flags := os.O_RDWR | syscall.O_NOFOLLOW
		if suffix == "" {
			flags |= os.O_CREATE
		}
		f, err := os.OpenFile(path+suffix, flags, 0600)
		if suffix != "" && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := errors.Join(f.Chmod(0600), f.Close()); err != nil {
			return nil, err
		}
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	pragmas := ledgerPragmas()
	pragmas.Add("_pragma", "journal_mode(WAL)")
	dsn.RawQuery = pragmas.Encode()

	writer, err := sql.Open(DriverName, dsn.String())
	if err != nil {
		return nil, fmt.Errorf("open writer: %w", err)
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)

	pragmas.Add("_pragma", "query_only(1)")
	dsn.RawQuery = pragmas.Encode()
	reader, err := sql.Open(DriverName, dsn.String())
	if err != nil {
		writer.Close()
		return nil, fmt.Errorf("open reader: %w", err)
	}
	reader.SetMaxOpenConns(4)
	reader.SetMaxIdleConns(4)

	s := &Store{writer: writer, reader: reader}
	if err := verifyPragmas(ctx, writer); err != nil {
		s.closePools()
		return nil, fmt.Errorf("verify writer: %w", err)
	}
	if err := s.migrate(ctx); err != nil {
		s.closePools()
		return nil, fmt.Errorf("migrate database: %w", err)
	}
	if err := verifyPragmas(ctx, reader); err != nil {
		s.closePools()
		return nil, fmt.Errorf("verify reader: %w", err)
	}
	return s, nil
}

func verifyPragmas(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	for _, pragma := range []struct{ name, want string }{
		{"journal_mode", "wal"},
		{"foreign_keys", "1"},
		{"busy_timeout", "5000"},
	} {
		var got string
		if err := conn.QueryRowContext(ctx, "PRAGMA "+pragma.name).Scan(&got); err != nil {
			return fmt.Errorf("read %s: %w", pragma.name, err)
		}
		if got != pragma.want {
			return fmt.Errorf("PRAGMA %s = %s, want %s", pragma.name, got, pragma.want)
		}
	}
	return nil
}

func (s *Store) Close() error {
	// Best effort: stale planner statistics only cost speed. The deadline keeps a write
	// that is still running from blocking Close. A closed store ignores this.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = s.writer.ExecContext(ctx, "PRAGMA optimize")
	return s.closePools()
}

func (s *Store) closePools() error {
	return errors.Join(s.reader.Close(), s.writer.Close())
}

// ReaderDB returns the query-only connection pool.
func (s *Store) ReaderDB() *sql.DB {
	return s.reader
}

// SchemaVersion returns the active ledger schema version.
func (s *Store) SchemaVersion() int {
	if s.hasV4.Load() {
		return featureVersion
	}
	return schemaVersion
}

// Backup writes a consistent standalone SQLite snapshot of the ledger to dstPath.
// dstPath must not already exist.
func (s *Store) Backup(ctx context.Context, dstPath string) error {
	if dstPath == "" {
		return fmt.Errorf("%w: backup destination path is required", domain.ErrInvalidArgument)
	}
	abs, err := filepath.Abs(dstPath)
	if err != nil {
		return fmt.Errorf("resolve backup destination: %w", err)
	}
	if _, err := os.Lstat(abs); err == nil {
		return fmt.Errorf("%w: backup destination %q already exists", domain.ErrConflict, abs)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return fmt.Errorf("create backup directory: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), ".backup-*")
	if err != nil {
		return fmt.Errorf("create temporary ledger backup: %w", err)
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary ledger backup: %w", err)
	}
	if err := s.vacuumInto(ctx, tmp.Name()); err != nil {
		return fmt.Errorf("backup ledger: %w", mapError(err))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Publish atomically without replacing a destination created during VACUUM.
	if err := os.Link(tmp.Name(), abs); err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: backup destination %q already exists", domain.ErrConflict, abs)
		}
		return fmt.Errorf("publish ledger backup: %w", err)
	}
	return nil
}

// Resolve the live ledger through the reader pool so a closed Store cannot
// silently reopen it. Release that reader before starting the long copy.
// mode=ro protects the source. query_only would also forbid writing the copy.
func (s *Store) vacuumInto(ctx context.Context, dst string) error {
	var path string
	if err := s.reader.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&path); err != nil {
		return err
	}
	pragmas := ledgerPragmas()
	pragmas.Set("mode", "ro")
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: pragmas.Encode()}
	db, err := sql.Open(DriverName, dsn.String())
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err := verifyPragmas(ctx, db); err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, "VACUUM INTO ?", dst)
	return err
}

// WriteTx runs fn with a reserved writer connection and an immediate transaction.
// The callback must finish using tx before it returns.
func (s *Store) WriteTx(ctx context.Context, fn func(*Tx) error) (err error) {
	return s.writeTx(ctx, false, fn)
}

func (s *Store) writeTx(ctx context.Context, migrating bool, fn func(*Tx) error) (err error) {
	conn, err := s.writer.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("begin write transaction: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		if _, rollbackErr := conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK"); rollbackErr != nil {
			// A connection with an uncertain transaction state must leave the pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			err = errors.Join(err, fmt.Errorf("roll back write transaction: %w", rollbackErr))
		}
	}()

	v, err := checkedVersion(ctx, conn, migrating)
	if err != nil {
		return err
	}
	tx := &Tx{conn: conn, hasV4: v == featureVersion}
	if err := fn(tx); err != nil {
		return mapError(err)
	}
	// Once SQLite starts committing, cancellation must not obscure its result.
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := conn.ExecContext(context.WithoutCancel(ctx), "COMMIT"); err != nil {
		return fmt.Errorf("commit write transaction: %w", mapError(err))
	}
	committed = true
	if tx.hasV4 {
		s.hasV4.Store(true)
	}
	return nil
}

type Tx struct {
	hasV4 bool
	conn  *sql.Conn
}

func (tx *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return tx.conn.ExecContext(ctx, query, args...)
}

func (tx *Tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return tx.conn.QueryContext(ctx, query, args...)
}

func (tx *Tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return tx.conn.QueryRowContext(ctx, query, args...)
}

// InspectBackup checks a completed, standalone VACUUM INTO image without
// opening a writer or running migrations against the copy.
func InspectBackup(ctx context.Context, path string) (int, error) {
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro&immutable=1"}
	db, err := sql.Open(DriverName, dsn.String())
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var status string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&status); err != nil {
		return 0, err
	}
	if status != "ok" {
		return 0, fmt.Errorf("backup integrity check: %s", status)
	}
	return checkedVersion(ctx, db, false)
}
