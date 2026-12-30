package store

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

type GCLocationQuery struct {
	ExperimentID   string
	OlderThan      *time.Time
	SupersededOnly bool
	SmokeOnly      bool
}

type GCLocationCandidate struct {
	Location domain.ArtifactLocation
	Artifact domain.Artifact
	Run      domain.Run
}

var gcLocationColumns = "SELECT " + qualifiedColumns("l", artifactLocationColumns) + ", " +
	qualifiedColumns("a", artifactColumns) + ", "

const gcLocationsFrom = `
	FROM artifact_locations l
	JOIN artifacts a ON a.id = l.artifact_id
	JOIN runs r ON r.id = a.run_id`

// CROSS JOIN starts from one experiment's runs instead of every live location.
const experimentGCLocationsFrom = `
	FROM runs r
	CROSS JOIN artifacts a ON a.run_id = r.id
	CROSS JOIN artifact_locations l ON l.artifact_id = a.id`

// ListGCLocationSummaries returns matching present and deleting locations in ID order.
// Run has only the fields documented by ListNodeArtifactSummaries.
func (s *Store) ListGCLocationSummaries(ctx context.Context, q GCLocationQuery) ([]GCLocationCandidate, error) {
	query, args := summaryArtifactRun.gcCandidatesQuery(q)
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) ([]GCLocationCandidate, error) {
		return queryList(ctx, tx, summaryArtifactRun.scanGCLocationCandidate, query, args...)
	})
}

func (p artifactRunProjection) gcCandidatesQuery(q GCLocationQuery) (string, []any) {
	from := gcLocationsFrom
	if q.ExperimentID != "" {
		from = experimentGCLocationsFrom
	}
	query := gcLocationColumns + p.columns + from + " WHERE l.state IN ('present', 'deleting')"
	var args []any
	if q.ExperimentID != "" {
		query += " AND r.experiment_id = ?"
		args = append(args, q.ExperimentID)
	}
	if q.OlderThan != nil {
		query += " AND COALESCE(r.ended_at, r.created_at) < ?"
		args = append(args, formatTime(*q.OlderThan))
	}
	if q.SupersededOnly {
		query += " AND r.superseded_by IS NOT NULL"
	}
	if q.SmokeOnly {
		query += " AND r.scope = 'scratch'"
	}
	return query + " ORDER BY l.id", args
}

// ListDeletingArtifactLocationSummaries returns interrupted deletes in location ID
// order, with the same Run fields as ListNodeArtifactSummaries.
func (s *Store) ListDeletingArtifactLocationSummaries(ctx context.Context) ([]GCLocationCandidate, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) ([]GCLocationCandidate, error) {
		return queryList(ctx, tx, summaryArtifactRun.scanGCLocationCandidate, summaryArtifactRun.deletingLocationsSQL())
	})
}

func (p artifactRunProjection) deletingLocationsSQL() string {
	return gcLocationColumns + p.columns + gcLocationsFrom + " WHERE l.state = 'deleting' ORDER BY l.id"
}

type WorkerLocation struct {
	RunID   string
	AbsPath string
}

const activeWorkerLocationsByNodeSQL = `
	SELECT a.run_id, l.abs_path
	FROM artifact_locations l JOIN artifacts a ON a.id = l.artifact_id
	WHERE l.location_kind = 'worker' AND l.node_id = ? AND l.state IN ('present', 'deleting')
	ORDER BY l.id`

// ListActiveWorkerLocationsByNode includes copies produced on other nodes.
// Historical paths need cleaning before the caller can test containment.
func (s *Store) ListActiveWorkerLocationsByNode(ctx context.Context, nodeID string) ([]WorkerLocation, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) ([]WorkerLocation, error) {
		return queryList(ctx, tx, func(row rowScanner) (WorkerLocation, error) {
			var loc WorkerLocation
			err := row.Scan(&loc.RunID, &loc.AbsPath)
			return loc, err
		}, activeWorkerLocationsByNodeSQL, nodeID)
	})
}

func (s *Store) HasOtherActiveLocationsAtPath(ctx context.Context, excludeLocationID string, locationKind domain.ArtifactLocationKind, nodeID, absPath string) (bool, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) (bool, error) {
		var shared bool
		err := tx.QueryRowContext(ctx, otherActiveLocationSQL,
			excludeLocationID, locationKind, nullableString(nodeID), absPath).Scan(&shared)
		return shared, err
	})
}

const otherActiveLocationSQL = `
	SELECT EXISTS (
		SELECT 1 FROM artifact_locations
		WHERE id != ? AND state IN ('present', 'deleting') AND location_kind = ?
		  AND node_id IS ? AND abs_path = ?
	)`

func (s *Store) InspectArtifactProtection(ctx context.Context, artifactID string) (protected bool, reason string, err error) {
	type protection struct {
		protected bool
		reason    string
	}
	result, err := readLedger(ctx, s, func(tx *sql.Tx, v4 bool) (protection, error) {
		p, r, err := inspectArtifactProtection(ctx, tx, artifactID, v4)
		return protection{p, r}, err
	})
	return result.protected, result.reason, err
}

// ReserveBaseWeights protects Hub blobs until a submission is persisted or abandoned.
// Register under the Hub's GC/admission lock before checking blob presence. Release
// after the run or plan commits, or on failure. Overlapping submissions share a digest.
func (s *Store) ReserveBaseWeights(hashes ...string) (release func()) {
	hashes = slices.Clone(hashes)
	s.weightMu.Lock()
	if s.pendingWeights == nil {
		s.pendingWeights = make(map[string]int)
	}
	for _, hash := range hashes {
		s.pendingWeights[hash]++
	}
	s.weightMu.Unlock()
	return sync.OnceFunc(func() {
		s.weightMu.Lock()
		defer s.weightMu.Unlock()
		for _, hash := range hashes {
			s.pendingWeights[hash]--
			if s.pendingWeights[hash] == 0 {
				delete(s.pendingWeights, hash)
			}
		}
	})
}

// ActiveRunReadsBaseWeight covers in-flight submissions, unfinished runs and
// retryable slots. Only the Hub copy of a matching blob needs protection.
func (s *Store) ActiveRunReadsBaseWeight(ctx context.Context, sha256 string) (bool, error) {
	s.weightMu.Lock()
	pending := s.pendingWeights[sha256] > 0
	s.weightMu.Unlock()
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) (bool, error) {
		if pending {
			return true, nil
		}
		var reads bool
		err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM runs r, json_each(r.base_weights_json) w
			WHERE r.status IN `+gcProtectedRunStatuses+` AND w.value = ?1
		) OR EXISTS (
			SELECT 1 FROM plans p, json_each(p.spec_json, '$.hub_inputs.BaseWeightsSHA256') w
			WHERE w.value = ?1 AND EXISTS (
				SELECT 1 FROM plan_slots down WHERE down.plan_id = p.id AND `+protectedSlotSQL+`
			)
		)`, sha256).Scan(&reads)
		return reads, err
	})
}

const protectedSlotSQL = `down.status IN ('pending', 'active', 'blocked')
	AND p.status IN ('active', 'paused', 'failed')`

// Both GC and teardown use this predicate for artifact a. GC also keeps all
// outputs of an ordering-only dependency. Teardown copies only named inputs.
func planInputSQL(includeOrdering bool) string {
	match := "sd.artifact_name = a.name"
	if includeOrdering {
		match = "(sd.artifact_name = '' OR " + match + ")"
	}
	return `EXISTS (
		SELECT 1 FROM plan_slot_deps sd
		JOIN plan_slots up ON up.id = sd.depends_on_slot_id
		JOIN plan_slots down ON down.id = sd.slot_id
		JOIN plans p ON p.id = down.plan_id
		WHERE up.current_run_id = a.run_id AND ` + protectedSlotSQL + ` AND ` + match + `
	)`
}

const gcProtectedRunStatuses = "('queued', 'blocked', 'assigned', 'preparing', 'running')"

func inspectArtifactProtection(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, artifactID string, v4 bool) (bool, string, error) {
	var reason string
	query := artifactProtectionSQL
	if v4 {
		// Most GC candidates have no external consumers. Avoid compiling the
		// three-table join on a miss. Both statements use the same snapshot.
		var referenced bool
		if err := db.QueryRowContext(ctx, externalReferenceSQL, artifactID).Scan(&referenced); err != nil {
			return false, "", err
		}
		if referenced {
			query = artifactProtectionV4SQL
		}
	}
	err := db.QueryRowContext(ctx, query, artifactID).Scan(&reason)
	return reason != "", reason, mapLookupError(err, "artifact", artifactID)
}

const externalReferenceSQL = "SELECT EXISTS(SELECT 1 FROM plan_external_inputs WHERE artifact_id=?)"
const externalInputSQL = ` OR EXISTS (
	SELECT 1 FROM plan_external_inputs pei
	CROSS JOIN plans p ON p.id = pei.plan_id
	CROSS JOIN plan_slots down ON down.plan_id = pei.plan_id AND down.step_name = pei.step_name
	WHERE pei.artifact_id = a.id AND ` + protectedSlotSQL + `)`

var artifactProtectionSQL = protectionSQL("")
var artifactProtectionV4SQL = protectionSQL(externalInputSQL)

// CROSS JOIN makes run_deps the outer loop, so each branch seeks by its dependency key.
func protectionSQL(external string) string {
	return `
		SELECT CASE
			WHEN a.pinned = 1 THEN 'pinned'
			WHEN EXISTS (SELECT 1 FROM artifacts p WHERE p.sha256 = a.sha256 AND p.pinned = 1)
				THEN 'shared_sha_pinned'
			WHEN owner.status IN ` + gcProtectedRunStatuses + ` THEN 'active_run_owner'
			WHEN EXISTS (
				SELECT 1 FROM run_deps d CROSS JOIN runs r ON r.id = d.run_id
				WHERE d.depends_on_run_id = a.run_id AND d.artifact_name IN ('', a.name)
				AND r.status IN ` + gcProtectedRunStatuses + `
			) OR EXISTS (
				SELECT 1 FROM run_deps d CROSS JOIN runs r ON r.id = d.run_id
				WHERE d.artifact_sha256 = a.sha256 AND d.artifact_sha256 != ''
				AND r.status IN ` + gcProtectedRunStatuses + `
			) THEN 'active_run_dependency'
			WHEN ` + planInputSQL(true) + external + ` THEN 'active_plan_downstream'
			ELSE ''
		END
		FROM artifacts a JOIN runs owner ON owner.id = a.run_id
		WHERE a.id = ?`
}

func (s *Store) BeginArtifactLocationDelete(ctx context.Context, locID string) (loc domain.ArtifactLocation, protected bool, reason string, err error) {
	err = s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		loc, err = scanArtifactLocation(tx.QueryRowContext(ctx,
			"SELECT "+artifactLocationColumns+" FROM artifact_locations WHERE id = ?", locID))
		if err != nil || loc.State == domain.ArtifactLocationStateDeleted || loc.State == domain.ArtifactLocationStateDeleting {
			return mapLookupError(err, "artifact location", locID)
		}
		protected, reason, err = inspectArtifactProtection(ctx, tx, loc.ArtifactID, tx.hasV4)
		if err != nil || protected {
			return err
		}
		loc, err = scanArtifactLocation(tx.QueryRowContext(ctx, `
			UPDATE artifact_locations SET state = 'deleting', updated_at = ? WHERE id = ?
			RETURNING `+artifactLocationColumns, formatTime(time.Now()), locID))
		return err
	})
	if err != nil {
		return domain.ArtifactLocation{}, false, "", err
	}
	return loc, protected, reason, nil
}

func (s *Store) FinishArtifactLocationDelete(ctx context.Context, locID string) (domain.ArtifactLocation, error) {
	var loc domain.ArtifactLocation
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		loc, err = scanArtifactLocation(tx.QueryRowContext(ctx,
			"SELECT "+artifactLocationColumns+" FROM artifact_locations WHERE id = ?", locID))
		if err != nil || loc.State == domain.ArtifactLocationStateDeleted {
			return mapLookupError(err, "artifact location", locID)
		}
		if loc.State == domain.ArtifactLocationStatePresent {
			return fmt.Errorf("%w: artifact location %s is present", domain.ErrConflict, locID)
		}
		loc, err = scanArtifactLocation(tx.QueryRowContext(ctx, `
			UPDATE artifact_locations SET state = 'deleted', updated_at = ? WHERE id = ?
			RETURNING `+artifactLocationColumns, formatTime(time.Now()), locID))
		return err
	})
	if err != nil {
		return domain.ArtifactLocation{}, err
	}
	return loc, nil
}

func qualifiedColumns(alias, columns string) string {
	return alias + "." + strings.Join(strings.Fields(columns), " "+alias+".")
}

type scanFunc func(...any) error

func (f scanFunc) Scan(dest ...any) error { return f(dest...) }

func (p artifactRunProjection) scanGCLocationCandidate(row rowScanner) (GCLocationCandidate, error) {
	// Collect the existing scanners' destinations before scanning the joined row once.
	var candidate GCLocationCandidate
	location, err := scanArtifactLocation(scanFunc(func(locationDest ...any) error {
		var err error
		candidate.Artifact, err = scanArtifact(scanFunc(func(artifactDest ...any) error {
			var err error
			candidate.Run, err = p.scan(scanFunc(func(runDest ...any) error {
				return row.Scan(append(append(locationDest, artifactDest...), runDest...)...)
			}))
			return err
		}))
		return err
	}))
	candidate.Location = location
	return candidate, err
}
