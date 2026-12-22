package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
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
	qualifiedColumns("a", artifactColumns) + ", " + qualifiedColumns("r", runColumns)

var selectGCLocations = gcLocationColumns + `
	FROM artifact_locations l
	JOIN artifacts a ON a.id = l.artifact_id
	JOIN runs r ON r.id = a.run_id`

// CROSS JOIN starts from one experiment's runs instead of every live location.
var selectExperimentGCLocations = gcLocationColumns + `
	FROM runs r
	CROSS JOIN artifacts a ON a.run_id = r.id
	CROSS JOIN artifact_locations l ON l.artifact_id = a.id`

func (s *Store) ListGCLocationCandidates(ctx context.Context, q GCLocationQuery) ([]GCLocationCandidate, error) {
	query, args := gcCandidatesQuery(q)
	return queryList(ctx, s.reader, scanGCLocationCandidate, query, args...)
}

func gcCandidatesQuery(q GCLocationQuery) (string, []any) {
	from := selectGCLocations
	if q.ExperimentID != "" {
		from = selectExperimentGCLocations
	}
	query := from + " WHERE l.state IN ('present', 'deleting')"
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

func (s *Store) ListDeletingArtifactLocations(ctx context.Context) ([]GCLocationCandidate, error) {
	return queryList(ctx, s.reader, scanGCLocationCandidate, deletingLocationsSQL())
}

func deletingLocationsSQL() string {
	return selectGCLocations + " WHERE l.state = 'deleting' ORDER BY l.id"
}

func (s *Store) HasOtherActiveLocationsAtPath(ctx context.Context, excludeLocationID string, locationKind domain.ArtifactLocationKind, nodeID, absPath string) (bool, error) {
	var shared bool
	err := s.reader.QueryRowContext(ctx, otherActiveLocationSQL,
		excludeLocationID, locationKind, nullableString(nodeID), absPath).Scan(&shared)
	return shared, err
}

const otherActiveLocationSQL = `
	SELECT EXISTS (
		SELECT 1 FROM artifact_locations
		WHERE id != ? AND state IN ('present', 'deleting') AND location_kind = ?
		  AND node_id IS ? AND abs_path = ?
	)`

func (s *Store) InspectArtifactProtection(ctx context.Context, artifactID string) (protected bool, reason string, err error) {
	return inspectArtifactProtection(ctx, s.reader, artifactID)
}

// ActiveRunReadsBaseWeight reports whether an unfinished run reads the blob as a base weight.
// It walks the runs, so call it only for Hub copies.
func (s *Store) ActiveRunReadsBaseWeight(ctx context.Context, sha256 string) (bool, error) {
	var reads bool
	err := s.reader.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM runs r, json_each(r.base_weights_json) w
			WHERE r.status IN `+gcProtectedRunStatuses+` AND w.value = ?
		)`, sha256).Scan(&reads)
	return reads, err
}

const gcProtectedRunStatuses = "('queued', 'blocked', 'assigned', 'preparing', 'running')"

func inspectArtifactProtection(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, artifactID string) (bool, string, error) {
	var reason string
	err := db.QueryRowContext(ctx, artifactProtectionSQL, artifactID).Scan(&reason)
	return reason != "", reason, mapLookupError(err, "artifact", artifactID)
}

// CROSS JOIN makes run_deps the outer loop, so each branch seeks by its dependency key
// and does not walk every unfinished run.
const artifactProtectionSQL = `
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
			WHEN EXISTS (
				SELECT 1 FROM plan_slot_deps sd
				JOIN plan_slots up ON up.id = sd.depends_on_slot_id
				JOIN plan_slots down ON down.id = sd.slot_id
				JOIN plans p ON p.id = down.plan_id
				WHERE up.current_run_id = a.run_id AND down.status IN ('pending', 'active', 'blocked')
				AND p.status IN ('active', 'paused', 'failed') AND (sd.artifact_name = '' OR sd.artifact_name = a.name)
			) THEN 'active_plan_downstream'
			ELSE ''
		END
		FROM artifacts a JOIN runs owner ON owner.id = a.run_id
		WHERE a.id = ?`

func (s *Store) BeginArtifactLocationDelete(ctx context.Context, locID string) (loc domain.ArtifactLocation, protected bool, reason string, err error) {
	err = s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		loc, err = scanArtifactLocation(tx.QueryRowContext(ctx,
			"SELECT "+artifactLocationColumns+" FROM artifact_locations WHERE id = ?", locID))
		if err != nil || loc.State == domain.ArtifactLocationStateDeleted || loc.State == domain.ArtifactLocationStateDeleting {
			return mapLookupError(err, "artifact location", locID)
		}
		protected, reason, err = inspectArtifactProtection(ctx, tx, loc.ArtifactID)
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

func scanGCLocationCandidate(row rowScanner) (GCLocationCandidate, error) {
	// Collect the existing scanners' destinations before scanning the joined row once.
	var candidate GCLocationCandidate
	location, err := scanArtifactLocation(scanFunc(func(locationDest ...any) error {
		var err error
		candidate.Artifact, err = scanArtifact(scanFunc(func(artifactDest ...any) error {
			var err error
			candidate.Run, err = scanRun(scanFunc(func(runDest ...any) error {
				return row.Scan(append(append(locationDest, artifactDest...), runDest...)...)
			}))
			return err
		}))
		return err
	}))
	candidate.Location = location
	return candidate, err
}
