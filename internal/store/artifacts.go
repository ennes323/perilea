package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

const artifactColumns = "id, run_id, name, sha256, size_bytes, pinned, created_at"
const artifactLocationColumns = "id, artifact_id, location_kind, node_id, abs_path, state, updated_at"

func (s *Store) UpsertArtifact(ctx context.Context, art domain.Artifact) (domain.Artifact, error) {
	if err := validateArtifactMetadata(art); err != nil {
		return domain.Artifact{}, err
	}
	if err := validateLedgerPath("artifact", art.Name); err != nil {
		return domain.Artifact{}, err
	}

	var saved domain.Artifact
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = upsertArtifact(ctx, tx, art)
		return err
	})
	if err != nil {
		return domain.Artifact{}, err
	}
	return saved, nil
}

func validateArtifactMetadata(art domain.Artifact) error {
	if art.RunID == "" || art.Name == "" || art.SHA256 == "" || art.SizeBytes < 0 {
		return fmt.Errorf("%w: artifact run, name, hash, and nonnegative size are required", domain.ErrInvalidArgument)
	}
	return nil
}

func upsertArtifact(ctx context.Context, tx *Tx, art domain.Artifact) (domain.Artifact, error) {
	saved, err := scanArtifact(tx.QueryRowContext(ctx,
		"SELECT "+artifactColumns+" FROM artifacts WHERE run_id = ? AND name = ?", art.RunID, art.Name))
	if err == nil {
		if saved.SHA256 != art.SHA256 || saved.SizeBytes != art.SizeBytes {
			return domain.Artifact{}, fmt.Errorf("%w: artifact %q for run %s has different content metadata",
				domain.ErrConflict, art.Name, art.RunID)
		}
		return saved, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.Artifact{}, err
	}
	if art.ID == "" {
		art.ID = domain.NewULID()
	}
	if art.CreatedAt.IsZero() {
		art.CreatedAt = time.Now().UTC()
	}
	return scanArtifact(tx.QueryRowContext(ctx, `
		INSERT INTO artifacts (`+artifactColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING `+artifactColumns,
		art.ID, art.RunID, art.Name, art.SHA256, art.SizeBytes, art.Pinned, formatTime(art.CreatedAt)))
}

func (s *Store) GetArtifactByRunAndName(ctx context.Context, runID, name string) (domain.Artifact, error) {
	art, err := scanArtifact(s.reader.QueryRowContext(ctx,
		"SELECT "+artifactColumns+" FROM artifacts WHERE run_id = ? AND name = ?", runID, name))
	return art, mapLookupError(err, "artifact", runID+"/"+name)
}

func (s *Store) SetArtifactPinned(ctx context.Context, artifactID string, pinned bool) (domain.Artifact, error) {
	var saved domain.Artifact
	err := s.WriteTx(ctx, func(tx *Tx) error {
		if pinned {
			total, present, err := countPinLocations(ctx, tx, artifactID)
			if err != nil {
				return err
			}
			if total > 0 && present == 0 {
				return fmt.Errorf("%w: artifact %s has no present locations", domain.ErrConflict, artifactID)
			}
		}
		var err error
		saved, err = scanArtifact(tx.QueryRowContext(ctx,
			"UPDATE artifacts SET pinned = ? WHERE id = ? RETURNING "+artifactColumns, pinned, artifactID))
		return mapLookupError(err, "artifact", artifactID)
	})
	if err != nil {
		return domain.Artifact{}, err
	}
	return saved, nil
}

// countPinLocations counts the locations of an artifact that a pin would protect.
// It fails with a conflict while a location is being deleted.
func countPinLocations(ctx context.Context, tx *Tx, artifactID string) (total, present int, err error) {
	var deleting int
	err = tx.QueryRowContext(ctx, `
		SELECT COUNT(*),
			COALESCE(SUM(CASE WHEN state = 'present' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN state = 'deleting' THEN 1 ELSE 0 END), 0)
		FROM artifact_locations WHERE artifact_id = ?`, artifactID).
		Scan(&total, &present, &deleting)
	if err == nil && deleting > 0 {
		err = fmt.Errorf("%w: artifact %s is currently being deleted", domain.ErrConflict, artifactID)
	}
	return total, present, err
}

// pinJudgedArtifact pins an artifact that a judgment of the experiment adopts.
// The artifact must have a file on the Hub or a local node, because a remote node can go away.
func pinJudgedArtifact(ctx context.Context, tx *Tx, experimentID string, ref domain.ArtifactRef, hasFile func(string, int64) bool) (domain.PinnedArtifact, error) {
	var id, sha, owner string
	var rehearsal bool
	var size int64
	target := ref.RunID + ":" + ref.Name
	err := tx.QueryRowContext(ctx, `
		SELECT a.id, a.sha256, a.size_bytes, r.experiment_id, (r.scope='scratch' AND r.created_by_plan_id IS NOT NULL) FROM artifacts a JOIN runs r ON r.id = a.run_id
		WHERE a.run_id = ? AND a.name = ?`, ref.RunID, ref.Name).Scan(&id, &sha, &size, &owner, &rehearsal)
	if err != nil {
		return domain.PinnedArtifact{}, mapLookupError(err, "artifact", target)
	}
	if rehearsal {
		return domain.PinnedArtifact{}, fmt.Errorf("%w: cannot adopt a scratch DAG artifact", domain.ErrPrecondition)
	}
	if owner != experimentID {
		return domain.PinnedArtifact{}, fmt.Errorf("%w: run %s of artifact %s does not belong to the experiment of the judgment",
			domain.ErrInvalidArgument, ref.RunID, target)
	}
	if _, _, err := countPinLocations(ctx, tx, id); err != nil {
		return domain.PinnedArtifact{}, err
	}
	paths, err := queryList(ctx, tx, func(row rowScanner) (path string, err error) {
		err = row.Scan(&path)
		return path, err
	}, `SELECT l.abs_path FROM artifact_locations l LEFT JOIN nodes n ON n.id = l.node_id
		WHERE l.artifact_id = ? AND l.state = 'present' AND (l.location_kind = 'hub' OR n.mode = 'local')`, id)
	if err != nil {
		return domain.PinnedArtifact{}, err
	}
	// The node of a location can have moved to another machine, so the ledger alone does not prove the file.
	if !slices.ContainsFunc(paths, func(path string) bool { return hasFile(path, size) }) {
		return domain.PinnedArtifact{}, fmt.Errorf("%w: artifact %s has no copy on the Hub or a local node; run `perilea artifact pull %s` first",
			domain.ErrPrecondition, target, target)
	}
	_, err = tx.ExecContext(ctx, "UPDATE artifacts SET pinned = 1 WHERE id = ?", id)
	return domain.PinnedArtifact{ArtifactRef: ref, SHA256: sha}, err
}

func (s *Store) ListArtifactsByRun(ctx context.Context, runID string) ([]domain.Artifact, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) ([]domain.Artifact, error) {
		return queryList(ctx, tx, scanArtifact,
			"SELECT "+artifactColumns+" FROM artifacts WHERE run_id = ? ORDER BY name", runID)
	})
}

// ListArtifactsByRunIDs groups artifacts by run, in name order within each run.
func (s *Store) ListArtifactsByRunIDs(ctx context.Context, ids []string) (map[string][]domain.Artifact, error) {
	rows, err := listByKeys(ctx, s.reader, scanArtifact, artifactsByRunIDsSQL, ids)
	if err != nil {
		return nil, err
	}
	byRun := make(map[string][]domain.Artifact)
	for _, a := range rows {
		byRun[a.RunID] = append(byRun[a.RunID], a)
	}
	return byRun, nil
}

// ListArtifactLocationsByArtifactIDs includes all states in location ID order per artifact.
func (s *Store) ListArtifactLocationsByArtifactIDs(ctx context.Context, ids []string) (map[string][]domain.ArtifactLocation, error) {
	rows, err := listByKeys(ctx, s.reader, scanArtifactLocation, locationsByArtifactIDsSQL, ids)
	if err != nil {
		return nil, err
	}
	return groupArtifactLocations(rows), nil
}

const artifactsByRunIDsSQL = "SELECT " + artifactColumns +
	" FROM artifacts WHERE run_id IN (SELECT value FROM json_each(?)) ORDER BY run_id, name"

const locationsByArtifactIDsSQL = "SELECT " + artifactLocationColumns +
	" FROM artifact_locations WHERE artifact_id IN (SELECT value FROM json_each(?)) ORDER BY artifact_id, id"

// Keep each joined run projection paired with its scanner. The summary is
// shared by GC and node inspection, which repeat the run for every artifact.
type artifactRunProjection struct {
	columns string
	scan    func(rowScanner) (domain.Run, error)
}

var summaryArtifactRun = artifactRunProjection{
	`r.id, r.experiment_id, r.variant_id, r.created_by_plan_id, r.scope, r.step_name,
 r.node_id, r.status, r.superseded_by, r.created_at, r.ended_at`,
	scanArtifactRunSummary,
}

func scanArtifactRunSummary(row rowScanner) (domain.Run, error) {
	var r domain.Run
	var variant, plan, node, superseded, ended sql.NullString
	var created string
	if err := row.Scan(&r.ID, &r.ExperimentID, &variant, &plan, &r.Scope, &r.StepName,
		&node, &r.Status, &superseded, &created, &ended); err != nil {
		return domain.Run{}, err
	}
	r.VariantID, r.CreatedByPlanID, r.NodeID, r.SupersededBy = variant.String, plan.String, node.String, superseded.String
	var err error
	r.CreatedAt, err = time.Parse(time.RFC3339Nano, created)
	if err != nil {
		return domain.Run{}, fmt.Errorf("parse created_at: %w", err)
	}
	r.EndedAt, err = parseOptionalTime("ended_at", ended)
	return r, err
}

type NodeArtifactRecord struct {
	Artifact                     domain.Artifact
	Run                          domain.Run
	Locations                    []domain.ArtifactLocation
	ReferencedByActiveDownstream bool
}

// ListNodeArtifactSummaries returns artifacts produced or held by the node,
// with all their locations, in creation time and ID order.
// Run contains only ID, ExperimentID, VariantID, CreatedByPlanID,
// Scope, StepName, NodeID, Status, SupersededBy, CreatedAt and EndedAt.
func (s *Store) ListNodeArtifactSummaries(ctx context.Context, nodeID string) ([]NodeArtifactRecord, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, v4 bool) ([]NodeArtifactRecord, error) {
		query := summaryArtifactRun.nodeArtifactsSQL()
		if v4 {
			query = summaryArtifactRun.nodeArtifactsWithInputsSQL(externalInputSQL)
		}
		records, err := queryList(ctx, tx, summaryArtifactRun.scanNodeArtifactRecord, query, nodeID)
		if err != nil || len(records) == 0 {
			return nil, err
		}
		locations, err := queryList(ctx, tx, scanArtifactLocation, nodeArtifactLocationsSQL, nodeID)
		if err != nil {
			return nil, err
		}
		byArtifact := groupArtifactLocations(locations)
		for i := range records {
			records[i].Locations = byArtifact[records[i].Artifact.ID]
		}
		return records, nil
	})
}

const deleteNodeWorkerLocationsSQL = `UPDATE artifact_locations SET state = 'deleted', updated_at = ?
	WHERE location_kind = 'worker' AND node_id = ? AND state = 'present'`

// Bind the same node to both indexed branches. IN keeps each outer lookup
// keyed by artifact ID, including when the producer also holds a copy.
const nodeArtifactIDsSQL = `(
	SELECT a.id FROM runs r JOIN artifacts a ON a.run_id = r.id WHERE r.node_id = ?1
	UNION
	SELECT l.artifact_id FROM artifact_locations l INDEXED BY idx_artifact_loc_node_state
	WHERE l.location_kind = 'worker' AND l.node_id = ?1 AND l.state IN ('present', 'deleting')
)`

// CROSS JOIN makes run_deps and plan_slots the outer loops of the reference checks.
func (p artifactRunProjection) nodeArtifactsSQL() string { return p.nodeArtifactsWithInputsSQL("") }
func (p artifactRunProjection) nodeArtifactsWithInputsSQL(external string) string {
	return "SELECT " + qualifiedColumns("a", artifactColumns) + ", " + p.columns + `,
	(EXISTS (
		SELECT 1 FROM run_deps d CROSS JOIN runs r2 ON r2.id = d.run_id
		WHERE r2.status IN ` + gcProtectedRunStatuses + `
		  AND d.depends_on_run_id = a.run_id
		  AND (d.artifact_name = a.name OR (d.artifact_sha256 != '' AND d.artifact_sha256 = a.sha256))
	) OR ` + planInputSQL(false) + external + `)
	FROM artifacts a JOIN runs r ON r.id = a.run_id
	WHERE a.id IN ` + nodeArtifactIDsSQL + ` ORDER BY a.created_at ASC, a.id ASC`
}

var nodeArtifactLocationsSQL = "SELECT " + qualifiedColumns("l", artifactLocationColumns) + `
	FROM artifact_locations l WHERE l.artifact_id IN ` + nodeArtifactIDsSQL + ` ORDER BY l.id`

func (s *Store) MarkNodeWorkerLocationsDeleted(ctx context.Context, nodeID string) (int64, error) {
	var count int64
	err := s.WriteTx(ctx, func(tx *Tx) error {
		result, err := tx.ExecContext(ctx, deleteNodeWorkerLocationsSQL, formatTime(time.Now()), nodeID)
		if err != nil {
			return err
		}
		count, err = result.RowsAffected()
		return err
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

func (s *Store) UpsertArtifactLocation(ctx context.Context, loc domain.ArtifactLocation) (domain.ArtifactLocation, error) {
	if loc.ArtifactID == "" {
		return domain.ArtifactLocation{}, fmt.Errorf("%w: artifact location requires an artifact ID", domain.ErrInvalidArgument)
	}
	if err := validateArtifactLocation(loc); err != nil {
		return domain.ArtifactLocation{}, err
	}

	var saved domain.ArtifactLocation
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = upsertArtifactLocation(ctx, tx, loc)
		return err
	})
	if err != nil {
		return domain.ArtifactLocation{}, err
	}
	return saved, nil
}

// RetireArtifactLocation marks a location as deleted unless its row changed after loc was read.
func (s *Store) RetireArtifactLocation(ctx context.Context, loc domain.ArtifactLocation) error {
	return s.WriteTx(ctx, func(tx *Tx) error {
		_, err := tx.ExecContext(ctx, `
			UPDATE artifact_locations SET state = 'deleted', updated_at = ?
			WHERE id = ? AND state = ? AND updated_at = ?`,
			formatTime(time.Now()), loc.ID, loc.State, formatTime(loc.UpdatedAt))
		return err
	})
}

// validateArtifactLocation checks every field except ArtifactID.
func validateArtifactLocation(loc domain.ArtifactLocation) error {
	if !loc.LocationKind.Valid() || loc.AbsPath == "" || !loc.State.Valid() {
		return fmt.Errorf("%w: artifact location kind, path, and state are required", domain.ErrInvalidArgument)
	}
	if (loc.LocationKind == domain.ArtifactLocationKindWorker) != (loc.NodeID != "") {
		return fmt.Errorf("%w: only worker artifact locations require a node ID", domain.ErrInvalidArgument)
	}
	return nil
}

func upsertArtifactLocation(ctx context.Context, tx *Tx, loc domain.ArtifactLocation) (domain.ArtifactLocation, error) {
	updatedAt := formatTime(time.Now())
	saved, err := scanArtifactLocation(tx.QueryRowContext(ctx, `
		UPDATE artifact_locations SET state = ?, updated_at = ?
		WHERE artifact_id = ? AND location_kind = ? AND COALESCE(node_id, '') = ? AND abs_path = ?
		RETURNING `+artifactLocationColumns,
		loc.State, updatedAt, loc.ArtifactID, loc.LocationKind, loc.NodeID, loc.AbsPath))
	if !errors.Is(err, sql.ErrNoRows) {
		return saved, err
	}
	if loc.ID == "" {
		loc.ID = domain.NewULID()
	}
	return scanArtifactLocation(tx.QueryRowContext(ctx, `
		INSERT INTO artifact_locations (`+artifactLocationColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?)
		RETURNING `+artifactLocationColumns,
		loc.ID, loc.ArtifactID, loc.LocationKind, nullableString(loc.NodeID), loc.AbsPath, loc.State, updatedAt))
}

func (s *Store) ListArtifactLocations(ctx context.Context, artifactID string) ([]domain.ArtifactLocation, error) {
	return queryList(ctx, s.reader, scanArtifactLocation,
		"SELECT "+artifactLocationColumns+" FROM artifact_locations WHERE artifact_id = ? ORDER BY id", artifactID)
}

func (s *Store) ListArtifactLocationsByRun(ctx context.Context, runID string) (map[string][]domain.ArtifactLocation, error) {
	return readLedger(ctx, s, func(tx *sql.Tx, _ bool) (map[string][]domain.ArtifactLocation, error) {
		locations, err := queryList(ctx, tx, scanArtifactLocation, "SELECT "+qualifiedColumns("l", artifactLocationColumns)+`
		FROM artifacts a JOIN artifact_locations l ON l.artifact_id = a.id
		WHERE a.run_id = ? ORDER BY l.id`, runID)
		if err != nil {
			return nil, err
		}
		return groupArtifactLocations(locations), nil
	})
}

func groupArtifactLocations(locations []domain.ArtifactLocation) map[string][]domain.ArtifactLocation {
	byArtifact := make(map[string][]domain.ArtifactLocation)
	for _, location := range locations {
		byArtifact[location.ArtifactID] = append(byArtifact[location.ArtifactID], location)
	}
	return byArtifact
}

func (s *Store) ListArtifactLocationsBySHA(ctx context.Context, sha256 string) ([]domain.ArtifactLocation, error) {
	return queryList(ctx, s.reader, scanArtifactLocation, `
		SELECT `+artifactLocationColumns+` FROM artifact_locations
		WHERE artifact_id IN (SELECT id FROM artifacts WHERE sha256 = ?) ORDER BY id`, sha256)
}

// ListArtifactLocationsBySHAs groups locations by artifact hash, each group in location ID order.
// A hash with no location has no entry.
func (s *Store) ListArtifactLocationsBySHAs(ctx context.Context, shas []string) (map[string][]domain.ArtifactLocation, error) {
	type hashed struct {
		sha string
		loc domain.ArtifactLocation
	}
	rows, err := listByKeys(ctx, s.reader, func(row rowScanner) (hashed, error) {
		var h hashed
		loc, err := scanArtifactLocation(scanFunc(func(dest ...any) error {
			return row.Scan(append(dest, &h.sha)...)
		}))
		h.loc = loc
		return h, err
	}, locationsBySHAsSQL, shas)
	if err != nil {
		return nil, err
	}
	bySHA := make(map[string][]domain.ArtifactLocation)
	for _, row := range rows {
		bySHA[row.sha] = append(bySHA[row.sha], row.loc)
	}
	return bySHA, nil
}

// CROSS JOIN starts from the hashes instead of walking every location in ID order.
var locationsBySHAsSQL = "SELECT " + qualifiedColumns("l", artifactLocationColumns) + `, a.sha256
	FROM artifacts a CROSS JOIN artifact_locations l ON l.artifact_id = a.id
	WHERE a.sha256 IN (SELECT value FROM json_each(?)) ORDER BY l.id`

func (p artifactRunProjection) scanNodeArtifactRecord(row rowScanner) (NodeArtifactRecord, error) {
	var record NodeArtifactRecord
	artifact, err := scanArtifact(scanFunc(func(artifactDest ...any) error {
		var err error
		record.Run, err = p.scan(scanFunc(func(runDest ...any) error {
			return row.Scan(append(append(artifactDest, runDest...), &record.ReferencedByActiveDownstream)...)
		}))
		return err
	}))
	record.Artifact = artifact
	return record, err
}

func scanArtifact(row rowScanner) (domain.Artifact, error) {
	var art domain.Artifact
	var createdAt string
	if err := row.Scan(&art.ID, &art.RunID, &art.Name, &art.SHA256, &art.SizeBytes, &art.Pinned, &createdAt); err != nil {
		return domain.Artifact{}, err
	}
	var err error
	art.CreatedAt, err = time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return domain.Artifact{}, fmt.Errorf("parse created_at: %w", err)
	}
	return art, nil
}

func scanArtifactLocation(row rowScanner) (domain.ArtifactLocation, error) {
	var loc domain.ArtifactLocation
	var nodeID sql.NullString
	var updatedAt string
	if err := row.Scan(&loc.ID, &loc.ArtifactID, &loc.LocationKind, &nodeID, &loc.AbsPath, &loc.State, &updatedAt); err != nil {
		return domain.ArtifactLocation{}, err
	}
	loc.NodeID = nodeID.String
	var err error
	loc.UpdatedAt, err = time.Parse(time.RFC3339Nano, updatedAt)
	if err != nil {
		return domain.ArtifactLocation{}, fmt.Errorf("parse updated_at: %w", err)
	}
	return loc, nil
}
