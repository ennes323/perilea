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

const nodeColumns = `id, name, mode, ssh_target, work_root, instance_id, gpus_json,
	resources_json, cache_json, status, last_heartbeat_at, retired_at, max_concurrent_gpu_runs`

func (s *Store) UpsertNode(ctx context.Context, node domain.Node) (domain.Node, error) {
	if node.Name == "" || !node.Mode.Valid() || node.WorkRoot == "" {
		return domain.Node{}, fmt.Errorf("%w: node name, valid mode, and work root are required", domain.ErrInvalidArgument)
	}
	if node.Status == "" {
		node.Status = domain.NodeStatusOffline
	}
	if !node.Status.Valid() {
		return domain.Node{}, fmt.Errorf("%w: invalid node status %q", domain.ErrInvalidArgument, node.Status)
	}
	if len(node.GPUs) == 0 {
		node.GPUs = json.RawMessage("[]")
	}

	var saved domain.Node
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = scanNode(tx.QueryRowContext(ctx, `
			UPDATE nodes SET mode = ?, ssh_target = ?, work_root = ?, gpus_json = ?
			WHERE name = ? AND retired_at IS NULL RETURNING `+nodeColumns,
			node.Mode, nullableString(node.SSHTarget), node.WorkRoot, string(node.GPUs), node.Name))
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if node.ID == "" {
			node.ID = domain.NewULID()
		}
		saved, err = scanNode(tx.QueryRowContext(ctx, `
			INSERT INTO nodes (`+nodeColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
			RETURNING `+nodeColumns,
			node.ID, node.Name, node.Mode, nullableString(node.SSHTarget), node.WorkRoot,
			nullableString(node.InstanceID), string(node.GPUs), nullableString(string(node.Resources)),
			nullableString(string(node.Cache)), node.Status, nullableTime(node.LastHeartbeatAt), nullableTime(node.RetiredAt)))
		return err
	})
	if err != nil {
		return domain.Node{}, err
	}
	return saved, nil
}

func (s *Store) GetNodeByID(ctx context.Context, id string) (domain.Node, error) {
	node, err := scanNode(s.reader.QueryRowContext(ctx,
		"SELECT "+nodeColumns+" FROM nodes WHERE id = ? AND retired_at IS NULL", id))
	return node, mapLookupError(err, "node", id)
}

func (s *Store) GetNodeByName(ctx context.Context, name string) (domain.Node, error) {
	node, err := scanNode(s.reader.QueryRowContext(ctx,
		"SELECT "+nodeColumns+" FROM nodes WHERE name = ? AND retired_at IS NULL", name))
	return node, mapLookupError(err, "node", name)
}

func (s *Store) ListNodes(ctx context.Context, includeRetired bool) ([]domain.Node, error) {
	return queryList(ctx, s.reader, scanNode,
		"SELECT "+nodeColumns+" FROM nodes WHERE (? OR retired_at IS NULL) ORDER BY name, id", includeRetired)
}

func (s *Store) UpdateNodeProbe(ctx context.Context, id, instanceID string, status domain.NodeStatus,
	gpus, resources, cache json.RawMessage, heartbeatAt time.Time) (domain.Node, error) {
	if !status.Valid() {
		return domain.Node{}, fmt.Errorf("%w: invalid node status %q", domain.ErrInvalidArgument, status)
	}
	if len(gpus) == 0 {
		gpus = json.RawMessage("[]")
	}
	var saved domain.Node
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = scanNode(tx.QueryRowContext(ctx, `
			UPDATE nodes SET instance_id = ?, status = ?, gpus_json = ?, resources_json = ?,
				cache_json = ?, last_heartbeat_at = ?
			WHERE id = ? RETURNING `+nodeColumns,
			nullableString(instanceID), status, string(gpus), nullableString(string(resources)),
			nullableString(string(cache)), formatTime(heartbeatAt), id))
		return mapLookupError(err, "node", id)
	})
	if err != nil {
		return domain.Node{}, err
	}
	return saved, nil
}

func (s *Store) SetNodeStatus(ctx context.Context, id string, status domain.NodeStatus) error {
	if !status.Valid() {
		return fmt.Errorf("%w: invalid node status %q", domain.ErrInvalidArgument, status)
	}
	return s.WriteTx(ctx, func(tx *Tx) error {
		var updatedID string
		err := tx.QueryRowContext(ctx, "UPDATE nodes SET status = ? WHERE id = ? RETURNING id",
			status, id).Scan(&updatedID)
		return mapLookupError(err, "node", id)
	})
}

func (s *Store) RetireNode(ctx context.Context, id string, retiredAt time.Time) error {
	return s.WriteTx(ctx, func(tx *Tx) error {
		var retiredID string
		err := tx.QueryRowContext(ctx, "UPDATE nodes SET status = ?, retired_at = ? WHERE id = ? RETURNING id",
			domain.NodeStatusRetired, formatTime(retiredAt), id).Scan(&retiredID)
		return mapLookupError(err, "node", id)
	})
}

// SetNodeMaxConcurrentGPURuns sets how many GPU runs the node may hold at once. Zero removes the limit.
func (s *Store) SetNodeMaxConcurrentGPURuns(ctx context.Context, id string, limit int) (domain.Node, error) {
	if limit < 0 {
		return domain.Node{}, fmt.Errorf("%w: max GPU runs must be nonnegative", domain.ErrInvalidArgument)
	}
	var saved domain.Node
	err := s.WriteTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = scanNode(tx.QueryRowContext(ctx,
			"UPDATE nodes SET max_concurrent_gpu_runs = ? WHERE id = ? AND retired_at IS NULL RETURNING "+nodeColumns, limit, id))
		return mapLookupError(err, "node", id)
	})
	if err != nil {
		return domain.Node{}, err
	}
	return saved, nil
}

func scanNode(row rowScanner) (domain.Node, error) {
	var node domain.Node
	var sshTarget, instanceID, heartbeat, retired sql.NullString
	if err := row.Scan(&node.ID, &node.Name, &node.Mode, &sshTarget, &node.WorkRoot, &instanceID,
		(*[]byte)(&node.GPUs), (*[]byte)(&node.Resources), (*[]byte)(&node.Cache),
		&node.Status, &heartbeat, &retired, &node.MaxConcurrentGPURuns); err != nil {
		return domain.Node{}, err
	}
	node.SSHTarget, node.InstanceID = sshTarget.String, instanceID.String
	var err error
	node.LastHeartbeatAt, err = parseOptionalTime("last_heartbeat_at", heartbeat)
	if err != nil {
		return domain.Node{}, err
	}
	node.RetiredAt, err = parseOptionalTime("retired_at", retired)
	return node, err
}
