package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func (h *Hub) upgradePersistentNode(ctx context.Context, req transport.ManageNodeRequest) (transport.ManageNodeResponse, error) {
	if req.Name == "" {
		return transport.ManageNodeResponse{}, fmt.Errorf("%w: node name is required", domain.ErrInvalidArgument)
	}
	node, err := h.store.GetNodeByName(ctx, req.Name)
	if err != nil {
		return transport.ManageNodeResponse{}, err
	}
	if node.Mode != domain.NodeModePersistent {
		return transport.ManageNodeResponse{}, fmt.Errorf("%w: node %s has mode %s; only persistent remote nodes can be upgraded via Hub",
			domain.ErrInvalidArgument, node.Name, node.Mode)
	}

	prevVersion := h.registry.cachedVersion(node.ID)
	prevInstanceID := node.InstanceID

	upgradeCtx, cancel := context.WithTimeout(ctx, h.cfg.PreflightTimeout)
	defer cancel()
	stop := context.AfterFunc(h.daemonCtx, cancel)
	defer stop()

	if err := h.cfg.PersistentUpgrade(upgradeCtx, node); err != nil {
		return transport.ManageNodeResponse{}, preflightError("upgrade", err)
	}

	// Drop cached connection so we dial the restarted Worker cleanly.
	oldConn := h.registry.current(node.ID)
	if oldConn != nil {
		h.dropWorker(node, oldConn)
	}

	worker, err := h.newWorkerConnection(node)
	if err != nil {
		return transport.ManageNodeResponse{}, preflightError("worker-socket", err)
	}
	defer func() {
		if worker != nil {
			_ = closeWorker(worker.WorkerRPC)
		}
	}()

	var result nodeProbeResult
	var preflight *transport.NodePreflight
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for {
		probe, err := worker.Probe(upgradeCtx)
		if err == nil && upgradeCtx.Err() == nil {
			if prevInstanceID != "" && (probe.NodeInstanceID == "" || probe.NodeInstanceID == prevInstanceID) {
				lastErr = fmt.Errorf("worker has not reported a new instance after %s", prevInstanceID)
			} else {
				result, preflight, err = h.workerPreflight(node, worker, probe)
				if err != nil {
					worker = nil
					return transport.ManageNodeResponse{}, err
				}
				break
			}
		} else {
			lastErr = err
		}
		select {
		case <-upgradeCtx.Done():
			return transport.ManageNodeResponse{}, preflightError("worker-socket", errors.Join(upgradeCtx.Err(), lastErr))
		case <-ticker.C:
		}
	}

	h.reconcileMu.Lock()
	defer h.reconcileMu.Unlock()
	// The remote restart can overlap a drain or a new registration.
	finalCtx := context.WithoutCancel(ctx)
	current, err := h.store.GetNodeByID(finalCtx, node.ID)
	if err != nil {
		return transport.ManageNodeResponse{}, err
	}
	if !sameWorkerEndpoint(current, node) {
		return transport.ManageNodeResponse{}, fmt.Errorf("%w: worker endpoint changed for node %s", domain.ErrConflict, node.Name)
	}
	result.node = current
	h.resetProbe(node.ID)
	defer h.kick(node.ID)

	prev, installed := h.registry.installUpgrade(node.ID, result.worker)
	if installed {
		worker = nil
	}
	if prev != nil && prev != result.worker {
		_ = closeWorker(prev.WorkerRPC)
	}

	updated, err := h.reconcileInlineProbeLocked(finalCtx, result)
	if err != nil {
		return transport.ManageNodeResponse{}, err
	}
	// Checked after the commit, so the ledger keeps the restarted Worker's instance.
	if preflight.WorkerVersion != h.cfg.Version {
		return transport.ManageNodeResponse{}, fmt.Errorf("%w: node %s Worker reports version %s after upgrade, Hub version is %s; check the executable in the service ExecStart and the perilea binary in the Hub dist directory",
			domain.ErrPrecondition, node.Name, preflight.WorkerVersion, h.cfg.Version)
	}

	report := &transport.NodeUpgradeReport{
		PreviousVersion:    prevVersion,
		NewVersion:         preflight.WorkerVersion,
		PreviousInstanceID: prevInstanceID,
		NewInstanceID:      preflight.WorkerInstanceID,
		Warnings:           append([]string(nil), preflight.Warnings...),
	}
	payload, err := json.Marshal(map[string]string{
		"node_id":              updated.ID,
		"name":                 updated.Name,
		"previous_version":     report.PreviousVersion,
		"new_version":          report.NewVersion,
		"previous_instance_id": report.PreviousInstanceID,
		"new_instance_id":      report.NewInstanceID,
	})
	if err == nil {
		_ = h.appendEvent(finalCtx, "node_upgraded", domain.Run{}, payload)
	}
	return transport.ManageNodeResponse{Node: &updated, Preflight: preflight, Upgrade: report}, nil
}
