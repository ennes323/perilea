package scheduler

import (
	"cmp"
	"slices"
)

type AssetKind string

const (
	AssetKindTree     AssetKind = "tree"
	AssetKindBlob     AssetKind = "blob"
	AssetKindEnv      AssetKind = "env"
	AssetKindDataset  AssetKind = "dataset"
	AssetKindArtifact AssetKind = "artifact"
)

type AssetKey struct {
	Kind AssetKind
	ID   string // Dataset IDs use "<name>@<manifest_hash>".
	// External aliases can share a digest but require distinct direct paths.
	ArtifactID string
}

// TransferKey shares one worker upload across every alias of the same bytes.
func (k AssetKey) TransferKey() AssetKey {
	k.ArtifactID = ""
	return k
}

type PrepareRequest struct {
	RunID   string
	NodeID  string
	Missing []AssetKey
}

// PlanPrepare applies same-pass assignments to the pre-assignment snapshots.
func PlanPrepare(runs []QueuedRun, nodes []NodeSnapshot, assigned []Assignment, opts AssignOptions) []PrepareRequest {
	handledRuns := make(map[string]bool, len(assigned))
	allocated := snapshotAllocations(nodes)
	memoryByRun := make(map[string]int64, len(assigned))
	for _, run := range runs {
		if run.GPUMemoryMiB > 0 {
			memoryByRun[run.Run.ID] = run.GPUMemoryMiB
		}
	}
	gpuRuns := make(map[string]int, len(nodes))
	for _, node := range nodes {
		gpuRuns[node.Node.ID] = node.ActiveGPURuns
	}
	for _, assignment := range assigned {
		if len(assignment.GPUIDs) > 0 {
			gpuRuns[assignment.NodeID]++
		}
		handledRuns[assignment.RunID] = true
		if gpus := allocated[assignment.NodeID]; gpus != nil {
			for _, id := range assignment.GPUIDs {
				gpus.reserve(id, memoryByRun[assignment.RunID])
			}
		}
	}

	type nodeScore struct {
		fitsNow  int
		missing  int
		affinity int
		free     float64
	}

	var requests []PrepareRequest
	// Reused across run and node pairs, and allocated only once an asset is missing.
	var missing map[AssetKey]AssetKey
nextRun:
	for _, run := range orderedRuns(runs) {
		if handledRuns[run.Run.ID] || len(run.RequiredAssets) == 0 {
			continue
		}
		bestIndex := -1
		var bestScore nodeScore
		var bestMissing []AssetKey
		for i, node := range nodes {
			if !run.Eligible(node, opts) {
				continue
			}
			available := 0
			for _, gpu := range node.GPUs {
				if gpu.canFit(allocated[node.Node.ID][gpu.key()], run.GPUMemoryMiB) {
					available++
				}
			}

			if run.GPUsRequired > 0 && atGPURunLimit(node.Node, gpuRuns[node.Node.ID]) {
				available = 0
			}
			clear(missing)
			for _, key := range run.RequiredAssets {
				if !node.ReadyAssets[key] {
					if missing == nil {
						missing = make(map[AssetKey]AssetKey)
					}
					transfer := key.TransferKey()
					if prev, ok := missing[transfer]; !ok || key.ArtifactID < prev.ArtifactID {
						missing[transfer] = key
					}
				}
			}
			if len(missing) == 0 {
				continue
			}
			pending := 0
			for key := range missing {
				if !node.PreparingAssets[key] {
					pending++
				}
			}
			if pending == 0 {
				continue nextRun
			}

			score := nodeScore{missing: len(missing), affinity: artifactAffinity(run, node)}
			if len(node.GPUs) > 0 {
				score.free = float64(available) / float64(len(node.GPUs))
			}
			if available >= run.GPUsRequired {
				score.fitsNow = 1
			}
			if bestIndex >= 0 {
				bestNode := nodes[bestIndex].Node
				if cmp.Or(
					cmp.Compare(score.fitsNow, bestScore.fitsNow),
					cmp.Compare(bestScore.missing, score.missing),
					cmp.Compare(score.affinity, bestScore.affinity),
					cmp.Compare(score.free, bestScore.free),
					cmp.Compare(bestNode.Name, node.Node.Name),
					cmp.Compare(bestNode.ID, node.Node.ID),
				) <= 0 {
					continue
				}
			}
			bestIndex, bestScore = i, score
			bestMissing = make([]AssetKey, 0, pending)
			for key := range missing {
				if !node.PreparingAssets[key] {
					bestMissing = append(bestMissing, missing[key])
				}
			}
		}
		if bestIndex < 0 {
			continue
		}
		slices.SortFunc(bestMissing, func(a, b AssetKey) int {
			return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID))
		})
		requests = append(requests, PrepareRequest{RunID: run.Run.ID, NodeID: nodes[bestIndex].Node.ID, Missing: bestMissing})
		handledRuns[run.Run.ID] = true
	}
	return requests
}
