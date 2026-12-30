package scheduler

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

type NodeGPU struct {
	Index               int
	UUID                string
	UtilPercent         int
	VRAMUsedMiB         int64
	VRAMTotalMiB        int64
	ExternalComputePIDs []int
}

type GPUAllocation struct {
	Exclusive   bool
	ReservedMiB int64
	ActiveRuns  int
}

type NodeSnapshot struct {
	Node               domain.Node
	RAMAvailKnown      bool
	RAMAvailMiB        int64
	DiskAvailGiB       float64
	GPUs               []NodeGPU
	CachedTreeHashes   map[string]bool
	CachedBlobHashes   map[string]bool
	CachedArtifactSHAs map[string]bool
	AllocatedGPUIDs    map[string]bool
	GPUAllocations     map[string]GPUAllocation
	ReadyAssets        map[AssetKey]bool
	PreparingAssets    map[AssetKey]bool
	ActiveGPURuns      int // Runs that hold at least one GPU. Node.MaxConcurrentGPURuns bounds them.
}

type QueuedRun struct {
	Run                  domain.Run
	GPUsRequired         int
	GPUMemoryMiB         int64 // Per GPU. Zero reserves the entire GPU.
	GPUPacking           domain.GPUPackingPolicy
	PreferredNodeIDs     []string
	AllowedNodes         []string
	LocalOnly            bool
	RequiredArtifactSHAs []string
	RequiredAssets       []AssetKey
}

type Assignment struct {
	RunID  string
	NodeID string
	GPUIDs []string
}

type AssignOptions struct {
	MinRAMAvailMiB    int64
	DefaultGPUPacking domain.GPUPackingPolicy
}

func Assign(runs []QueuedRun, nodes []NodeSnapshot, opts AssignOptions) []Assignment {
	minRAM := opts.minRAM()
	allocated := snapshotAllocations(nodes)
	draining := make(map[string]map[string]int)
	gpuRuns := make(map[string]int, len(nodes))
	for _, node := range nodes {
		gpuRuns[node.Node.ID] = node.ActiveGPURuns
	}
	// Shared GPUs that hold runs and are not draining yet. Only a drain pass over
	// these can change anything: runs come in priority order, so it never raises a mark.
	unmarked := 0
	for _, gpus := range allocated {
		for _, alloc := range gpus {
			if !alloc.Exclusive && alloc.ActiveRuns > 0 {
				unmarked++
			}
		}
	}
	// Demand of each node's queue suffixes, built when auto packing first asks.
	demands := make([][]gpuDemand, len(nodes))

	type nodeScore struct {
		affinity     int
		warmth       int
		free         float64
		remainingMiB int64
	}
	var assignments []Assignment
	runs = orderedRuns(runs)
	for pos, run := range runs {
		bestIndex := -1
		var bestScore nodeScore
		var bestGPUs []gpuCandidate
		for i, node := range nodes {
			if !run.readyOn(node, minRAM) || (run.GPUsRequired > 0 && atGPURunLimit(node.Node, gpuRuns[node.Node.ID])) {
				continue
			}
			var fitting []gpuCandidate
			var score nodeScore
			for _, gpu := range node.GPUs {
				key := gpu.key()
				alloc := allocated[node.Node.ID][key]
				if !gpu.canFit(alloc, run.GPUMemoryMiB) {
					continue
				}
				if run.GPUMemoryMiB > 0 && alloc.ActiveRuns > 0 {
					if drainPrio, ok := draining[node.Node.ID][key]; ok && drainPrio > run.Run.Priority {
						continue
					}
				}
				remaining := gpu.VRAMTotalMiB - alloc.ReservedMiB
				fitting = append(fitting, gpuCandidate{
					key: key, index: gpu.Index, remainingMiB: remaining, activeRuns: alloc.ActiveRuns,
				})
				if run.GPUMemoryMiB > 0 {
					score.remainingMiB += remaining
				}
			}
			if len(fitting) < run.GPUsRequired {
				continue
			}
			score.affinity = artifactAffinity(run, node)
			score.free = float64(len(fitting))
			if node.CachedTreeHashes[run.Run.CodeTreeHash] {
				score.warmth++
			}
			for _, sha := range run.Run.BaseWeightsSHA256 {
				if node.CachedBlobHashes[sha] {
					score.warmth++
				}
			}
			if run.GPUsRequired > 0 {
				score.free /= float64(len(node.GPUs))
			}
			if bestIndex >= 0 {
				bestNode := nodes[bestIndex].Node
				if cmp.Or(
					cmp.Compare(score.affinity, bestScore.affinity),
					cmp.Compare(score.warmth, bestScore.warmth),
					cmp.Compare(score.free, bestScore.free),
					cmp.Compare(score.remainingMiB, bestScore.remainingMiB),
					strings.Compare(bestNode.Name, node.Node.Name),
					strings.Compare(bestNode.ID, node.Node.ID),
				) <= 0 {
					continue
				}
			}
			bestIndex, bestScore, bestGPUs = i, score, fitting
		}
		if bestIndex < 0 {
			if run.GPUsRequired > 0 && unmarked > 0 {
				unmarked -= reserveDrainGPUs(run, nodes, allocated, gpuRuns, draining, minRAM)
			}
			continue
		}
		assignment := Assignment{RunID: run.Run.ID, NodeID: nodes[bestIndex].Node.ID}
		if run.GPUsRequired > 0 && len(bestGPUs) > 1 {
			policy := cmp.Or(run.GPUPacking, opts.DefaultGPUPacking.Effective())
			var demand gpuDemand
			if policy == domain.GPUPackingPolicyAuto && run.GPUMemoryMiB > 0 {
				if demands[bestIndex] == nil {
					demands[bestIndex] = suffixDemand(runs, nodes[bestIndex], minRAM)
				}
				demand = demands[bestIndex][pos+1]
			}
			orderGPUs(bestGPUs, policy, run.GPUMemoryMiB, demand)
		}
		for _, gpu := range bestGPUs[:run.GPUsRequired] {
			allocated[assignment.NodeID].reserve(gpu.key, run.GPUMemoryMiB)
			if run.GPUMemoryMiB > 0 && gpu.activeRuns == 0 {
				unmarked++
			}
			assignment.GPUIDs = append(assignment.GPUIDs, gpu.key)
		}
		if run.GPUsRequired > 0 {
			gpuRuns[assignment.NodeID]++
		}
		assignments = append(assignments, assignment)
	}
	return assignments
}

type gpuCandidate struct {
	key          string
	index        int
	remainingMiB int64
	activeRuns   int
}

type gpuDemand struct {
	exclusive bool
	maxMiB    int64 // Largest shared request before the first eligible exclusive run.
}

func (run QueuedRun) canStructurallyFit(node NodeSnapshot) bool {
	if run.GPUsRequired <= 0 {
		return true
	}
	usable := 0
	for _, gpu := range node.GPUs {
		if len(gpu.ExternalComputePIDs) > 0 {
			continue
		}
		if run.GPUMemoryMiB > 0 && gpu.VRAMTotalMiB < run.GPUMemoryMiB {
			continue
		}
		usable++
	}
	return usable >= run.GPUsRequired
}

func atGPURunLimit(node domain.Node, gpuRuns int) bool {
	return node.MaxConcurrentGPURuns > 0 && gpuRuns >= node.MaxConcurrentGPURuns
}

// reserveDrainGPUs marks busy shared GPUs on one structurally eligible node so strictly
// lower-priority shared runs cannot keep backfilling them and starving a blocked higher-priority run.
// It returns how many GPUs it newly marked.
func reserveDrainGPUs(run QueuedRun, nodes []NodeSnapshot, allocated map[string]gpuAllocations, gpuRuns map[string]int, draining map[string]map[string]int, minRAM int64) (marked int) {
	for _, node := range nodes {
		if !run.readyOn(node, minRAM) || !run.canStructurallyFit(node) || atGPURunLimit(node.Node, gpuRuns[node.Node.ID]) {
			continue
		}
		var busy []gpuCandidate
		freeCount := 0
		for _, gpu := range node.GPUs {
			if len(gpu.ExternalComputePIDs) > 0 {
				continue
			}
			if run.GPUMemoryMiB > 0 && gpu.VRAMTotalMiB < run.GPUMemoryMiB {
				continue
			}
			key := gpu.key()
			alloc := allocated[node.Node.ID][key]
			if gpu.canFit(alloc, run.GPUMemoryMiB) {
				freeCount++
				continue
			}
			if !alloc.Exclusive && alloc.ActiveRuns > 0 {
				busy = append(busy, gpuCandidate{
					key: key, index: gpu.Index, remainingMiB: gpu.VRAMTotalMiB - alloc.ReservedMiB, activeRuns: alloc.ActiveRuns,
				})
			}
		}
		need := run.GPUsRequired - freeCount
		if need <= 0 || len(busy) < need {
			continue
		}
		slices.SortFunc(busy, func(a, b gpuCandidate) int {
			return cmp.Or(cmp.Compare(a.activeRuns, b.activeRuns), cmp.Compare(b.remainingMiB, a.remainingMiB), cmp.Compare(a.index, b.index), strings.Compare(a.key, b.key))
		})
		if len(busy) > need {
			busy = busy[:need]
		}
		if draining[node.Node.ID] == nil {
			draining[node.Node.ID] = make(map[string]int, len(busy))
		}
		for _, g := range busy {
			cur, ok := draining[node.Node.ID][g.key]
			if !ok {
				marked++
			}
			if !ok || run.Run.Priority > cur {
				draining[node.Node.ID][g.key] = run.Run.Priority
			}
		}
		return marked
	}
	return 0
}

// suffixDemand returns, for each i, the GPU demand that runs[i:] can place on node.
// The result depends only on the snapshot, not on reservations made while assigning.
func suffixDemand(runs []QueuedRun, node NodeSnapshot, minRAM int64) []gpuDemand {
	demands := make([]gpuDemand, len(runs)+1)
	for i := len(runs) - 1; i >= 0; i-- {
		run, demand := runs[i], demands[i+1]
		if run.GPUsRequired > 0 && run.readyOn(node, minRAM) && run.canStructurallyFit(node) {
			if run.GPUMemoryMiB == 0 {
				demand = gpuDemand{exclusive: true}
			} else {
				demand.maxMiB = max(demand.maxMiB, run.GPUMemoryMiB)
			}
		}
		demands[i] = demand
	}
	return demands
}

func orderGPUs(gpus []gpuCandidate, policy domain.GPUPackingPolicy, reqMiB int64, demand gpuDemand) {
	if reqMiB <= 0 {
		slices.SortFunc(gpus, func(a, b gpuCandidate) int {
			return cmp.Or(cmp.Compare(a.index, b.index), strings.Compare(a.key, b.key))
		})
		return
	}
	pack := policy == domain.GPUPackingPolicyPack
	protect := demand.exclusive || demand.maxMiB > 0
	// Preserve the earlier shared slot first, then an idle GPU for the exclusive run.
	losesSharedSlot := func(g gpuCandidate) bool {
		return demand.maxMiB > 0 && g.remainingMiB >= demand.maxMiB && g.remainingMiB-reqMiB < demand.maxMiB
	}
	slices.SortFunc(gpus, func(a, b gpuCandidate) int {
		losesA, losesB := losesSharedSlot(a), losesSharedSlot(b)
		if losesA != losesB {
			if losesA {
				return 1
			}
			return -1
		}
		sharedA, sharedB := a.activeRuns > 0, b.activeRuns > 0
		if sharedA != sharedB {
			if sharedA == (pack || demand.exclusive) {
				return -1
			}
			return 1
		}
		tie := cmp.Or(cmp.Compare(a.index, b.index), strings.Compare(a.key, b.key))
		if pack || (protect && !losesA && sharedA) {
			return cmp.Or(cmp.Compare(a.remainingMiB, b.remainingMiB), tie)
		}
		return cmp.Or(cmp.Compare(b.remainingMiB, a.remainingMiB), cmp.Compare(a.activeRuns, b.activeRuns), tie)
	})
}

// orderedRuns returns runs in queue order. The result can be the input itself,
// so callers must only read it.
func orderedRuns(runs []QueuedRun) []QueuedRun {
	if slices.IsSortedFunc(runs, compareQueued) {
		return runs
	}
	runs = slices.Clone(runs)
	slices.SortFunc(runs, compareQueued)
	return runs
}

func compareQueued(a, b QueuedRun) int {
	return cmp.Or(
		cmp.Compare(b.Run.Priority, a.Run.Priority),
		a.Run.CreatedAt.Compare(b.Run.CreatedAt),
		strings.Compare(a.Run.ID, b.Run.ID),
	)
}

func (opts AssignOptions) minRAM() int64 {
	if opts.MinRAMAvailMiB <= 0 {
		return domain.DefaultMinRAMAvailMiB
	}
	return opts.MinRAMAvailMiB
}

func (run QueuedRun) allowsNode(node domain.Node) bool {
	if node.Status != domain.NodeStatusOnline || (run.LocalOnly && node.Mode != domain.NodeModeLocal) {
		return false
	}
	return len(run.AllowedNodes) == 0 || slices.Contains(run.AllowedNodes, "auto") ||
		slices.Contains(run.AllowedNodes, node.Name) || slices.Contains(run.AllowedNodes, node.ID)
}

// Eligible checks the live placement policy without requiring idle GPUs or ready assets.
func (run QueuedRun) Eligible(node NodeSnapshot, opts AssignOptions) bool {
	return run.allowsNode(node.Node) && node.hasRAM(opts.minRAM()) && run.hasPhysicalGPUs(node)
}

func (run QueuedRun) hasPhysicalGPUs(node NodeSnapshot) bool {
	if run.GPUMemoryMiB == 0 {
		return len(node.GPUs) >= run.GPUsRequired
	}
	capable := 0
	for _, gpu := range node.GPUs {
		if gpu.VRAMTotalMiB >= run.GPUMemoryMiB {
			capable++
		}
	}
	return capable >= run.GPUsRequired
}

func (run QueuedRun) readyOn(node NodeSnapshot, minRAM int64) bool {
	return run.Eligible(node, AssignOptions{MinRAMAvailMiB: minRAM}) &&
		!slices.ContainsFunc(run.RequiredAssets, func(key AssetKey) bool { return !node.ReadyAssets[key] })
}

func artifactAffinity(run QueuedRun, node NodeSnapshot) int {
	affinity := 0
	for _, sha := range run.RequiredArtifactSHAs {
		if node.CachedArtifactSHAs[sha] || node.ReadyAssets[AssetKey{Kind: AssetKindArtifact, ID: sha}] {
			affinity++
		}
	}
	if affinity == 0 && slices.Contains(run.PreferredNodeIDs, node.Node.ID) {
		return 1
	}
	return affinity
}

type gpuAllocations map[string]GPUAllocation

func snapshotAllocations(nodes []NodeSnapshot) map[string]gpuAllocations {
	allocated := make(map[string]gpuAllocations, len(nodes))
	for _, node := range nodes {
		gpus := make(gpuAllocations, len(node.GPUs))
		for key := range node.AllocatedGPUIDs {
			gpus[key] = GPUAllocation{Exclusive: true}
		}
		maps.Copy(gpus, node.GPUAllocations)
		allocated[node.Node.ID] = gpus
	}
	return allocated
}

func (gpus gpuAllocations) reserve(key string, reqMiB int64) {
	alloc := gpus[key]
	if reqMiB <= 0 {
		alloc.Exclusive = true
	} else {
		alloc.ReservedMiB += reqMiB
	}
	alloc.ActiveRuns++
	gpus[key] = alloc
}

func (g NodeGPU) canFit(alloc GPUAllocation, reqMiB int64) bool {
	if alloc.Exclusive || len(g.ExternalComputePIDs) > 0 {
		return false
	}
	if reqMiB <= 0 {
		return alloc.ReservedMiB == 0 && alloc.ActiveRuns == 0
	}
	return g.VRAMTotalMiB > 0 && reqMiB <= g.VRAMTotalMiB-alloc.ReservedMiB
}

func (g NodeGPU) key() string {
	if g.UUID != "" {
		return g.UUID
	}
	return strconv.Itoa(g.Index)
}

func (node NodeSnapshot) hasRAM(minimum int64) bool {
	return (!node.RAMAvailKnown && node.RAMAvailMiB == 0) || node.RAMAvailMiB >= minimum
}

// CapacityReason ignores temporary reservations and preparation delays.
func (run QueuedRun) CapacityReason(nodes []NodeSnapshot) string {
	online, eligible, enoughGPU := false, false, false
	for _, node := range nodes {
		if node.Node.Status != domain.NodeStatusOnline {
			continue
		}
		online = true
		if !run.allowsNode(node.Node) {
			continue
		}
		eligible = true
		if !run.hasPhysicalGPUs(node) {
			continue
		}
		enoughGPU = true
		if node.hasRAM(domain.DefaultMinRAMAvailMiB) {
			return ""
		}
	}
	switch {
	case !online:
		return "no usable online nodes"
	case !eligible:
		return fmt.Sprintf("no online node matches pool %v (local only: %t)", run.AllowedNodes, run.LocalOnly)
	case !enoughGPU && run.GPUMemoryMiB > 0:
		return fmt.Sprintf("no eligible online node has %d GPU(s) with at least %d MiB VRAM each", run.GPUsRequired, run.GPUMemoryMiB)
	case !enoughGPU:
		return fmt.Sprintf("no eligible online node has %d GPUs", run.GPUsRequired)
	default:
		return fmt.Sprintf("insufficient available RAM on eligible nodes (minimum %d MiB)", domain.DefaultMinRAMAvailMiB)
	}
}
