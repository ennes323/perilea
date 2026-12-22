package scheduler

import (
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

type HealthInput struct {
	Run                 domain.Run
	GPUsRequired        int
	SharedGPU           bool
	StallTimeoutSeconds int64
	LogIdleSeconds      float64
	LastLogLine         string
	AssignedGPUUtils    []int
	NodeRAMAvailMiB     int64
	NodeRAMAvailKnown   bool
	MinRAMAvailMiB      int64
	NodeOffline         bool
	CancelRequested     bool
}

func EvaluateHealthFlags(in HealthInput) []domain.HealthFlag {
	minRAM := in.MinRAMAvailMiB
	if minRAM <= 0 {
		minRAM = domain.DefaultMinRAMAvailMiB
	}
	var flags []domain.HealthFlag
	if in.NodeOffline {
		flags = append(flags, domain.HealthFlagDetached)
	}
	if (in.NodeRAMAvailKnown || in.NodeRAMAvailMiB > 0) && in.NodeRAMAvailMiB < minRAM {
		flags = append(flags, domain.HealthFlagResourcePressure)
	}
	if !in.Run.Status.IsTerminal() && in.StallTimeoutSeconds > 0 && in.LogIdleSeconds > float64(in.StallTimeoutSeconds) {
		// Activity on a shared GPU can come from another run.
		if in.GPUsRequired == 0 || in.SharedGPU || (len(in.AssignedGPUUtils) > 0 && !slices.ContainsFunc(in.AssignedGPUUtils, func(util int) bool {
			return util >= 5
		})) {
			flags = append(flags, domain.HealthFlagStalled)
		}
	}
	if (!in.CancelRequested && in.Run.TermSignal == "SIGKILL") || ContainsOOMPattern(in.LastLogLine) {
		flags = append(flags, domain.HealthFlagOOMSuspected)
	}
	slices.Sort(flags)
	return flags
}

func ContainsOOMPattern(line string) bool {
	line = strings.ToLower(line)
	return strings.Contains(line, "cuda out of memory") ||
		strings.Contains(line, "outofmemoryerror") ||
		strings.Contains(line, "cublas_status_alloc_failed")
}
