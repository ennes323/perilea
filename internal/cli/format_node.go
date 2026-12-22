package cli

import (
	"fmt"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func writeNodeLine(text *strings.Builder, node domain.Node) {
	fmt.Fprintf(text, "%s\t%s", node.Name, node.Status)
	if node.MaxConcurrentGPURuns > 0 {
		fmt.Fprintf(text, "\tmax GPU runs %d", node.MaxConcurrentGPURuns)
	}
	text.WriteByte('\n')
	for _, warning := range node.Warnings {
		fmt.Fprintf(text, "  Warning: %s\n", warning)
	}
}

func writeManageNodeResponse(text *strings.Builder, value transport.ManageNodeResponse) {
	if value.Node != nil {
		writeNodeLine(text, *value.Node)
	}
	for _, node := range value.Nodes {
		writeNodeLine(text, node)
	}
	if upgrade := value.Upgrade; upgrade != nil {
		fmt.Fprintf(text, "  Upgraded %s -> %s\n", upgrade.PreviousVersion, upgrade.NewVersion)
	}
	if preflight := value.Preflight; preflight != nil {
		fmt.Fprintf(text, "  Worker version %s\n  rsync version %s\n  uv version %s\n",
			preflight.WorkerVersion, preflight.RsyncVersion, preflight.UVVersion)
		for _, warning := range preflight.Warnings {
			fmt.Fprintf(text, "  Warning: %s\n", warning)
		}
	}
	if teardown := value.Teardown; teardown != nil {
		fmt.Fprintf(text, "Teardown policy %s\n  Artifacts: %d pulled, %d skipped, %d failed\n",
			teardown.Policy, len(teardown.PulledArtifacts), len(teardown.SkippedArtifacts), len(teardown.FailedArtifacts))
		for _, artifact := range teardown.PulledArtifacts {
			fmt.Fprintf(text, "  Pulled %s\n", artifact.Name)
		}
		for _, artifact := range teardown.FailedArtifacts {
			fmt.Fprintf(text, "  Failed %s: %s\n", artifact.Name, artifact.Reason)
		}
		fmt.Fprintf(text, "  Remote cleaned: %t\n", teardown.RemoteCleaned)
		if teardown.Deferred {
			fmt.Fprint(text, "  Teardown deferred")
			if teardown.DeferredStage != "" {
				fmt.Fprintf(text, " at %s", teardown.DeferredStage)
			}
			fmt.Fprintln(text)
		}
		if teardown.Error != "" {
			fmt.Fprintf(text, "  Error: %s\n", teardown.Error)
		}
		for _, warning := range teardown.Warnings {
			fmt.Fprintf(text, "  Warning: %s\n", warning)
		}
	}
}
