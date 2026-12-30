package cli

import (
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
)

func writeArtifact(out io.Writer, artifact domain.Artifact, showLocations bool) {
	pin := "unpinned"
	if artifact.Pinned {
		pin = "pinned"
	}
	fmt.Fprintf(out, "%s:%s\t%s\t%d bytes\t%s", artifact.RunID, artifact.Name, artifact.ID, artifact.SizeBytes, pin)
	if showLocations {
		var kinds []string
		present := 0
		for _, location := range artifact.Locations {
			if location.State == domain.ArtifactLocationStatePresent {
				present++
				kind := string(location.LocationKind)
				if !slices.Contains(kinds, kind) {
					kinds = append(kinds, kind)
				}
			}
		}
		slices.Sort(kinds)
		availability := "unavailable/gc'd"
		if present > 0 {
			availability = strings.Join(kinds, ", ")
		}
		fmt.Fprintf(out, "\tpresent: %d (%s)", present, availability)
	}
	fmt.Fprintln(out)
}

func writeGC(out io.Writer, report domain.GCReport) {
	if report.DryRun {
		count := 0
		reclaimable := report.ReclaimableBytes
		for _, item := range report.Items {
			if item.Action == domain.GCActionWouldDel {
				count++
				if report.ReclaimableBytes == 0 {
					reclaimable += item.SizeBytes
				}
			}
		}
		fmt.Fprintf(out, "GC dry run: %d would delete, %d bytes reclaimable", count, reclaimable)
	} else {
		fmt.Fprintf(out, "GC: %d deleted, %d bytes reclaimed", report.DeletedCount, report.ReclaimedBytes)
	}
	fmt.Fprintf(out, ", %d protected, %d failed\n", report.ProtectedCount, report.FailedCount)
	for _, ref := range report.DeletedRefs {
		fmt.Fprintf(out, "Deleted ref %s\n", ref)
	}
	for _, item := range report.Items {
		target := item.Name
		if target == "" {
			target = item.ArtifactID
		}
		fmt.Fprintf(out, "%s\t%s\t%s\t", item.Action, item.Kind, item.RunID)
		if item.Kind == "run_outputs" {
			fmt.Fprintf(out, "node=%s", item.NodeID)
			switch item.Action {
			case domain.GCActionDeleted:
				fmt.Fprintf(out, "\t%d files deleted\t%d bytes reclaimed", item.DeletedFiles, item.SizeBytes)
			case domain.GCActionWouldDel:
				fmt.Fprintf(out, "\t%d bytes", item.SizeBytes)
			}
		} else {
			fmt.Fprint(out, target)
		}
		if item.GitRef != "" {
			fmt.Fprintf(out, "\t%s", item.GitRef)
		}
		if item.Path != "" {
			fmt.Fprintf(out, "\t%s", item.Path)
		}
		if item.Reason != "" {
			fmt.Fprintf(out, "\t%s", item.Reason)
		}
		fmt.Fprintln(out)
	}
}
