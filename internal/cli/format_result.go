package cli

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func (c *hubCLI) printResult(out io.Writer, result any) error {
	if c.jsonOutput {
		return json.NewEncoder(out).Encode(result)
	}
	var text strings.Builder
	switch value := result.(type) {
	case transport.HubHealthResponse:
		fmt.Fprintf(&text, "%s\t%s\t%s\n", value.Status, value.Version, value.HubHome)
		if len(value.Capabilities) > 0 {
			fmt.Fprintf(&text, "capabilities: %s\n", strings.Join(value.Capabilities, ", "))
		}
	case BackupResult:
		fmt.Fprintf(&text, "%s\t%d bytes\t%s\n", value.Path, value.SizeBytes, value.SHA256)
	case domain.Node:
		writeNodeLine(&text, value)
	case []domain.Node:
		for _, node := range value {
			writeNodeLine(&text, node)
		}
	case domain.Experiment:
		fmt.Fprintf(&text, "%s\t%s\n", value.DisplayName(), value.ID)
		writeInitialName(&text, value.Name, value.CurrentName)
	case transport.SnapshotVariantResponse:
		fmt.Fprintf(&text, "%s\t%d\t%s\n", value.Variant.DisplayName(), value.Variant.Revision, value.Variant.SnapshotCommit)
		writeInitialName(&text, value.Variant.Name, value.Variant.CurrentName)
		if value.Snapshot.DiffStat != "" {
			fmt.Fprintln(&text, strings.TrimRight(value.Snapshot.DiffStat, "\n"))
		}
		writeSource(&text, value.SourceWorktree, value.SourceCommit, value.Dirty)
	case transport.LedgerListResponse:
		if len(value.Items) == 0 {
			fmt.Fprintln(&text, "No entries")
		}
		for _, item := range value.Items {
			fmt.Fprint(&text, item.ID)
			for _, field := range []struct{ key, value string }{
				{"name", cmp.Or(item.CurrentName, item.Name)}, {"experiment", item.ExperimentID}, {"status", item.Status},
				{"scope", string(item.Scope)}, {"step", item.StepName}, {"variant", item.VariantID}, {"plan", item.CreatedByPlanID},
			} {
				if field.value != "" {
					fmt.Fprintf(&text, "\t%s=%s", field.key, field.value)
				}
			}
			if item.Revision != 0 {
				fmt.Fprintf(&text, "\trevision=%d", item.Revision)
			}
			if item.ArchivedAt != nil {
				fmt.Fprint(&text, "\tarchived")
			}
			fmt.Fprintln(&text)
		}
		if value.Truncated {
			fmt.Fprintln(&text, "Results truncated. Increase --limit or use --limit 0 for all entries.")
		}
	case transport.ManageLedgerResponse:
		kind, initial, current := "experiment", "", ""
		if exp := value.Experiment; exp != nil {
			initial, current = exp.Name, exp.CurrentName
		}
		if variant := value.Variant; variant != nil {
			kind, initial, current = "variant", variant.Name, variant.CurrentName
		}
		fmt.Fprintf(&text, "%s\t%s\t%s", value.Action, kind, cmp.Or(current, initial))
		if !value.Changed {
			fmt.Fprint(&text, "\tunchanged")
		}
		fmt.Fprintln(&text)
		writeInitialName(&text, initial, current)
	case domain.Run:
		fmt.Fprintf(&text, "%s\t%s\n", value.ID, value.Status)
		writeSource(&text, value.SourceWorktree, value.SourceCommit, value.Dirty)
		for _, warning := range value.Warnings {
			fmt.Fprintf(&text, "  Warning: %s\n", warning)
		}
	case transport.OpenWorkspaceResponse:
		ws := value.Workspace
		fmt.Fprintf(&text, "%s/%s\t%s\n", ws.ExperimentName, ws.VariantName, ws.Path)
		fmt.Fprintf(&text, "head_commit: %s\n", ws.HeadCommit)
		if ws.Locked && ws.LockReason != "" {
			fmt.Fprintf(&text, "locked: true (%s)\n", ws.LockReason)
		} else {
			fmt.Fprintf(&text, "locked: %t\n", ws.Locked)
		}
		fmt.Fprintf(&text, "dirty: %t\n", ws.Dirty)
	case transport.ListWorkspacesResponse:
		if len(value.Workspaces) == 0 {
			fmt.Fprintf(&text, "no workspaces for %s\n", value.ExperimentName)
		}
		for _, ws := range value.Workspaces {
			var flags []string
			if ws.Locked {
				flags = append(flags, "locked")
			}
			if ws.Dirty {
				flags = append(flags, "dirty")
			}
			if ws.Missing {
				flags = append(flags, "missing")
			}
			state := "-"
			if len(flags) > 0 {
				state = strings.Join(flags, ",")
			}
			fmt.Fprintf(&text, "%s\t%s\t%s\t%s\n", ws.VariantName, ws.Path, ws.HeadCommit, state)
		}
	case transport.CloseWorkspaceResponse:
		ws := value.Workspace
		state := "closed"
		if !value.Closed {
			state = "not closed"
		}
		fmt.Fprintf(&text, "%s\t%s/%s\t%s\n", state, ws.ExperimentName, ws.VariantName, ws.Path)
	case transport.RunOutputsListResponse:
		writeOutputNotice(&text, value.Source, value.NonEvidence, value.Truncated)
		slices.Sort(value.Files)
		for _, path := range value.Files {
			fmt.Fprintln(&text, path)
		}
		for _, warning := range value.Warnings {
			fmt.Fprintf(&text, "Warning: %s\n", warning)
		}
	case transport.RunOutputTailResponse:
		_, err := io.WriteString(out, value.Content)
		return err
	case transport.LogsTailResponse:
		if len(value.Lines) > 0 {
			_, err := fmt.Fprintln(out, strings.Join(value.Lines, "\n"))
			return err
		}
	case transport.SubmitPlanResponse:
		status := string(value.Plan.Status)
		if value.DryRun {
			status = "dry-run"
		}
		scratchTag := ""
		if isScratchPlan(value.Plan) {
			scratchTag = "\tscratch"
		}
		fmt.Fprintf(&text, "%s\t%s%s\tcreated %d\treused %d\tpending %d\n",
			value.Plan.ID, status, scratchTag, value.CreatedCount, value.ReusedCount, value.PendingDownstreamCount)
		for _, warning := range value.Warnings {
			fmt.Fprintf(&text, "  Warning: %s\n", warning)
		}
		if value.DesignVerification != nil {
			writeDesignVerification(&text, value.DesignVerification, value.CurrentNames, hasArms(value.Plan))
		}
	case transport.PlanDetailResponse:
		scratchTag := ""
		if isScratchPlan(value.Plan) {
			scratchTag = "\tscratch"
		}
		fmt.Fprintf(&text, "%s\t%s%s\n", value.Plan.ID, value.Plan.Status, scratchTag)
		writeMaxRetries(&text, value.Plan)
		writeSlots(&text, value.Slots)
		if value.DesignVerification != nil {
			writeDesignVerification(&text, value.DesignVerification, value.CurrentNames, hasArms(value.Plan))
		}
	case transport.ControlPlanResponse:
		if value.Plan != nil {
			fmt.Fprintf(&text, "%s\t%s\n", value.Plan.ID, value.Plan.Status)
		}
		if value.Run != nil {
			fmt.Fprintf(&text, "%s\t%s\n", value.Run.ID, value.Run.Status)
		}
	case transport.WaitEventResponse:
		for _, event := range value.Events {
			fmt.Fprintf(&text, "%d\t%s\t%s\t%s", event.Seq, event.Type, event.PlanID, event.RunID)
			if len(event.Payload) > 0 && string(event.Payload) != "null" {
				fmt.Fprintf(&text, "\t%s", event.Payload)
			}
			fmt.Fprintln(&text)
		}
		fmt.Fprintf(&text, "last sequence %d\tterminal %t", value.LastSeq, value.Terminal)
		if value.HasMore {
			fmt.Fprint(&text, "\thas_more true")
		}
		fmt.Fprintln(&text)
	case transport.ConcludeResponse:
		if value.Experiment != nil {
			fmt.Fprintf(&text, "Experiment %s updated\n", value.Experiment.DisplayName())
		}
		if value.Variant != nil {
			fmt.Fprintf(&text, "Variant %s@r%d updated\n", value.Variant.DisplayName(), value.Variant.Revision)
		}
		if record := value.Record; record != nil {
			fmt.Fprintf(&text, "Judgment %s", record.ID)
			if value.Existed {
				fmt.Fprint(&text, " (already recorded by an earlier request)")
			}
			fmt.Fprintln(&text)
			writeField(&text, "  ", "Decision", record.Decision)
			writeField(&text, "  ", "Plan", record.PlanID)
			writeField(&text, "  ", "Transition", string(record.Transition))
			writeField(&text, "  ", "Supersedes", record.SupersedesJudgmentID)
			writeField(&text, "  ", "Evidence status", string(record.EvidenceStatus))
			writeField(&text, "  ", "Evidence ID", record.EvidenceID)
			for _, ev := range record.MoreEvidence {
				writeField(&text, "  ", "Additional evidence", ev.EvidenceID)
			}
			for _, pinned := range record.PinnedArtifacts {
				writeField(&text, "  ", "Pinned", pinned.RunID+":"+pinned.Name)
			}
		}
	case transport.ManageNodeResponse:
		writeManageNodeResponse(&text, value)
	case NodeUpgradeBatchResult:
		if len(value.Results) == 0 && len(value.Failures) == 0 {
			fmt.Fprintln(&text, "No persistent remote nodes to upgrade")
		}
		for _, item := range value.Results {
			writeManageNodeResponse(&text, item)
		}
	case transport.SyncNodeResponse:
		fmt.Fprintf(&text, "Sync %s\n", value.ExperimentName)
		for _, node := range value.Results {
			envStatus := node.EnvStatus
			if envStatus == transport.EnvStatusAwaitingVariant {
				envStatus = "awaiting variant snapshot"
			}
			if node.OK {
				fmt.Fprintf(&text, "%s: synced (environment %s, %d datasets, %d base weights)\n",
					node.NodeName, envStatus, len(node.DatasetManifests), node.BaseWeightsSynced)
			} else {
				fmt.Fprintf(&text, "%s: failed: %s\n", node.NodeName, node.Error)
				if node.EnvStatus == transport.EnvStatusAwaitingVariant {
					fmt.Fprintf(&text, "  Environment %s\n", envStatus)
				}
			}
			if len(node.EnvHashes) > 1 {
				fmt.Fprintf(&text, "  Environment hashes %s\n", strings.Join(node.EnvHashes, ", "))
			} else if node.EnvHash != "" {
				fmt.Fprintf(&text, "  Environment hash %s\n", node.EnvHash)
			}
			for _, dataset := range node.Datasets {
				fmt.Fprintf(&text, "  %s: %s (%d files, %d bytes transferred)",
					dataset.Name, dataset.Status, dataset.FilesTransferred, dataset.BytesTransferred)
				if dataset.Error != "" {
					fmt.Fprintf(&text, ": %s", dataset.Error)
				}
				fmt.Fprintln(&text)
			}
			for _, warning := range node.Warnings {
				fmt.Fprintf(&text, "  Warning: %s\n", warning)
			}
		}
	case domain.StatusSummary:
		writeStatus(&text, value)
		if value.DesignVerification != nil {
			armPlan := value.PlanDetail != nil && hasArms(*value.PlanDetail)
			writeDesignVerification(&text, value.DesignVerification, value.CurrentNames, armPlan)
		}
	case domain.BriefReport:
		writeBrief(&text, value)
	case []transport.CompareBatchItem:
		for _, item := range value {
			if err := writeCompare(&text, item.Report); err != nil {
				return err
			}
		}
	case domain.CompareReport:
		return writeCompare(out, value)
	case domain.DiffReport:
		fmt.Fprintf(&text, "%s → %s\n", value.FromRef, value.ToRef)
		if value.Stat != "" {
			fmt.Fprintln(&text, strings.TrimRight(value.Stat, "\n"))
		}
		for _, entry := range value.ConfigDiffs {
			fmt.Fprintf(&text, "%s: %q → %q\n", entry.Field, entry.Left, entry.Right)
		}
		if value.Patch != "" {
			fmt.Fprintln(&text, strings.TrimRight(value.Patch, "\n"))
		}
	case checkoutResult:
		fmt.Fprintf(&text, "Checked out %s to %s (%d files)\n", value.RunID, value.Dir, value.FilesExtracted)
	case domain.Artifact:
		writeArtifact(&text, value, len(value.Locations) > 0)
	case []domain.Artifact:
		if len(value) == 0 {
			fmt.Fprintln(&text, "No artifacts")
		}
		for _, artifact := range value {
			writeArtifact(&text, artifact, true)
		}
	case artifactFetchResult:
		fmt.Fprintf(&text, "Fetched %s:%s to %s\n", value.RunID, value.Name, value.Path)
	case domain.GCReport:
		writeGC(&text, value)
	default:
		return fmt.Errorf("no text format for %T", result)
	}
	if text.Len() == 0 {
		return nil
	}
	_, err := io.WriteString(out, text.String())
	return err
}

func writeOutputNotice(out io.Writer, source string, nonEvidence, truncated bool) {
	fmt.Fprintf(out, "Source: %s", source)
	if nonEvidence {
		fmt.Fprint(out, " (non-evidence)")
	}
	if truncated {
		fmt.Fprint(out, " [truncated]")
	}
	fmt.Fprintln(out)
}
