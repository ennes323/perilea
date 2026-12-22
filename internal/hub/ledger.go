package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/gitstore"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

// refuseOldName refuses a write that names a target by one of its earlier names.
func refuseOldName(kind, requested, current string) error {
	if requested != current {
		return fmt.Errorf("%w: %s %q was renamed to %q; use the current name", domain.ErrPrecondition, kind, requested, current)
	}
	return nil
}

func refuseArchived(kind, name string, archivedAt *time.Time) error {
	if archivedAt != nil {
		return fmt.Errorf("%w: %s %q is archived; unarchive it first", domain.ErrPrecondition, kind, name)
	}
	return nil
}

// currentExperiment resolves a name for a write that an archived experiment allows.
func (h *Hub) currentExperiment(ctx context.Context, name string) (domain.Experiment, error) {
	exp, err := h.store.GetExperimentByName(ctx, name)
	if err == nil {
		err = refuseOldName("experiment", name, exp.DisplayName())
	}
	return exp, err
}

// writableExperiment resolves a name for a write or for new work in the experiment.
func (h *Hub) writableExperiment(ctx context.Context, name string) (domain.Experiment, error) {
	exp, err := h.currentExperiment(ctx, name)
	if err == nil {
		err = refuseArchived("experiment", exp.DisplayName(), exp.ArchivedAt)
	}
	return exp, err
}

func (h *Hub) currentVariant(ctx context.Context, exp domain.Experiment, name string) (domain.Variant, error) {
	variant, err := h.store.GetVariantByName(ctx, exp.ID, name)
	if err == nil {
		err = refuseOldName("variant", name, variant.DisplayName())
	}
	return variant, err
}

func (h *Hub) writableVariant(ctx context.Context, exp domain.Experiment, name string) (domain.Variant, error) {
	variant, err := h.currentVariant(ctx, exp, name)
	if err == nil {
		err = refuseArchived("variant", variant.DisplayName(), variant.ArchivedAt)
	}
	return variant, err
}

func (h *Hub) ManageLedger(ctx context.Context, req transport.ManageLedgerRequest) (transport.ManageLedgerResponse, error) {
	response := transport.ManageLedgerResponse{Action: req.Action}
	switch req.Action {
	case transport.LedgerActionRename, transport.LedgerActionArchive, transport.LedgerActionUnarchive, transport.LedgerActionDelete:
	default:
		return response, fmt.Errorf("%w: unknown ledger action %q", domain.ErrInvalidArgument, req.Action)
	}
	h.lifecycleMu.Lock()
	defer h.lifecycleMu.Unlock()
	exp, err := h.currentExperiment(ctx, req.ExperimentName)
	if err != nil {
		return response, err
	}
	if req.VariantName != "" {
		return h.manageVariant(ctx, req, exp)
	}
	if req.Action == transport.LedgerActionRename || req.Action == transport.LedgerActionDelete {
		if err := h.refuseOpenWorkspace(ctx, exp, fmt.Sprintf("experiment %q", exp.DisplayName()), string(req.Action), func(string) bool { return true }); err != nil {
			return response, err
		}
	}
	switch req.Action {
	case transport.LedgerActionRename:
		exp, response.Changed, err = h.store.RenameExperiment(ctx, exp.ID, req.NewName)
	case transport.LedgerActionArchive:
		exp, response.Changed, err = h.store.ArchiveExperiment(ctx, exp.ID, h.cfg.Clock().UTC())
	case transport.LedgerActionUnarchive:
		exp, response.Changed, err = h.store.UnarchiveExperiment(ctx, exp.ID)
	case transport.LedgerActionDelete:
		exp, err = h.store.DeleteExperiment(ctx, exp.ID)
		response.Changed = err == nil
	}
	if err != nil {
		return response, err
	}
	response.Experiment = &exp
	return response, nil
}

func (h *Hub) manageVariant(ctx context.Context, req transport.ManageLedgerRequest, exp domain.Experiment) (transport.ManageLedgerResponse, error) {
	response := transport.ManageLedgerResponse{Action: req.Action}
	variant, err := h.currentVariant(ctx, exp, req.VariantName)
	if err != nil {
		return response, err
	}
	if req.Action == transport.LedgerActionRename || req.Action == transport.LedgerActionDelete {
		// A workspace can be open under a name that no variant has yet.
		uses := func(name string) bool {
			return name == variant.DisplayName() || (req.Action == transport.LedgerActionRename && name == req.NewName)
		}
		if err := h.refuseOpenWorkspace(ctx, exp, fmt.Sprintf("variant %q", variant.DisplayName()), string(req.Action), uses); err != nil {
			return response, err
		}
	}
	switch req.Action {
	case transport.LedgerActionRename:
		variant, response.Changed, err = h.store.RenameVariant(ctx, variant.ID, req.NewName)
	case transport.LedgerActionArchive:
		variant, response.Changed, err = h.store.ArchiveVariant(ctx, variant.ID, h.cfg.Clock().UTC())
	case transport.LedgerActionUnarchive:
		variant, response.Changed, err = h.store.UnarchiveVariant(ctx, variant.ID)
	case transport.LedgerActionDelete:
		variant, err = h.store.DeleteVariant(ctx, variant.ID)
		response.Changed = err == nil
	}
	if err != nil {
		return response, err
	}
	response.Variant = &variant
	return response, nil
}

// refuseOpenWorkspace fails when a workspace of exp is open under a variant name that uses selects.
// The caller holds lifecycleMu, so no workspace opens or closes meanwhile. Workspace records
// carry the names at open time, which are current names because a rename waits for the close.
func (h *Hub) refuseOpenWorkspace(ctx context.Context, exp domain.Experiment, target, action string, uses func(string) bool) error {
	if _, err := os.Stat(exp.RepoPath); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if inside, err := gitstore.InsideGitRepository(ctx, exp.RepoPath); err != nil || !inside {
		return err
	}
	records, err := h.git.ListWorktrees(ctx, exp.RepoPath)
	if err != nil {
		return err
	}
	for _, rec := range records {
		if rec.ExperimentName == exp.DisplayName() && uses(rec.VariantName) {
			return fmt.Errorf("%w: cannot %s %s while workspace %s/%s is open at %s; close it first",
				domain.ErrPrecondition, action, target, rec.ExperimentName, rec.VariantName, rec.Path)
		}
	}
	return nil
}

// reportCurrentNames maps the initial names that report shows to the current names of renamed
// targets of exp. A target counts when its initial name is a string anywhere in the report, at
// any depth. It returns nil when no such target is renamed, so the report JSON stays as before.
func reportCurrentNames(ctx context.Context, st *store.Store, exp domain.Experiment, report any) (*domain.CurrentNames, error) {
	variants, err := st.ListVariants(ctx, exp.ID, true)
	if err != nil {
		return nil, err
	}
	if exp.CurrentName == "" && !slices.ContainsFunc(variants, func(v domain.Variant) bool { return v.CurrentName != "" }) {
		return nil, nil
	}
	data, err := json.Marshal(report)
	if err != nil {
		return nil, err
	}
	var decoded any
	if err := json.Unmarshal(data, &decoded); err != nil {
		return nil, err
	}
	shown := make(map[string]bool)
	var walk func(any)
	walk = func(value any) {
		switch value := value.(type) {
		case string:
			shown[value] = true
		case []any:
			for _, item := range value {
				walk(item)
			}
		case map[string]any:
			for _, item := range value {
				walk(item)
			}
		}
	}
	walk(decoded)
	names := &domain.CurrentNames{}
	if exp.CurrentName != "" && shown[exp.Name] {
		names.Experiment = exp.CurrentName
	}
	for _, v := range variants {
		if v.CurrentName != "" && shown[v.Name] {
			if names.Variants == nil {
				names.Variants = make(map[string]string)
			}
			names.Variants[v.Name] = v.CurrentName
		}
	}
	if names.Experiment == "" && names.Variants == nil {
		return nil, nil
	}
	return names, nil
}
