package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/gitstore"
	"github.com/ennes323/perilea/internal/store"
	"github.com/ennes323/perilea/internal/transport"
)

// Read one extra row to distinguish a complete page from a truncated one.
// The store treats a negative SQL limit as unbounded.
func lookaheadLimit(limit int) int {
	if limit <= 0 || limit == math.MaxInt {
		return -1
	}
	return limit + 1
}

func ledgerPage[T any](rows []T, err error, limit int, project func(T) transport.LedgerItem) (transport.LedgerListResponse, error) {
	if err != nil {
		return transport.LedgerListResponse{}, err
	}
	truncated := limit > 0 && len(rows) > limit
	if truncated {
		rows = rows[:limit]
	}
	items := make([]transport.LedgerItem, len(rows))
	for i, row := range rows {
		items[i] = project(row)
	}
	return transport.LedgerListResponse{Items: items, Truncated: truncated}, nil
}

func (h *Hub) ListExperiments(ctx context.Context, req transport.LedgerListRequest) (transport.LedgerListResponse, error) {
	if req.Limit < 0 {
		return transport.LedgerListResponse{}, fmt.Errorf("%w: negative limit", domain.ErrInvalidArgument)
	}
	rows, err := h.store.ListExperimentsLimited(ctx, req.IncludeArchived, lookaheadLimit(req.Limit))
	return ledgerPage(rows, err, req.Limit, func(e domain.Experiment) transport.LedgerItem {
		return transport.LedgerItem{ID: e.ID, Name: e.Name, CurrentName: e.CurrentName, CreatedAt: e.CreatedAt, ArchivedAt: e.ArchivedAt}
	})
}

func (h *Hub) listExperiment(ctx context.Context, req transport.LedgerListRequest) (domain.Experiment, error) {
	if req.Limit < 0 {
		return domain.Experiment{}, fmt.Errorf("%w: negative limit", domain.ErrInvalidArgument)
	}
	if req.ExperimentName == "" {
		return domain.Experiment{}, nil
	}
	return h.store.GetExperimentByName(ctx, req.ExperimentName)
}

func (h *Hub) ListVariants(ctx context.Context, req transport.LedgerListRequest) (transport.LedgerListResponse, error) {
	if req.ExperimentName == "" {
		return transport.LedgerListResponse{}, fmt.Errorf("%w: experiment name is required", domain.ErrInvalidArgument)
	}
	exp, err := h.listExperiment(ctx, req)
	if err != nil {
		return transport.LedgerListResponse{}, err
	}
	if !req.IncludeArchived && exp.ArchivedAt != nil {
		return transport.LedgerListResponse{Items: []transport.LedgerItem{}}, nil
	}
	rows, err := h.store.ListVariantsLimited(ctx, exp.ID, req.IncludeArchived, lookaheadLimit(req.Limit))
	return ledgerPage(rows, err, req.Limit, func(v domain.Variant) transport.LedgerItem {
		return transport.LedgerItem{ID: v.ID, ExperimentID: v.ExperimentID, Name: v.Name, CurrentName: v.CurrentName, Revision: v.Revision, CreatedAt: v.CreatedAt, ArchivedAt: v.ArchivedAt}
	})
}

func (h *Hub) ListPlans(ctx context.Context, req transport.LedgerListRequest) (transport.LedgerListResponse, error) {
	exp, err := h.listExperiment(ctx, req)
	if err != nil {
		return transport.LedgerListResponse{}, err
	}
	rows, err := h.store.ListPlanIndex(ctx, exp.ID, req.IncludeArchived, lookaheadLimit(req.Limit))
	return ledgerPage(rows, err, req.Limit, func(p domain.Plan) transport.LedgerItem {
		item := transport.LedgerItem{ID: p.ID, ExperimentID: p.ExperimentID, Name: p.Name, Status: string(p.Status), CreatedAt: p.CreatedAt}
		var marker struct {
			Scratch bool `json:"hub_scratch"`
		}
		if len(p.Spec) > 0 && json.Unmarshal(p.Spec, &marker) == nil && marker.Scratch {
			item.Scope = domain.RunScopeScratch
		}
		return item
	})
}

func (h *Hub) ListRunsPage(ctx context.Context, req transport.LedgerListRequest) (transport.LedgerListResponse, error) {
	exp, err := h.listExperiment(ctx, req)
	if err != nil {
		return transport.LedgerListResponse{}, err
	}
	rows, err := h.store.ListRunsFiltered(ctx, store.RunFilter{ExperimentID: exp.ID, ExcludeArchived: !req.IncludeArchived,
		IncludeScratch: true, IncludeSuperseded: true, Limit: lookaheadLimit(req.Limit)})
	return ledgerPage(rows, err, req.Limit, func(r domain.Run) transport.LedgerItem {
		return transport.LedgerItem{ID: r.ID, ExperimentID: r.ExperimentID, Status: string(r.Status), Scope: r.Scope, StepName: r.StepName,
			VariantID: r.VariantID, CreatedByPlanID: r.CreatedByPlanID, CreatedAt: r.CreatedAt}
	})
}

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

// Display-only annotations must never infer a target from a note, metric,
// command, step or arm label that happens to match a ledger name.
type displayedTargets struct {
	experiment string
	variants   map[string]bool
}

func newTargets(experiment string) displayedTargets {
	return displayedTargets{experiment, make(map[string]bool)}
}

func (t displayedTargets) design(v *domain.PlanDesignVerification, arms bool) {
	if v == nil {
		return
	}
	if !arms {
		t.variants[v.Baseline] = true
	}
	for _, f := range v.Findings {
		t.variants[f.VariantName] = true
	}
	for _, o := range v.Observations {
		t.variants[o.VariantName] = true
	}
	for _, a := range v.AcceptanceResults {
		t.variants[a.VariantName] = true
	}
}

func reportCurrentNames(ctx context.Context, st *store.Store, exp domain.Experiment, shown displayedTargets) (*domain.CurrentNames, error) {
	variants, err := st.ListVariants(ctx, exp.ID, true)
	if err != nil {
		return nil, err
	}
	names := &domain.CurrentNames{}
	if exp.CurrentName != "" && shown.experiment == exp.Name {
		names.Experiment = exp.CurrentName
	}
	for _, v := range variants {
		if v.CurrentName != "" && shown.variants[v.Name] {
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
