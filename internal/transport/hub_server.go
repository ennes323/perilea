package transport

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/ennes323/perilea/internal/domain"
)

func queryLimit(query url.Values) (int, error) {
	value := query.Get("limit")
	if value == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: invalid limit: %q", domain.ErrInvalidArgument, value)
	}
	return n, nil
}

func ledgerListRequest(r *http.Request) (LedgerListRequest, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return LedgerListRequest{}, fmt.Errorf("%w: invalid list query: %v", domain.ErrInvalidArgument, err)
	}
	req := LedgerListRequest{ExperimentName: r.PathValue("experimentName")}
	if req.ExperimentName == "" {
		req.ExperimentName = query.Get("exp")
	}
	if query.Has("include_archived") {
		req.IncludeArchived, err = strconv.ParseBool(query.Get("include_archived"))
		if err != nil {
			return req, fmt.Errorf("%w: invalid include_archived", domain.ErrInvalidArgument)
		}
	}
	req.Limit, err = queryLimit(query)
	return req, err
}

func serveLedgerList(list func(context.Context, LedgerListRequest) (LedgerListResponse, error)) http.HandlerFunc {
	return serveJSON(func(r *http.Request) (LedgerListResponse, error) {
		req, err := ledgerListRequest(r)
		if err != nil {
			return LedgerListResponse{}, err
		}
		return list(r.Context(), req)
	})
}

func NewHubHTTPHandler(h HubHandler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/experiments", serveLedgerList(h.ListExperiments))
	mux.HandleFunc("GET /v1/experiments/{experimentName}/variants", serveLedgerList(h.ListVariants))
	mux.HandleFunc("GET /v1/plans", serveLedgerList(h.ListPlans))
	mux.HandleFunc("GET /v1/health", serveJSON(func(r *http.Request) (HubHealthResponse, error) {
		return h.Health(r.Context())
	}))
	mux.HandleFunc("GET /v1/backup", serveHubStream("application/gzip", func(r *http.Request, dst io.Writer) error {
		return h.BackupHub(r.Context(), dst)
	}))
	mux.HandleFunc("POST /v1/nodes", serveJSONRequest(func(r *http.Request, req RegisterNodeRequest) (domain.Node, error) {
		return h.RegisterNode(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/nodes", serveJSON(func(r *http.Request) ([]domain.Node, error) {
		return h.ListNodes(r.Context())
	}))
	mux.HandleFunc("POST /v1/experiments", serveJSONRequest(func(r *http.Request, req UpsertExperimentRequest) (domain.Experiment, error) {
		return h.UpsertExperiment(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/experiments/{nameOrID}", serveJSON(func(r *http.Request) (domain.Experiment, error) {
		return h.GetExperiment(r.Context(), r.PathValue("nameOrID"))
	}))
	mux.HandleFunc("POST /v1/variants/snapshot", serveJSONRequest(func(r *http.Request, req SnapshotVariantRequest) (SnapshotVariantResponse, error) {
		return h.SnapshotVariant(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/experiments/{experimentName}/variants/{variantName}", serveJSON(func(r *http.Request) (domain.Variant, error) {
		return h.GetVariant(r.Context(), r.PathValue("experimentName"), r.PathValue("variantName"))
	}))
	mux.HandleFunc("POST /v1/ledger/manage", serveJSONRequest(func(r *http.Request, req ManageLedgerRequest) (ManageLedgerResponse, error) {
		return h.ManageLedger(r.Context(), req)
	}))
	mux.HandleFunc("POST /v1/runs", serveJSONRequest(func(r *http.Request, req SubmitRunRequest) (domain.Run, error) {
		return h.SubmitRun(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/runs/{runID}", serveJSON(func(r *http.Request) (domain.Run, error) {
		return h.GetRun(r.Context(), r.PathValue("runID"))
	}))
	mux.HandleFunc("POST /v1/runs/{runID}/cancel", serveJSONRequest(func(r *http.Request, req CancelRequest) (domain.Run, error) {
		return h.CancelRun(r.Context(), r.PathValue("runID"), req)
	}))
	mux.HandleFunc("GET /v1/runs/{runID}/logs", serveLogs(h.GetRunLogs))
	mux.HandleFunc("GET /v1/runs/{runID}/outputs", serveJSON(func(r *http.Request) (RunOutputsListResponse, error) {
		return h.ListRunOutputs(r.Context(), r.PathValue("runID"))
	}))
	mux.HandleFunc("GET /v1/runs/{runID}/outputs/tail", serveRunOutputTail(h.TailRunOutput))
	mux.HandleFunc("POST /v1/plans", serveJSONRequest(func(r *http.Request, req SubmitPlanRequest) (SubmitPlanResponse, error) {
		return h.SubmitPlan(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/plans/{planID}", serveJSON(func(r *http.Request) (PlanDetailResponse, error) {
		return h.GetPlan(r.Context(), r.PathValue("planID"))
	}))
	mux.HandleFunc("POST /v1/control", serveJSONRequest(func(r *http.Request, req ControlPlanRequest) (ControlPlanResponse, error) {
		return h.ControlPlan(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/events/wait", serveJSON(func(r *http.Request) (WaitEventResponse, error) {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return WaitEventResponse{}, fmt.Errorf("%w: invalid event wait query: %v", domain.ErrInvalidArgument, err)
		}
		req := WaitEventRequest{
			Payload:      query.Get("payload"),
			PlanID:       query.Get("plan_id"),
			RunID:        query.Get("run_id"),
			ExperimentID: query.Get("experiment_id"),
		}
		req.Limit, err = queryLimit(query)
		if err != nil {
			return WaitEventResponse{}, err
		}
		if afterSeq := query.Get("after_seq"); afterSeq != "" {
			req.AfterSeq, err = strconv.ParseInt(afterSeq, 10, 64)
			if err != nil {
				return WaitEventResponse{}, fmt.Errorf("%w: invalid after_seq: %q", domain.ErrInvalidArgument, afterSeq)
			}
		}
		if timeout := query.Get("timeout"); timeout != "" {
			req.TimeoutSeconds, err = strconv.Atoi(timeout)
			if err != nil {
				return WaitEventResponse{}, fmt.Errorf("%w: invalid timeout: %q", domain.ErrInvalidArgument, timeout)
			}
		}
		return h.WaitEvent(r.Context(), req)
	}))
	mux.HandleFunc("POST /v1/conclude", serveJSONRequest(func(r *http.Request, req ConcludeRequest) (ConcludeResponse, error) {
		return h.Conclude(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/brief", serveJSON(func(r *http.Request) (domain.BriefReport, error) {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return domain.BriefReport{}, fmt.Errorf("%w: invalid brief query: %v", domain.ErrInvalidArgument, err)
		}
		return h.Brief(r.Context(), BriefRequest{
			ExperimentName: query.Get("experiment"),
			VariantName:    query.Get("variant"),
			Detail:         query.Get("detail"),
			JudgmentID:     query.Get("judgment_id"),
		})
	}))
	mux.HandleFunc("POST /v1/nodes/manage", serveJSONRequest(func(r *http.Request, req ManageNodeRequest) (ManageNodeResponse, error) {
		return h.ManageNode(r.Context(), req)
	}))
	mux.HandleFunc("POST /v1/nodes/sync", serveJSONRequest(func(r *http.Request, req SyncNodeRequest) (SyncNodeResponse, error) {
		return h.SyncNode(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/status", serveJSON(func(r *http.Request) (domain.StatusSummary, error) {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return domain.StatusSummary{}, fmt.Errorf("%w: invalid status query: %v", domain.ErrInvalidArgument, err)
		}
		return h.GetStatus(r.Context(), StatusRequest{
			ExperimentName: query.Get("experiment"),
			PlanID:         query.Get("plan_id"),
			RunID:          query.Get("run_id"),
			Target:         query.Get("target"),
		})
	}))
	mux.HandleFunc("POST /v1/compare/batch", serveJSONRequest(func(r *http.Request, req CompareBatchRequest) ([]CompareBatchItem, error) {
		return h.CompareBatch(r.Context(), req)
	}))
	mux.HandleFunc("POST /v1/compare", serveJSONRequest(func(r *http.Request, req CompareRequest) (domain.CompareReport, error) {
		if planID := r.URL.Query().Get("plan_id"); planID != "" {
			req.PlanID = planID
		}
		return h.Compare(r.Context(), req)
	}))
	mux.HandleFunc("POST /v1/diff", serveJSONRequest(func(r *http.Request, req DiffRequest) (domain.DiffReport, error) {
		return h.Diff(r.Context(), req)
	}))
	mux.HandleFunc("POST /v1/artifacts/pull", serveJSONRequest(func(r *http.Request, req PullArtifactRequest) (domain.Artifact, error) {
		return h.PullArtifact(r.Context(), req)
	}))
	mux.HandleFunc("POST /v1/artifacts/pin", serveJSONRequest(func(r *http.Request, req PinArtifactRequest) (domain.Artifact, error) {
		return h.PinArtifact(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/runs/{runID}/artifacts", serveJSON(func(r *http.Request) ([]domain.Artifact, error) {
		return h.ListArtifacts(r.Context(), r.PathValue("runID"))
	}))
	mux.HandleFunc("GET /v1/runs/{runID}/artifact", serveHubStream("application/octet-stream", func(r *http.Request, dst io.Writer) error {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return fmt.Errorf("%w: invalid artifact query: %v", domain.ErrInvalidArgument, err)
		}
		name := query.Get("name")
		if name == "" {
			return fmt.Errorf("%w: missing artifact name", domain.ErrInvalidArgument)
		}
		return h.FetchArtifact(r.Context(), r.PathValue("runID"), name, dst)
	}))
	mux.HandleFunc("GET /v1/runs/{runID}/checkout", serveHubStream("application/x-tar", func(r *http.Request, dst io.Writer) error {
		return h.CheckoutRun(r.Context(), r.PathValue("runID"), dst)
	}))
	mux.HandleFunc("POST /v1/gc", serveJSONRequest(func(r *http.Request, req GCRequest) (domain.GCReport, error) {
		return h.RunGC(r.Context(), req)
	}))
	legacyRuns := serveJSON(func(r *http.Request) ([]domain.Run, error) {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid run list query: %v", domain.ErrInvalidArgument, err)
		}
		req := ListRunsRequest{
			ExperimentName: query.Get("experiment"),
			VariantName:    query.Get("variant"),
			PlanID:         query.Get("plan_id"),
			Scope:          domain.RunScope(query.Get("scope")),
			StepName:       query.Get("step"),
		}
		if value := query.Get("include_superseded"); value != "" {
			req.IncludeSuperseded, err = strconv.ParseBool(value)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid include_superseded: %q", domain.ErrInvalidArgument, value)
			}
		}
		if value := query.Get("include_scratch"); value != "" {
			req.IncludeScratch, err = strconv.ParseBool(value)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid include_scratch: %q", domain.ErrInvalidArgument, value)
			}
		}
		req.Limit, err = queryLimit(query)
		if err != nil {
			return nil, err
		}
		return h.ListRuns(r.Context(), req)
	})
	// Only the new parameters select the envelope. Legacy callers already send limit.
	runPage := serveLedgerList(h.ListRunsPage)
	mux.HandleFunc("GET /v1/runs", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Has("include_archived") || q.Has("exp") {
			runPage(w, r)
			return
		}
		legacyRuns(w, r)
	})
	mux.HandleFunc("POST /v1/workspaces/open", serveJSONRequest(func(r *http.Request, req OpenWorkspaceRequest) (OpenWorkspaceResponse, error) {
		return h.OpenWorkspace(r.Context(), req)
	}))
	mux.HandleFunc("GET /v1/workspaces", serveJSON(func(r *http.Request) (ListWorkspacesResponse, error) {
		return h.ListWorkspaces(r.Context(), r.URL.Query().Get("experiment"))
	}))
	mux.HandleFunc("POST /v1/workspaces/close", serveJSONRequest(func(r *http.Request, req CloseWorkspaceRequest) (CloseWorkspaceResponse, error) {
		return h.CloseWorkspace(r.Context(), req)
	}))
	return mux
}

func serveHubStream(contentType string, call func(*http.Request, io.Writer) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentType)
		stream := &fileResponseWriter{ResponseWriter: w}
		if err := call(r, stream); err != nil {
			if stream.started {
				// Abort the committed response so the client sees an incomplete stream.
				panic(http.ErrAbortHandler)
			}
			WriteError(w, err)
		}
	}
}
