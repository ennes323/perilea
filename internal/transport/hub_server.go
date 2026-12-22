package transport

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/ennes323/perilea/internal/domain"
)

func NewHubHTTPHandler(h HubHandler) http.Handler {
	mux := http.NewServeMux()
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
			PlanID:       query.Get("plan_id"),
			RunID:        query.Get("run_id"),
			ExperimentID: query.Get("experiment_id"),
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
	mux.HandleFunc("GET /v1/runs", serveJSON(func(r *http.Request) ([]domain.Run, error) {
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
		if value := query.Get("limit"); value != "" {
			req.Limit, err = strconv.Atoi(value)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid limit: %q", domain.ErrInvalidArgument, value)
			}
		}
		return h.ListRuns(r.Context(), req)
	}))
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
