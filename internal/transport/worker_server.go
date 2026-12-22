package transport

import (
	"fmt"
	"net/http"
	"net/url"

	"github.com/ennes323/perilea/internal/domain"
)

func NewWorkerHTTPHandler(h WorkerHandler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/probe", serveJSON(func(r *http.Request) (WorkerProbe, error) {
		return h.Probe(r.Context())
	}))
	mux.HandleFunc("POST /v1/runs/dispatch", serveJSONRequest(func(r *http.Request, req DispatchRequest) (DispatchResponse, error) {
		return h.Dispatch(r.Context(), req)
	}))
	mux.HandleFunc("POST /v1/runs/{runID}/cancel", serveJSONRequest(func(r *http.Request, req CancelRequest) (CancelResponse, error) {
		return h.Cancel(r.Context(), r.PathValue("runID"), req)
	}))
	mux.HandleFunc("POST /v1/runs/{runID}/delete-outputs", serveJSONRequest(func(r *http.Request, req DeleteRunOutputsRequest) (DeleteRunOutputsResponse, error) {
		return h.DeleteRunOutputs(r.Context(), r.PathValue("runID"), req)
	}))
	mux.HandleFunc("GET /v1/runs/{runID}/logs", serveLogs(h.LogsTail))
	mux.HandleFunc("PUT /v1/cache/trees/{treeHash}", func(w http.ResponseWriter, r *http.Request) {
		if err := h.UploadTreeTar(r.Context(), r.PathValue("treeHash"), r.Body); err != nil {
			WriteError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("PUT /v1/cache/blobs/{sha256}", func(w http.ResponseWriter, r *http.Request) {
		if err := h.UploadBlob(r.Context(), r.PathValue("sha256"), r.Body); err != nil {
			WriteError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/cache/envs/{envHash}", serveJSONRequest(func(r *http.Request, req PrepareEnvRequest) (EnvStatus, error) {
		return h.PrepareEnv(r.Context(), r.PathValue("envHash"), req)
	}))
	mux.HandleFunc("GET /v1/cache/envs/{envHash}", serveJSON(func(r *http.Request) (EnvStatus, error) {
		return h.EnvStatus(r.Context(), r.PathValue("envHash"))
	}))
	mux.HandleFunc("POST /v1/cache/datasets/{name}/{manifestHash}/prepare", serveJSON(func(r *http.Request) (DatasetStatus, error) {
		return h.PrepareDataset(r.Context(), r.PathValue("name"), r.PathValue("manifestHash"))
	}))
	mux.HandleFunc("POST /v1/cache/datasets/{name}/{manifestHash}/commit", serveJSONRequest(func(r *http.Request, req CommitDatasetRequest) (DatasetStatus, error) {
		return h.CommitDataset(r.Context(), r.PathValue("name"), r.PathValue("manifestHash"), req)
	}))
	mux.HandleFunc("DELETE /v1/cache/datasets/{name}/{manifestHash}", func(w http.ResponseWriter, r *http.Request) {
		if err := h.DeleteDataset(r.Context(), r.PathValue("name"), r.PathValue("manifestHash")); err != nil {
			WriteError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/runs/{runID}/files", func(w http.ResponseWriter, r *http.Request) {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			WriteError(w, fmt.Errorf("%w: invalid file query: %v", domain.ErrInvalidArgument, err))
			return
		}
		relPath := query.Get("path")
		if relPath == "" {
			WriteError(w, fmt.Errorf("%w: missing file path", domain.ErrInvalidArgument))
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		stream := &fileResponseWriter{ResponseWriter: w}
		if err := h.FetchRunFile(r.Context(), r.PathValue("runID"), relPath, stream); err != nil {
			if stream.started {
				// The status is committed. Abort the response so the client detects truncation.
				panic(http.ErrAbortHandler)
			}
			WriteError(w, err)
		}
	})
	return mux
}

type fileResponseWriter struct {
	http.ResponseWriter
	started bool
}

func (w *fileResponseWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.started = true
	return w.ResponseWriter.Write(p)
}
