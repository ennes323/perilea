package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"

	"github.com/ennes323/perilea/internal/domain"
)

type WorkerClient struct {
	rpc       rpcClient
	bulk      rpcClient
	closeFn   func() error
	closeOnce sync.Once
	closeErr  error
}

func NewWorkerClient(socketPath string) *WorkerClient {
	return NewWorkerClientWithHTTP(unixBaseURL, NewUnixHTTPClient(socketPath, 0))
}

func NewWorkerClientWithHTTP(baseURL string, client *http.Client) *WorkerClient {
	return newWorkerClient(baseURL, client, client, nil)
}

func newWorkerClient(baseURL string, control, bulk *http.Client, closeFn func() error) *WorkerClient {
	return &WorkerClient{
		rpc:     newRPCClient(baseURL, control),
		bulk:    newRPCClient(baseURL, bulk),
		closeFn: closeFn,
	}
}

func (c *WorkerClient) Close() error {
	c.closeOnce.Do(func() {
		c.rpc.client.CloseIdleConnections()
		if c.bulk.client != c.rpc.client {
			c.bulk.client.CloseIdleConnections()
		}
		if c.closeFn != nil {
			c.closeErr = c.closeFn()
		}
	})
	return c.closeErr
}

// Health falls back to the legacy probe only when the Worker lacks the route.
func (c *WorkerClient) Health(ctx context.Context) (WorkerHealthResponse, error) {
	health, err := callJSON[WorkerHealthResponse](ctx, c.rpc, http.MethodGet, "/v1/health", nil)
	var rpcErr *responseError
	if errors.As(err, &rpcErr) && rpcErr.status == http.StatusNotFound {
		probe, err := c.Probe(ctx)
		if err != nil {
			return WorkerHealthResponse{}, err
		}
		return WorkerHealthResponse{Status: "ok", Version: probe.Version}, nil
	}
	return health, err
}

func (c *WorkerClient) Probe(ctx context.Context) (WorkerProbe, error) {
	return callJSON[WorkerProbe](ctx, c.rpc, http.MethodGet, "/v1/probe", nil)
}

func (c *WorkerClient) Dispatch(ctx context.Context, req DispatchRequest) (DispatchResponse, error) {
	return callJSON[DispatchResponse](ctx, c.rpc, http.MethodPost, "/v1/runs/dispatch", req)
}

func (c *WorkerClient) Cancel(ctx context.Context, runID string, req CancelRequest) (CancelResponse, error) {
	return callJSON[CancelResponse](ctx, c.rpc, http.MethodPost, "/v1/runs/"+url.PathEscape(runID)+"/cancel", req)
}

func (c *WorkerClient) DeleteRunOutputs(ctx context.Context, runID string, req DeleteRunOutputsRequest) (DeleteRunOutputsResponse, error) {
	return callJSON[DeleteRunOutputsResponse](ctx, c.rpc, http.MethodPost, "/v1/runs/"+url.PathEscape(runID)+"/delete-outputs", req)
}

func (c *WorkerClient) LogsTail(ctx context.Context, runID string, req LogsTailRequest) (LogsTailResponse, error) {
	return callJSON[LogsTailResponse](ctx, c.rpc, http.MethodGet, logsURL(runID, req), nil)
}

func (c *WorkerClient) ListRunOutputs(ctx context.Context, runID string) (RunOutputsListResponse, error) {
	resp, err := callJSON[RunOutputsListResponse](ctx, c.rpc, http.MethodGet, "/v1/runs/"+url.PathEscape(runID)+"/outputs", nil)
	return resp, workerOutputError(err)
}

func (c *WorkerClient) TailRunOutput(ctx context.Context, runID string, req RunOutputTailRequest) (RunOutputTailResponse, error) {
	resp, err := callJSON[RunOutputTailResponse](ctx, c.rpc, http.MethodGet, runOutputTailURL(runID, req), nil)
	return resp, workerOutputError(err)
}

func runOutputTailURL(runID string, req RunOutputTailRequest) string {
	query := url.Values{"path": {req.Path}}
	if req.TailLines != 0 {
		query.Set("tail", strconv.Itoa(req.TailLines))
	}
	if req.MaxBytes != 0 {
		query.Set("max_bytes", strconv.Itoa(req.MaxBytes))
	}
	return "/v1/runs/" + url.PathEscape(runID) + "/outputs/tail?" + query.Encode()
}

func workerOutputError(err error) error {
	var rpcErr *responseError
	if errors.As(err, &rpcErr) && rpcErr.status == http.StatusNotFound && rpcErr.cause == nil {
		return fmt.Errorf("%w: the remote Worker does not support live output inspection; upgrade the Worker", domain.ErrPrecondition)
	}
	return err
}

func (c *WorkerClient) UploadTreeTar(ctx context.Context, treeHash string, r io.Reader) error {
	return c.upload(ctx, "/v1/cache/trees/"+url.PathEscape(treeHash), "application/x-tar", r)
}

func (c *WorkerClient) UploadBlob(ctx context.Context, sha256 string, r io.Reader) error {
	return c.upload(ctx, "/v1/cache/blobs/"+url.PathEscape(sha256), "application/octet-stream", r)
}

func (c *WorkerClient) upload(ctx context.Context, path, contentType string, r io.Reader) error {
	return c.bulk.emptyResponse(ctx, http.MethodPut, path, contentType, r)
}

func (c *WorkerClient) FetchRunFile(ctx context.Context, runID, relPath string, w io.Writer) error {
	query := url.Values{"path": {relPath}}
	path := "/v1/runs/" + url.PathEscape(runID) + "/files?" + query.Encode()
	resp, err := c.bulk.request(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = copyStream(w, resp.Body)
	return err
}

func (c *WorkerClient) PrepareEnv(ctx context.Context, envHash string, req PrepareEnvRequest) (EnvStatus, error) {
	return callJSON[EnvStatus](ctx, c.rpc, http.MethodPost, "/v1/cache/envs/"+url.PathEscape(envHash), req)
}

func (c *WorkerClient) EnvStatus(ctx context.Context, envHash string) (EnvStatus, error) {
	return callJSON[EnvStatus](ctx, c.rpc, http.MethodGet, "/v1/cache/envs/"+url.PathEscape(envHash), nil)
}

func (c *WorkerClient) PrepareDataset(ctx context.Context, name, manifestHash string) (DatasetStatus, error) {
	return callJSON[DatasetStatus](ctx, c.rpc, http.MethodPost, datasetURL(name, manifestHash)+"/prepare", nil)
}

func (c *WorkerClient) CommitDataset(ctx context.Context, name, manifestHash string, req CommitDatasetRequest) (DatasetStatus, error) {
	return callJSON[DatasetStatus](ctx, c.rpc, http.MethodPost, datasetURL(name, manifestHash)+"/commit", req)
}

func (c *WorkerClient) DeleteDataset(ctx context.Context, name, manifestHash string) error {
	return c.rpc.emptyResponse(ctx, http.MethodDelete, datasetURL(name, manifestHash), "", nil)
}

func datasetURL(name, manifestHash string) string {
	return "/v1/cache/datasets/" + url.PathEscape(name) + "/" + url.PathEscape(manifestHash)
}
