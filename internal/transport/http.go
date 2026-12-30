package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

func serveJSON[Response any](call func(*http.Request) (Response, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		response, err := call(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		body, err := json.Marshal(response)
		if err != nil {
			WriteError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body)
	}
}

func serveJSONRequest[Request, Response any](call func(*http.Request, Request) (Response, error)) http.HandlerFunc {
	handler := serveJSON(func(r *http.Request) (Response, error) {
		var request *Request
		var zero Response
		decoder := json.NewDecoder(r.Body)
		decoder.UseNumber()
		if err := decoder.Decode(&request); err != nil {
			return zero, fmt.Errorf("%w: decode JSON request: %w", domain.ErrInvalidArgument, err)
		}
		err := decoder.Decode(new(json.RawMessage))
		if _, ok := err.(*http.MaxBytesError); ok {
			return zero, err
		}
		if request == nil || err != io.EOF {
			return zero, fmt.Errorf("%w: expected one JSON request object", domain.ErrInvalidArgument)
		}
		switch req := any(request).(type) {
		case *SubmitPlanRequest:
			req.Spec.NormalizeMatrix()
		case *SubmitRunRequest:
			domain.NormalizeVars(req.MatrixVars)
		case *DispatchRequest:
			domain.NormalizeVars(req.Spec.MatrixVars)
		case *CompareRequest:
			domain.NormalizeVars(req.BaselineValue)
		case *CompareBatchRequest:
			domain.NormalizeVars(req.BaselineValue)
		case *ConcludeRequest:
			for _, ref := range req.MoreEvidence {
				if ref.CompareQuery != nil {
					domain.NormalizeVars(ref.CompareQuery.BaselineValue)
				}
			}
			if req.CompareQuery != nil {
				domain.NormalizeVars(req.CompareQuery.BaselineValue)
			}
		}
		return call(r, *request)
	})
	return func(w http.ResponseWriter, r *http.Request) {
		const limit = 16 << 20
		if r.ContentLength > limit {
			WriteError(w, &http.MaxBytesError{Limit: limit})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		handler(w, r)
	}
}

func serveLogs(call func(context.Context, string, LogsTailRequest) (LogsTailResponse, error)) http.HandlerFunc {
	return serveJSON(func(r *http.Request) (LogsTailResponse, error) {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return LogsTailResponse{}, fmt.Errorf("%w: invalid logs query: %v", domain.ErrInvalidArgument, err)
		}
		req := LogsTailRequest{Grep: query.Get("grep")}
		if tail := query.Get("tail"); tail != "" {
			req.TailLines, err = strconv.Atoi(tail)
			if err != nil {
				return LogsTailResponse{}, fmt.Errorf("%w: invalid tail line count: %q", domain.ErrInvalidArgument, tail)
			}
		}
		if offset := query.Get("after_offset"); offset != "" {
			req.AfterOffset, err = strconv.ParseInt(offset, 10, 64)
			if err != nil {
				return LogsTailResponse{}, fmt.Errorf("%w: invalid after_offset: %q", domain.ErrInvalidArgument, offset)
			}
		}
		return call(r.Context(), r.PathValue("runID"), req)
	})
}

func logsURL(runID string, req LogsTailRequest) string {
	query := url.Values{}
	if req.TailLines != 0 {
		query.Set("tail", strconv.Itoa(req.TailLines))
	}
	if req.Grep != "" {
		query.Set("grep", req.Grep)
	}
	if req.AfterOffset != 0 {
		query.Set("after_offset", strconv.FormatInt(req.AfterOffset, 10))
	}
	path := "/v1/runs/" + url.PathEscape(runID) + "/logs"
	if len(query) != 0 {
		path += "?" + query.Encode()
	}
	return path
}

type rpcClient struct {
	baseURL string
	client  *http.Client
}

func newRPCClient(baseURL string, client *http.Client) rpcClient {
	return rpcClient{baseURL: strings.TrimRight(baseURL, "/"), client: client}
}

func (c rpcClient) request(ctx context.Context, method, path, contentType string, body io.Reader) (*http.Response, error) {
	if _, isCloser := body.(io.ReadCloser); isCloser {
		body = io.NopCloser(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	errorBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read HTTP %d error: %w", resp.StatusCode, err)
	}
	return nil, DecodeError(resp.StatusCode, errorBody)
}

func (c rpcClient) emptyResponse(ctx context.Context, method, path, contentType string, body io.Reader) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	resp, err := c.request(ctx, method, path, contentType, body)
	if err != nil {
		return err
	}
	return drainRPCBody(ctx, cancel, resp.Body)
}

// The request context interrupts a blocked HTTP read when the drain budget expires.
func drainRPCBody(ctx context.Context, cancel context.CancelFunc, body io.ReadCloser) error {
	if body != http.NoBody && ctx.Err() == nil {
		const maxDrain = 1 << 20
		timer := time.AfterFunc(250*time.Millisecond, cancel)
		_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrain))
		timer.Stop()
	}
	return body.Close()
}

func callJSON[Response any](ctx context.Context, c rpcClient, method, path string, request any) (Response, error) {
	var response Response
	var body io.Reader
	var contentType string
	if request != nil {
		data, err := json.Marshal(request)
		if err != nil {
			return response, err
		}
		body = bytes.NewReader(data)
		contentType = "application/json"
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	resp, err := c.request(ctx, method, path, contentType, body)
	if err != nil {
		return response, err
	}
	decoder := json.NewDecoder(resp.Body)
	decoder.UseNumber()
	defer func() {
		if decoder.InputOffset() == resp.ContentLength {
			_ = resp.Body.Close()
			return
		}
		_ = drainRPCBody(ctx, cancel, resp.Body)
	}()
	err = decoder.Decode(&response)
	return response, err
}
