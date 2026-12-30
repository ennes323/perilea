package transport

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/ennes323/perilea/internal/domain"
)

type ErrorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

var domainErrors = []struct {
	cause  error
	status int
	code   string
}{
	{domain.ErrInvalidArgument, http.StatusBadRequest, "invalid_argument"},
	{domain.ErrNotFound, http.StatusNotFound, "not_found"},
	{domain.ErrPrecondition, http.StatusPreconditionFailed, "failed_precondition"},
	{domain.ErrDirtyWorktree, http.StatusConflict, "dirty_worktree"},
	{domain.ErrConflict, http.StatusConflict, "conflict"},
	{domain.ErrSnapshotGuard, http.StatusUnprocessableEntity, "snapshot_guard"},
}

// DescribeError uses the same error codes for RPC and one-shot CLI failures.
func DescribeError(err error) (ErrorResponse, int) {
	response := ErrorResponse{Code: "internal", Message: err.Error()}
	status := http.StatusInternalServerError
	for _, entry := range domainErrors {
		if errors.Is(err, entry.cause) {
			response.Code = entry.code
			status = entry.status
			break
		}
	}
	var overflow *http.MaxBytesError
	if errors.As(err, &overflow) {
		status = http.StatusRequestEntityTooLarge
		response = ErrorResponse{Code: "invalid_argument", Message: fmt.Sprintf("JSON request too large (limit %d bytes)", overflow.Limit)}
	}
	return response, status
}

func WriteError(w http.ResponseWriter, err error) {
	response, status := DescribeError(err)
	body, _ := json.Marshal(response)
	body = append(body, '\n')
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type responseError struct {
	status  int
	message string
	cause   error
}

func (e *responseError) Error() string { return e.message }

func (e *responseError) Unwrap() error { return e.cause }

// IsResponseError reports whether the peer returned an HTTP error response.
func IsResponseError(err error) bool {
	var response *responseError
	return errors.As(err, &response)
}

func DecodeError(statusCode int, body []byte) error {
	var response ErrorResponse
	if err := json.Unmarshal(body, &response); err != nil || response.Message == "" {
		response.Message = fmt.Sprintf("RPC returned HTTP %d %s", statusCode, http.StatusText(statusCode))
	}
	for _, entry := range domainErrors {
		if (statusCode == entry.status || statusCode == http.StatusRequestEntityTooLarge && entry.cause == domain.ErrInvalidArgument) && response.Code == entry.code {
			return &responseError{status: statusCode, message: response.Message, cause: entry.cause}
		}
	}
	return &responseError{status: statusCode, message: response.Message}
}
