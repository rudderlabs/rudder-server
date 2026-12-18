package restapi

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

const (
	CodeTableDoesNotExist     = "ERR_TABLE_DOES_NOT_EXIST_NOT_AUTHORIZED"
	CodeSchemaDoesNotExist    = "ERR_SCHEMA_DOES_NOT_EXIST_OR_NOT_AUTHORIZED"
	CodePipeDoesNotExist      = "ERR_PIPE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED" // the table was dropped or replaced
	CodeOpenChannelInProgress = "ERR_OPEN_CHANNEL_IN_PROGRESS"
)

// Error() carries identifiers only, as it ends up in jobs' errors.
type APIError struct {
	StatusCode int
	Code       string
	// Message is free text that may quote request data: log it at debug level only.
	Message   string
	RequestID string
}

func (e *APIError) Error() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "snowflake responded with status %d", e.StatusCode)
	if e.Code != "" {
		fmt.Fprintf(&sb, ", code %s", e.Code)
	}
	if e.RequestID != "" {
		fmt.Fprintf(&sb, ", request id %s", e.RequestID)
	}
	return sb.String()
}

// The responses Snowflake's retry policy lists: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-error-handling#retry-policy
func (e *APIError) retryable() bool {
	switch {
	case e.StatusCode == http.StatusRequestTimeout,
		e.StatusCode == http.StatusTooManyRequests,
		e.StatusCode == 499,
		e.StatusCode >= http.StatusInternalServerError:
		return true
	case e.StatusCode == http.StatusNotFound && e.Code == "" && e.Message == "":
		return true // a 404 without the error response structure, e.g. HTML
	// Our choice: only our retry budget, not the 2 minutes Snowflake advises, then the next batch retries: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-error-handling#recover-a-named-channel-after-a-rest-error
	case e.Code == CodeOpenChannelInProgress:
		return true
	}
	return false
}

// Snowflake failing rather than refusing.
func IsRetryable(err error) bool {
	apiErr, ok := errors.AsType[*APIError](err)
	return ok && apiErr.retryable()
}

const maxErrorMessageBytes = 512

func newAPIError(statusCode int, body []byte) *APIError {
	apiErr := &APIError{StatusCode: statusCode}
	var parsed struct {
		Code      string `json:"code"`
		ErrorCode string `json:"error_code"`
		Message   string `json:"message"`
	}
	if jsonrs.Unmarshal(body, &parsed) == nil {
		apiErr.Code = parsed.Code
		if apiErr.Code == "" {
			apiErr.Code = parsed.ErrorCode
		}
		apiErr.Message = TruncateMessage(parsed.Message)
	}
	return apiErr
}

func TruncateMessage(message string) string {
	if len(message) <= maxErrorMessageBytes {
		return message
	}
	return strings.ToValidUTF8(message[:maxErrorMessageBytes], "") // drops the rune the cut split, if any
}
