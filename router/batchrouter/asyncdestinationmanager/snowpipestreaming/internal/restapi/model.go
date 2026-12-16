package restapi

import (
	"fmt"
	"net/http"
	"runtime"
	"strings"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// Error codes returned by the Snowpipe Streaming HP REST API that callers act on.
const (
	CodeTableDoesNotExist   = "ERR_TABLE_DOES_NOT_EXIST_NOT_AUTHORIZED"
	CodeSchemaDoesNotExist  = "ERR_SCHEMA_DOES_NOT_EXIST_OR_NOT_AUTHORIZED"
	CodePipeDoesNotExist    = "ERR_PIPE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED" // the table was dropped or replaced
	CodeRequestBodyTooLarge = "REQUEST_BODY_TOO_LARGE"
	// CodeOpenChannelInProgress answers an open while an earlier open of the same channel is still running, e.g. one
	// whose response was lost. Snowflake asks for it to be retried.
	CodeOpenChannelInProgress = "ERR_OPEN_CHANNEL_IN_PROGRESS"
)

// ChannelStatusSuccess is the status code of a healthy channel.
const ChannelStatusSuccess = "SUCCESS"

const (
	// defaultPipeSuffix names a table's default pipe, <table>-STREAMING, as Snowflake's Kafka connector does
	// (https://github.com/snowflakedb/snowflake-kafka-connector/blob/af8701d234c04f02f85d7b74aab75707a91543e7/src/main/java/com/snowflake/kafka/connector/Constants.java#L4).
	defaultPipeSuffix = "-STREAMING"
	// maxRequestBodyBytes is Snowflake's hard cap on an append request's body: 4 MB after compression
	// (https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-limitations#named-channel-limits).
	maxRequestBodyBytes = 4_000_000
	contentTypeNDJSON   = "application/x-ndjson"
	contentTypeJSON     = "application/json"
	// headerSnowflakeAuthorizationToken names the kind of bearer token, as Snowflake's Java ingest SDK sends it
	// (RequestBuilder.SF_HEADER_AUTHORIZATION_TOKEN_TYPE, https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/connection/RequestBuilder.java#L119-L122).
	headerSnowflakeAuthorizationToken = "X-Snowflake-Authorization-Token-Type"
	// headerUncompressedContentLength is an append's uncompressed body size, as Snowflake's Openflow connector sends it
	// (https://github.com/snowflakedb/snowflake-openflow-components/blob/ec9be32bc450490ad7d25ca1ce66f64a94f807e8/snowflake-openflow-snowpipe-streaming-bundle/snowflake-openflow-snowpipe-streaming-client/src/main/java/net/snowflake/openflow/components/snowpipe/streaming/StandardStreamingChannelClient.java#L232).
	headerUncompressedContentLength = "X-Snowflake-Uncompressed-Content-Length"
)

// userAgent identifies the client to Snowflake.
var userAgent = "RudderStack-Server (snowpipe-streaming-hp; " + runtime.Version() + ")"

type (
	// PipeRef identifies a pipe. Every table has a default pipe named <TABLE>-STREAMING, which Snowflake creates on first use.
	PipeRef struct {
		Database string
		Schema   string
		Pipe     string
	}

	// ChannelRef identifies a channel on a pipe. Channel names are case-sensitive.
	ChannelRef struct {
		PipeRef
		Channel string
	}

	// ChannelStatus is the status of a channel, as returned by open channel and bulk channel status.
	ChannelStatus struct {
		ChannelName                string  `json:"channel_name"`
		ChannelStatusCode          string  `json:"channel_status_code"`
		DatabaseName               string  `json:"database_name"`
		SchemaName                 string  `json:"schema_name"`
		PipeName                   string  `json:"pipe_name"`
		LastCommittedOffsetToken   *string `json:"last_committed_offset_token"`
		RowsInserted               int64   `json:"rows_inserted"`
		RowsParsed                 int64   `json:"rows_parsed"`
		RowsErrorCount             int64   `json:"rows_error_count"`
		LastErrorOffsetUpperBound  *string `json:"last_error_offset_upper_bound"`
		LastErrorMessage           *string `json:"last_error_message"`
		LastErrorTimestampMs       *int64  `json:"last_error_timestamp"`
		CreatedOnMs                int64   `json:"created_on_ms"`
		SnowflakeAvgProcessingTime *int64  `json:"snowflake_avg_processing_latency_ms"`
	}

	// OpenChannelResponse is the response of opening (or reopening) a channel.
	OpenChannelResponse struct {
		NextContinuationToken string        `json:"next_continuation_token"`
		ChannelStatus         ChannelStatus `json:"channel_status"`
	}

	// AppendRowsRequest is one append to a channel.
	AppendRowsRequest struct {
		// ContinuationToken must be the latest token returned for the channel: an older token makes Snowflake
		// silently drop the rows while still answering 200.
		ContinuationToken string
		StartOffsetToken  string
		EndOffsetToken    string
		// Body is zstd-compressed NDJSON, at most 4 MB. See [Stream].
		Body []byte
		// RawBytes is the body's uncompressed size, if known; 0 sends no size.
		RawBytes int
	}

	// AppendRowsResponse is the response of appending rows to a channel.
	AppendRowsResponse struct {
		NextContinuationToken string `json:"next_continuation_token"`
	}

	bulkChannelStatusRequest struct {
		ChannelNames []string `json:"channel_names"`
	}

	bulkChannelStatusResponse struct {
		ChannelStatuses map[string]ChannelStatus `json:"channel_statuses"`
	}
)

// DefaultPipe returns the reference to the default pipe of a table.
func DefaultPipe(database, schema, table string) PipeRef {
	return PipeRef{Database: database, Schema: schema, Pipe: table + defaultPipeSuffix}
}

// CommittedOffset returns the last committed offset token, or an empty string if nothing has been committed yet.
func (s *ChannelStatus) CommittedOffset() string {
	if s.LastCommittedOffsetToken == nil {
		return ""
	}
	return *s.LastCommittedOffsetToken
}

// Healthy reports whether the channel can accept appends.
func (s *ChannelStatus) Healthy() bool {
	return s.ChannelStatusCode == ChannelStatusSuccess
}

// APIError is an error response from Snowflake. Its [APIError.Error] carries identifiers only (status, code and request
// ID), as it ends up in the jobs' errors. The response's body and headers are never kept, except the message of
// Snowflake's own JSON error, truncated, in Message.
type APIError struct {
	StatusCode int
	Code       string
	// Message is Snowflake's message, truncated. It can quote the values of rejected rows, so it is never part of
	// [APIError.Error]: log it at debug level only.
	Message string
	// RequestID is the requestId the request was sent with, for Snowflake support to find it.
	RequestID string
	// unstructured is set when the body has neither a code nor a message, so it didn't come from the streaming API.
	unstructured bool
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

// retryable reports whether the same request may succeed if sent again.
// An unstructured 404 (no error code) comes from Snowflake's edge rather than the ingest service, and is transient.
func (e *APIError) retryable() bool {
	switch {
	case e.StatusCode == http.StatusRequestTimeout,
		e.StatusCode == http.StatusTooManyRequests,
		e.StatusCode == 499, // client closed request, as reported by Snowflake's proxy
		e.StatusCode >= http.StatusInternalServerError:
		return true
	case e.StatusCode == http.StatusNotFound && e.unstructured:
		return true // not an answer from the streaming API, e.g. a proxy's HTML page
	case e.Code == CodeOpenChannelInProgress:
		return true
	}
	return false
}

// maxErrorMessageBytes bounds the message kept from Snowflake's JSON error.
const maxErrorMessageBytes = 512

// newAPIError reads an error response. Only Snowflake's JSON error is kept, its message truncated: any other body,
// e.g. a proxy's HTML page, is dropped, the status code being enough.
func newAPIError(statusCode int, body []byte) *APIError {
	apiErr := &APIError{StatusCode: statusCode, unstructured: true}
	var parsed struct {
		Code      string `json:"code"`
		ErrorCode string `json:"error_code"`
		Message   string `json:"message"`
	}
	if jsonrs.Unmarshal(body, &parsed) == nil {
		apiErr.unstructured = parsed.Code == "" && parsed.ErrorCode == "" && parsed.Message == ""
		apiErr.Code = parsed.Code
		if apiErr.Code == "" {
			apiErr.Code = parsed.ErrorCode
		}
		apiErr.Message = TruncateMessage(parsed.Message)
	}
	return apiErr
}

// TruncateMessage cuts a message from Snowflake to [maxErrorMessageBytes], on a rune boundary.
func TruncateMessage(message string) string {
	if len(message) <= maxErrorMessageBytes {
		return message
	}
	return strings.ToValidUTF8(message[:maxErrorMessageBytes], "") // drops the rune the cut split, if any
}
