package restapi

import (
	"runtime"
)

const ChannelStatusSuccess = "SUCCESS"

const (
	// As Snowflake's Kafka connector names it: https://github.com/snowflakedb/snowflake-kafka-connector/blob/af8701d234c04f02f85d7b74aab75707a91543e7/src/main/java/com/snowflake/kafka/connector/Constants.java#L4
	defaultPipeSuffix = "-STREAMING"
	// Snowflake's cap on an append's compressed body: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-limitations#named-channel-limits
	maxRequestBodyBytes = 4_000_000
	contentTypeNDJSON   = "application/x-ndjson"
	contentTypeJSON     = "application/json"
	// As the Java ingest SDK sends it (https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/connection/RequestBuilder.java#L119-L122).
	headerSnowflakeAuthorizationToken = "X-Snowflake-Authorization-Token-Type"
	// As Snowflake's Openflow connector sends it (https://github.com/snowflakedb/snowflake-openflow-components/blob/ec9be32bc450490ad7d25ca1ce66f64a94f807e8/snowflake-openflow-snowpipe-streaming-bundle/snowflake-openflow-snowpipe-streaming-client/src/main/java/net/snowflake/openflow/components/snowpipe/streaming/StandardStreamingChannelClient.java#L232).
	headerUncompressedContentLength = "X-Snowflake-Uncompressed-Content-Length"
)

var userAgent = "RudderStack-Server (snowpipe-streaming-hp; " + runtime.Version() + ")"

type (
	// A table's default pipe is created by Snowflake on first use.
	PipeRef struct {
		Database string
		Schema   string
		Pipe     string
	}

	// Snowflake's docs call channel names case-insensitive on open but case-sensitive in bulk status: one exact spelling is kept.
	ChannelRef struct {
		PipeRef
		Channel string
	}

	ChannelStatus struct {
		ChannelName               string  `json:"channel_name"`
		ChannelStatusCode         string  `json:"channel_status_code"`
		PipeName                  string  `json:"pipe_name"`
		LastCommittedOffsetToken  *string `json:"last_committed_offset_token"`
		RowsErrorCount            int64   `json:"rows_error_count"`
		LastErrorOffsetUpperBound *string `json:"last_error_offset_upper_bound"`
		LastErrorMessage          *string `json:"last_error_message"`
	}

	OpenChannelResponse struct {
		NextContinuationToken string        `json:"next_continuation_token"`
		ChannelStatus         ChannelStatus `json:"channel_status"`
	}

	AppendRowsRequest struct {
		// ContinuationToken must be the latest one: Snowflake rejects a stale one, e.g. STALE_CONTINUATION_TOKEN_SEQUENCER, asking for a reopen: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-rest-api#error-response-structure
		ContinuationToken string
		StartOffsetToken  string
		EndOffsetToken    string
		Body              []byte
		RawBytes          int
	}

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

func DefaultPipe(database, schema, table string) PipeRef {
	return PipeRef{Database: database, Schema: schema, Pipe: table + defaultPipeSuffix}
}

func (s *ChannelStatus) CommittedOffset() string {
	if s.LastCommittedOffsetToken == nil {
		return ""
	}
	return *s.LastCommittedOffsetToken
}

func (s *ChannelStatus) Healthy() bool {
	return s.ChannelStatusCode == ChannelStatusSuccess
}
