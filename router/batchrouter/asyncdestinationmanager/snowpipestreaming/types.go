package snowpipestreaming

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/mitchellh/mapstructure"
	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/manager"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

type (
	Manager struct {
		appConfig           *config.Config
		logger              logger.Logger
		statsFactory        stats.Stats
		destination         *backendconfig.DestinationT
		requestDoer         requestDoer
		managerCreator      func(ctx context.Context, modelWarehouse whutils.ModelWarehouse, conf *config.Config, logger logger.Logger, statsFactory stats.Stats) (manager.Manager, error)
		now                 func() time.Time
		api                 api
		channelCache        sync.Map
		polledImportInfoMap map[string]*importInfo

		config struct {
			client struct {
				url                    string
				maxHTTPConnections     int
				maxHTTPIdleConnections int
				maxIdleConnDuration    time.Duration
				disableKeepAlives      bool
				timeoutDuration        time.Duration
				retryWaitMin           time.Duration
				retryWaitMax           time.Duration
				retryMax               int
			}
			instanceID                string
			maxBufferCapacity         config.ValueLoader[int64]
			stuckPipelineThreshold    config.ValueLoader[time.Duration]
			bulkStatusBatchSize       config.ValueLoader[int]
			maxInsertRequestSizeBytes config.ValueLoader[int64]
		}

		stats struct {
			jobs struct {
				importing stats.Counter
				succeeded stats.Counter
				failed    stats.Counter
				aborted   stats.Counter
			}
			discards                   stats.Counter
			pollingInProgress          stats.Counter
			duplicateEventsInBatch     stats.Counter
			duplicateEventsDueToOffset stats.Counter
		}

		// Track batch polling start time for stuck pipeline detection
		pollingStartTime time.Time
	}

	requestDoer interface {
		Do(*http.Request) (*http.Response, error)
	}

	event struct {
		Message struct {
			Metadata struct {
				Table   string            `json:"table"`
				Columns map[string]string `json:"columns"`
			} `json:"metadata"`
			Data map[string]any `json:"data"`
		} `json:"message"`
		Metadata struct {
			JobID int64 `json:"job_id"`
		}
		MessageDataByteSize int64 `json:"-"` // Added to track the size of message.data field in bytes
		// lineBytes is the size of the event's line in the batch file: the high-performance path estimates from it how
		// many chunks a table needs, to tell how many channels to send it on.
		lineBytes int
	}

	destConfig struct {
		Account              string `mapstructure:"account"`
		Warehouse            string `mapstructure:"warehouse"`
		Database             string `mapstructure:"database"`
		User                 string `mapstructure:"user"`
		Role                 string `mapstructure:"role"`
		PrivateKey           string `mapstructure:"privateKey"`
		PrivateKeyPassphrase string `mapstructure:"privateKeyPassphrase"`
		Namespace            string `mapstructure:"namespace"`
		EnableIceberg        bool   `mapstructure:"enableIceberg"`
	}

	failedJobIds struct {
		Start int64 `json:"start"`
		End   int64 `json:"end"`
	}

	importInfo struct {
		ChannelID string `json:"channelId"`
		Offset    string `json:"offset"`
		Table     string `json:"table"`
		// Is set to true if all/some jobs have failed.
		Failed bool   `json:"failed"`
		Reason string `json:"reason"`
		Count  int    `json:"count"`
		// Marks a specific range of failed job IDs (partial failure).
		// If all jobs have failed, this field may be nil.
		FailedJobIds *failedJobIds `json:"failedJobIds,omitempty"`
		// Aborted is set, with Failed, when the import's jobs must be aborted rather than retried: on the
		// high-performance path, when Snowflake rejected rows of the import. Retrying would duplicate the rows that
		// landed, and the rejected ones would be rejected again.
		Aborted bool `json:"aborted,omitempty"`
		// Version is the manager version that created the import: absent or 0 means classic (v1),
		// [versionHP] means the high-performance REST path (v2). Polls always follow the version of the import.
		Version int `json:"version,omitempty"`
		// Schema is the namespace the import was written to. Only set on the high-performance path,
		// where ChannelID is the channel name and the channel is addressed by database, schema and pipe.
		Schema string `json:"schema,omitempty"`
		// FirstOffset is the offset of the import's first row. Only set on the high-performance path, where it bounds
		// which of the channel's committed offsets can belong to this import.
		FirstOffset string `json:"firstOffset,omitempty"`
		// UnconfirmedOffset is the end offset of the chunk appended right after the import, when that append failed
		// and the channel couldn't be reopened to tell whether it landed (e.g. only its response was lost). Only set on
		// the high-performance path. Chunks land in order, so a committed offset equal to it also covers the import.
		UnconfirmedOffset string `json:"unconfirmedOffset,omitempty"`
		// Database is the database the import was written to. Only set on the high-performance path.
		Database string `json:"database,omitempty"`
		// Account is the Snowflake account the import was written to. Only set on the high-performance path, where an
		// import whose account is no longer the destination's fails without touching the new account's channels.
		Account string `json:"account,omitempty"`
		// ChunkEnds are the end offsets of the import's chunks, in order: the job ID of each one's last row. Only set
		// on the high-performance path, for tables. Snowflake reports the end offset of an append, so a committed offset
		// belongs to the import only if it is one of them, and a rejection is narrowed to the chunk it ends.
		ChunkEnds []int64 `json:"chunkEnds,omitempty"`
		// ChunkRows is the number of rows of each chunk in ChunkEnds.
		ChunkRows []int `json:"chunkRows,omitempty"`
		// RowsErrorBaseline is the channel's cumulative rows_error_count before the import was appended. Only set on
		// the high-performance path, for tables, so that a poll after a restart still finds the rows Snowflake rejected.
		RowsErrorBaseline *int64 `json:"rowsErrorBaseline,omitempty"`
		// rejection is what a poll after a restart found rejected on the import's channel, for recovery to use once the
		// channel is reopened. Never serialized.
		rejection *rejection
	}

	// jobImportingParameters are the parameters of an importing job; the batch router stores them under
	// "metadata" in the job's importing status.
	jobImportingParameters struct {
		Table string `json:"table"`
	}

	discardInfo struct {
		tableName   string
		columnName  string
		columnValue any
		reason      string
		uuidTS      string
		rowID       any
		receivedAt  any
	}

	uploadInfo struct {
		tableName              string
		events                 []*event
		jobIDs                 []int64
		eventsSchema           whutils.ModelTableSchema
		discardChannelResponse *model.ChannelResponse
		latestJobID            int64
		// rawBytes is the size of the events' lines in the batch file, on the high-performance path: about the size of
		// the table's rows before compression.
		rawBytes int
		// hpEvents are the table's events on the high-performance path, which events is nil on, and rows builds their
		// rows once the table is prepared. uuidTS is the time the batch was read, which uuid_ts is set to.
		hpEvents []*hpEvent
		rows     *hpRows
		uuidTS   string
	}

	api interface {
		CreateChannel(ctx context.Context, channelReq *model.CreateChannelRequest) (*model.ChannelResponse, error)
		DeleteChannel(ctx context.Context, channelID string, sync bool) error
		Insert(ctx context.Context, channelID string, insertRequest *model.InsertRequest) (*model.InsertResponse, error)
		GetStatus(ctx context.Context, channelID string) (*model.StatusResponse, error)
		GetBulkStatus(ctx context.Context, channelIDs []string) (*model.BulkStatusResponse, error)
	}

	apiAdapter struct {
		logger       logger.Logger
		statsFactory stats.Stats
		destination  *backendconfig.DestinationT
		api
	}
)

func (d *destConfig) Decode(m map[string]any) error {
	if err := mapstructure.Decode(m, d); err != nil {
		return err
	}
	d.Namespace = whutils.ToProviderCase(
		whutils.SnowpipeStreaming,
		whutils.ToSafeNamespace(whutils.SnowpipeStreaming, d.Namespace),
	)
	return nil
}

// jobIDsOf returns the events' job IDs, in their order.
func jobIDsOf(events []*event) []int64 {
	return lo.Map(events, func(e *event, _ int) int64 { return e.Metadata.JobID })
}

func (e *event) setUUIDTimestamp(formattedTimestamp string) bool {
	if e.Message.Metadata.Columns == nil {
		return false
	}
	uuidTimestampColumn := whutils.ToProviderCase(whutils.SnowpipeStreaming, "uuid_ts")
	if _, columnExists := e.Message.Metadata.Columns[uuidTimestampColumn]; columnExists {
		e.Message.Data[uuidTimestampColumn] = formattedTimestamp
		return true
	}
	return false
}
