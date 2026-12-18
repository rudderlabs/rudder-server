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
		// Aborted is set with Failed when Snowflake rejected rows: a retry would duplicate those that landed.
		Aborted bool `json:"aborted,omitempty"`
		// AbortedJobIds is the range of the aborted jobs, nil for all; FailedJobIds is then the uncommitted range.
		AbortedJobIds *failedJobIds `json:"abortedJobIds,omitempty"`
		// Version 0 is classic; polls follow the import's version, not the flag.
		Version int `json:"version,omitempty"`
		// Schema and Database come from the destination's config at poll time, hence not serialized.
		Schema   string `json:"-"`
		Database string `json:"-"`
		// settled stops a later poll of the batch from reopening the channel again.
		settled bool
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
