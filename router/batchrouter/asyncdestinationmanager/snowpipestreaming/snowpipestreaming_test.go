package snowpipestreaming

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	internalapi "github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/api"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/manager"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
	"github.com/rudderlabs/rudder-server/warehouse/validations"
)

type mockAPI struct {
	channelReq             *model.CreateChannelRequest
	createChannelOutputMap map[string]func() (*model.ChannelResponse, error)
	deleteChannelOutputMap map[string]func() error
	insertOutputMap        map[string]func() (*model.InsertResponse, error)
	getStatusOutputMap     map[string]func() (*model.StatusResponse, error)
	getBulkStatusOutputMap map[string]func() (*model.BulkStatusResponse, error)
}

func (m *mockAPI) CreateChannel(_ context.Context, channelReq *model.CreateChannelRequest) (*model.ChannelResponse, error) {
	m.channelReq = channelReq
	return m.createChannelOutputMap[channelReq.TableConfig.Table]()
}

func (m *mockAPI) DeleteChannel(_ context.Context, channelID string, _ bool) error {
	return m.deleteChannelOutputMap[channelID]()
}

func (m *mockAPI) Insert(_ context.Context, channelID string, _ *model.InsertRequest) (*model.InsertResponse, error) {
	return m.insertOutputMap[channelID]()
}

func (m *mockAPI) GetStatus(_ context.Context, channelID string) (*model.StatusResponse, error) {
	return m.getStatusOutputMap[channelID]()
}

func (m *mockAPI) GetBulkStatus(_ context.Context, channelIDs []string) (*model.BulkStatusResponse, error) {
	statusKey := bulkStatusKey(channelIDs...)
	return m.getBulkStatusOutputMap[statusKey]()
}

type logEntry struct {
	level   string
	message string
	fields  map[string]any
}

type recordingLogger struct {
	logger.Logger
	entries *[]logEntry
	fields  map[string]any
}

func newRecordingLogger() *recordingLogger {
	entries := make([]logEntry, 0)
	return &recordingLogger{Logger: logger.NOP, entries: &entries}
}

func (l *recordingLogger) Child(_ string) logger.Logger { return l }

func (l *recordingLogger) Withn(fields ...logger.Field) logger.Logger {
	values := maps.Clone(l.fields)
	if values == nil {
		values = make(map[string]any)
	}
	for _, field := range fields {
		values[field.Name()] = field.Value()
	}
	return &recordingLogger{Logger: l.Logger, entries: l.entries, fields: values}
}

func (l *recordingLogger) record(level, message string, fields []logger.Field) {
	values := maps.Clone(l.fields)
	if values == nil {
		values = make(map[string]any)
	}
	for _, field := range fields {
		values[field.Name()] = field.Value()
	}
	*l.entries = append(*l.entries, logEntry{level: level, message: message, fields: values})
}

func (l *recordingLogger) Infon(message string, fields ...logger.Field) {
	l.record("info", message, fields)
}

func (l *recordingLogger) Debugn(message string, fields ...logger.Field) {
	l.record("debug", message, fields)
}

func (l *recordingLogger) entriesFor(level, message string) []logEntry {
	var matches []logEntry
	for _, entry := range *l.entries {
		if entry.level == level && (message == "" || entry.message == message) {
			matches = append(matches, entry)
		}
	}
	return matches
}

func bulkStatusKey(channelIDs ...string) string {
	slices.Sort(channelIDs)
	return strings.Join(channelIDs, ",")
}

var (
	usersChannelResponse = &model.ChannelResponse{
		ChannelID: "test-users-channel",
		SnowpipeSchema: map[string]string{
			"ID":          "int",
			"NAME":        "string",
			"AGE":         "int",
			"RECEIVED_AT": "datetime",
		},
	}
	productsChannelResponse = &model.ChannelResponse{
		ChannelID: "test-products-channel",
		SnowpipeSchema: map[string]string{
			"ID":          "int",
			"PRODUCT_ID":  "string",
			"PRICE":       "float",
			"IN_STOCK":    "boolean",
			"RECEIVED_AT": "datetime",
		},
	}
	rudderDiscardsChannelResponse = &model.ChannelResponse{
		ChannelID:      "test-rudder-discards-channel",
		SnowpipeSchema: discardsSchema(),
	}
)

// nolint: unparam
func TestSnowpipeStreaming(t *testing.T) {
	destination := &backendconfig.DestinationT{
		ID:          "test-destination",
		WorkspaceID: "test-workspace",
		DestinationDefinition: backendconfig.DestinationDefinitionT{
			Name: "SNOWPIPE_STREAMING",
		},
		Config: make(map[string]any),
	}
	validations.Init()

	t.Run("Upload with invalid file path", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			ImportingJobIDs: []int64{1},
			Destination:     destination,
		})
		require.Equal(t, []int64{1}, output.AbortJobIDs)
		require.Equal(t, 1, output.AbortCount)
		require.NotEmpty(t, output.AbortReason)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "aborted",
		}).LastValue())
	})

	t.Run("Upload with invalid record in file", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			ImportingJobIDs: []int64{1},
			Destination:     destination,
			FileName:        "testdata/invalid_records.txt",
		})
		require.Equal(t, []int64{1}, output.FailedJobIDs)
		require.Equal(t, 1, output.FailedCount)
		require.NotEmpty(t, output.FailedReason)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload filters out events that exceed max insert request size", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		maxInsertRequestSizeBytes := 16 * bytesize.MB

		conf := config.New()
		conf.Set("SnowpipeStreaming.maxBufferCapacity", int64(64*1024*1024))
		conf.Set("SnowpipeStreaming.maxInsertRequestSizeBytes", maxInsertRequestSizeBytes)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)

		mockApi := &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-rudder-discards-channel": func() error { return nil },
				"test-users-channel":           func() error { return nil },
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-rudder-discards-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-rudder-discards-channel"},
					}, nil
				},
			},
		}
		sm.api = mockApi

		f, err := os.CreateTemp("", "snowpipe-streaming-chunking-*.txt")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.Remove(f.Name()) })
		t.Cleanup(func() { _ = f.Close() })

		// Fill the insert rows payload close to 16MB, make the next row overflow,
		// then ensure a later small row from the same table overflows too.
		// MessageDataByteSize is computed from the marshalled insert row.
		baseTS := "2023-05-12T04:36:50.199Z"
		largeName := strings.Repeat("a", int(maxInsertRequestSizeBytes-int64(20000)))
		overflowName := strings.Repeat("b", 30000)

		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":1,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1001}}`+"\n",
			largeName, baseTS,
		)
		require.NoError(t, err)
		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":2,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1002}}`+"\n",
			overflowName, baseTS,
		)
		require.NoError(t, err)
		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":3,"NAME":"small","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1003}}`+"\n",
			baseTS,
		)
		require.NoError(t, err)
		require.NoError(t, f.Sync())

		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    f.Name(),
			Count:       3,
		})

		require.Equal(t, []int64{1001}, output.ImportingJobIDs)
		require.Equal(t, 1, output.ImportingCount)
		require.Equal(t, []int64{1002, 1003}, output.FailedJobIDs)
		require.Equal(t, 2, output.FailedCount)
		require.Equal(t, fmt.Sprintf("some events were not uploaded because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes), output.FailedReason)
	})

	t.Run("Upload aborts events larger than max insert request size and continues", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		maxInsertRequestSizeBytes := 16 * bytesize.MB

		conf := config.New()
		conf.Set("SnowpipeStreaming.maxBufferCapacity", int64(64*1024*1024))
		conf.Set("SnowpipeStreaming.maxInsertRequestSizeBytes", maxInsertRequestSizeBytes)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)

		mockApi := &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-rudder-discards-channel": func() error { return nil },
				"test-users-channel":           func() error { return nil },
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-rudder-discards-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-rudder-discards-channel"},
					}, nil
				},
			},
		}
		sm.api = mockApi

		f, err := os.CreateTemp("", "snowpipe-streaming-abort-*.txt")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.Remove(f.Name()) })
		t.Cleanup(func() { _ = f.Close() })

		baseTS := "2023-05-12T04:36:50.199Z"
		oversizedName := strings.Repeat("a", int(maxInsertRequestSizeBytes+1024))

		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":1,"NAME":"small","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1001}}`+"\n",
			baseTS,
		)
		require.NoError(t, err)
		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":2,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1002}}`+"\n",
			oversizedName, baseTS,
		)
		require.NoError(t, err)
		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":3,"NAME":"small","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1003}}`+"\n",
			baseTS,
		)
		require.NoError(t, err)
		require.NoError(t, f.Sync())

		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    f.Name(),
			Count:       3,
		})

		require.Equal(t, []int64{1001, 1003}, output.ImportingJobIDs)
		require.Equal(t, 2, output.ImportingCount)
		require.Empty(t, output.FailedJobIDs)
		require.Equal(t, 0, output.FailedCount)
		require.Equal(t, []int64{1002}, output.AbortJobIDs)
		require.Equal(t, 1, output.AbortCount)
		require.Equal(t, fmt.Sprintf("some events were aborted because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes), output.AbortReason)
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "aborted",
		}).LastValue())
	})

	t.Run("Upload aborts when all events exceed max insert request size", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		maxInsertRequestSizeBytes := 16 * bytesize.MB

		conf := config.New()
		conf.Set("SnowpipeStreaming.maxBufferCapacity", int64(64*1024*1024))
		conf.Set("SnowpipeStreaming.maxInsertRequestSizeBytes", maxInsertRequestSizeBytes)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)

		mockApi := &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-rudder-discards-channel": func() error { return nil },
				"test-users-channel":           func() error { return nil },
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-rudder-discards-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-rudder-discards-channel"},
					}, nil
				},
			},
		}
		sm.api = mockApi

		f, err := os.CreateTemp("", "snowpipe-streaming-all-abort-*.txt")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.Remove(f.Name()) })
		t.Cleanup(func() { _ = f.Close() })

		baseTS := "2023-05-12T04:36:50.199Z"
		oversizedName := strings.Repeat("a", int(maxInsertRequestSizeBytes+1024))

		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":1,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1001}}`+"\n",
			oversizedName, baseTS,
		)
		require.NoError(t, err)
		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":2,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1002}}`+"\n",
			oversizedName, baseTS,
		)
		require.NoError(t, err)
		require.NoError(t, f.Sync())

		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    f.Name(),
			Count:       2,
		})

		require.Empty(t, output.ImportingJobIDs)
		require.Equal(t, 0, output.ImportingCount)
		require.Empty(t, output.FailedJobIDs)
		require.Equal(t, 0, output.FailedCount)
		require.Equal(t, []int64{1001, 1002}, output.AbortJobIDs)
		require.Equal(t, 2, output.AbortCount)
		require.Equal(t, fmt.Sprintf("some events were aborted because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes), output.AbortReason)
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "aborted",
		}).LastValue())
	})

	t.Run("Upload fails overflowed events and aborts oversized events in the same batch", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		maxInsertRequestSizeBytes := 16 * bytesize.MB

		conf := config.New()
		conf.Set("SnowpipeStreaming.maxBufferCapacity", int64(64*1024*1024))
		conf.Set("SnowpipeStreaming.maxInsertRequestSizeBytes", maxInsertRequestSizeBytes)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)

		mockApi := &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-rudder-discards-channel": func() error { return nil },
				"test-users-channel":           func() error { return nil },
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-rudder-discards-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-rudder-discards-channel"},
					}, nil
				},
			},
		}
		sm.api = mockApi

		f, err := os.CreateTemp("", "snowpipe-streaming-mixed-*.txt")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.Remove(f.Name()) })
		t.Cleanup(func() { _ = f.Close() })

		baseTS := "2023-05-12T04:36:50.199Z"
		largeName := strings.Repeat("a", int(maxInsertRequestSizeBytes-int64(20000)))
		overflowName := strings.Repeat("b", 30000)
		oversizedName := strings.Repeat("c", int(maxInsertRequestSizeBytes+1024))

		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":1,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1001}}`+"\n",
			largeName, baseTS,
		)
		require.NoError(t, err)
		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":2,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1002}}`+"\n",
			overflowName, baseTS,
		)
		require.NoError(t, err)
		_, err = fmt.Fprintf(f,
			`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":3,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":1003}}`+"\n",
			oversizedName, baseTS,
		)
		require.NoError(t, err)
		require.NoError(t, f.Sync())

		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    f.Name(),
			Count:       3,
		})

		require.Equal(t, []int64{1001}, output.ImportingJobIDs)
		require.Equal(t, 1, output.ImportingCount)
		require.Equal(t, []int64{1002}, output.FailedJobIDs)
		require.Equal(t, 1, output.FailedCount)
		require.Equal(t, fmt.Sprintf("some events were not uploaded because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes), output.FailedReason)
		require.Equal(t, []int64{1003}, output.AbortJobIDs)
		require.Equal(t, 1, output.AbortCount)
		require.Equal(t, fmt.Sprintf("some events were aborted because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes), output.AbortReason)
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "aborted",
		}).LastValue())
	})

	t.Run("Upload handles mixed safe, oversized, and overflow events in order", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		// Keep the limit small so we can craft an exact sequence without multi-MB payloads.
		maxInsertRequestSizeBytes := int64(400)

		conf := config.New()
		conf.Set("SnowpipeStreaming.maxBufferCapacity", int64(64*1024*1024))
		conf.Set("SnowpipeStreaming.maxInsertRequestSizeBytes", maxInsertRequestSizeBytes)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)

		mockApi := &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-rudder-discards-channel": func() error { return nil },
				"test-users-channel":           func() error { return nil },
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-rudder-discards-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-rudder-discards-channel"},
					}, nil
				},
			},
		}
		sm.api = mockApi

		f, err := os.CreateTemp("", "snowpipe-streaming-mixed-sequence-*.txt")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.Remove(f.Name()) })
		t.Cleanup(func() { _ = f.Close() })

		baseTS := "2023-05-12T04:36:50.199Z"
		dataSize := func(jobID int64, name string) int {
			return len(fmt.Sprintf(`{"ID":%d,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}`, jobID, name, baseTS))
		}
		nameForSize := func(jobID int64, targetSize int) string {
			base := dataSize(jobID, "")
			require.GreaterOrEqual(t, targetSize, base)
			return strings.Repeat("x", targetSize-base)
		}
		writeEvent := func(jobID int64, targetDataSize int) {
			_, err := fmt.Fprintf(f,
				`{"message":{"metadata":{"table":"USERS","columns":{"ID":"int","NAME":"string","AGE":"int","RECEIVED_AT":"datetime"}},"data":{"ID":%d,"NAME":"%s","AGE":30,"RECEIVED_AT":"%s"}},"metadata":{"job_id":%d}}`+"\n",
				jobID, nameForSize(jobID, targetDataSize), baseTS, jobID,
			)
			require.NoError(t, err)
		}

		// Sequence: safe, safe, oversized, safe, safe, overflow, oversized, overflow
		// Accumulated kept payload with max=400:
		//   [] + 80 = 82
		//   + ,80 = 163
		//   oversized(401) aborted and skipped
		//   + ,80 = 244
		//   + ,80 = 325
		//   next 80 would be 406 > 400 → overflow remainder
		writeEvent(1001, 80)  // safe
		writeEvent(1002, 80)  // safe
		writeEvent(1003, 401) // oversized → aborted
		writeEvent(1004, 80)  // safe
		writeEvent(1005, 80)  // safe
		writeEvent(1006, 80)  // overflow → failed
		writeEvent(1007, 401) // oversized in remainder → aborted
		writeEvent(1008, 80)  // overflow → failed
		require.NoError(t, f.Sync())

		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    f.Name(),
			Count:       8,
		})

		require.Equal(t, []int64{1001, 1002, 1004, 1005}, output.ImportingJobIDs)
		require.Equal(t, 4, output.ImportingCount)
		require.Equal(t, []int64{1006, 1008}, output.FailedJobIDs)
		require.Equal(t, 2, output.FailedCount)
		require.Equal(t, fmt.Sprintf("some events were not uploaded because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes), output.FailedReason)
		require.Equal(t, []int64{1003, 1007}, output.AbortJobIDs)
		require.Equal(t, 2, output.AbortCount)
		require.Equal(t, fmt.Sprintf("some events were aborted because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes), output.AbortReason)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "aborted",
		}).LastValue())
	})

	t.Run("Upload not able to create discards channel", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		mockApi := &mockAPI{
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"RUDDER_DISCARDS": func() (*model.ChannelResponse, error) {
					return nil, assert.AnError
				},
			},
		}
		sm.api = mockApi
		dest := &backendconfig.DestinationT{
			ID: destination.ID,
			Config: map[string]any{
				"enableIceberg": true,
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			ImportingJobIDs: []int64{1},
			Destination:     dest,
			FileName:        "testdata/successful_records.txt",
		})
		require.Equal(t, []int64{1}, output.FailedJobIDs)
		require.Equal(t, 1, output.FailedCount)
		require.NotEmpty(t, output.FailedReason)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
		require.Equal(t, &model.CreateChannelRequest{
			RudderIdentifier: dest.ID,
			Partition:        "1",
			TableConfig: model.TableConfig{
				Schema:        "STRINGEMPTY",
				Table:         "RUDDER_DISCARDS",
				EnableIceberg: true,
			},
		}, mockApi.channelReq)
	})

	t.Run("Upload aborts all jobs when discards channel creation reports bad request", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"RUDDER_DISCARDS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{
						Success:              false,
						Code:                 internalapi.ErrUnknownError,
						SnowflakeAPIMessage:  "bad request",
						SnowflakeAPIHttpCode: http.StatusBadRequest,
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			ImportingJobIDs: []int64{1},
			Destination:     destination,
			FileName:        "testdata/successful_records.txt",
		})
		require.Equal(t, []int64{1}, output.AbortJobIDs)
		require.Equal(t, 1, output.AbortCount)
		require.Contains(t, output.AbortReason, "abort error")
		require.Contains(t, output.AbortReason, "bad request")
		require.Empty(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Equal(t, "test-destination", output.DestinationID)
	})

	t.Run("Upload not able to create event channel", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"USERS": func() (*model.ChannelResponse, error) {
					return nil, assert.AnError
				},
			},
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Equal(t, []int64{1002, 1004}, output.ImportingJobIDs)
		require.Equal(t, 2, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-products-channel","offset":"1004","table":"PRODUCTS","failed":false,"reason":"","count":2}], "importCount":2}`, string(output.ImportingParameters))
		require.Equal(t, []int64{1001, 1003}, output.FailedJobIDs)
		require.Equal(t, 2, output.FailedCount)
		require.Contains(t, output.FailedReason, assert.AnError.Error())
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload aborts event channel jobs when channel creation response reports bad request", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{
						Success:              false,
						Code:                 internalapi.ErrUnknownError,
						SnowflakeAPIMessage:  "bad request",
						SnowflakeAPIHttpCode: http.StatusBadRequest,
					}, nil
				},
			},
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Equal(t, []int64{1002, 1004}, output.ImportingJobIDs)
		require.Equal(t, 2, output.ImportingCount)
		require.Equal(t, []int64{1001, 1003}, output.AbortJobIDs)
		require.Equal(t, 2, output.AbortCount)
		require.Contains(t, output.AbortReason, "bad request")
		require.Empty(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Empty(t, output.FailedReason)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "aborted",
		}).LastValue())
		require.EqualValues(t, 0, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload insert status failed", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: false, Errors: []model.InsertError{{Message: assert.AnError.Error()}}}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: false, Errors: []model.InsertError{{Message: assert.AnError.Error()}}}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel", "test-products-channel"},
					}, nil
				},
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Nil(t, output.ImportingJobIDs)
		require.Zero(t, output.ImportingCount)
		require.Nil(t, output.ImportingParameters)
		require.Equal(t, []int64{1001, 1003, 1002, 1004}, output.FailedJobIDs)
		require.Equal(t, 4, output.FailedCount)
		require.Contains(t, output.FailedReason, assert.AnError.Error())
		require.Equal(t, "test-destination", output.DestinationID)
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload insert status failed with deletion error", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: false, Errors: []model.InsertError{{Message: assert.AnError.Error()}}}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: false, Errors: []model.InsertError{{Message: assert.AnError.Error()}}}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return assert.AnError
				},
				"test-products-channel": func() error {
					return assert.AnError
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel", "test-users-channel"},
					}, nil
				},
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Nil(t, output.ImportingJobIDs)
		require.Zero(t, output.ImportingCount)
		require.Nil(t, output.ImportingParameters)
		require.Equal(t, []int64{1001, 1003, 1002, 1004}, output.FailedJobIDs)
		require.Equal(t, 4, output.FailedCount)
		require.Contains(t, output.FailedReason, assert.AnError.Error())
		require.Equal(t, "test-destination", output.DestinationID)
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload insert error for all events", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return nil, assert.AnError
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return nil, assert.AnError
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel", "test-users-channel"},
					}, nil
				},
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Nil(t, output.ImportingJobIDs)
		require.Zero(t, output.ImportingCount)
		require.Nil(t, output.ImportingParameters)
		require.Equal(t, []int64{1001, 1003, 1002, 1004}, output.FailedJobIDs)
		require.Equal(t, 4, output.FailedCount)
		require.Contains(t, output.FailedReason, assert.AnError.Error())
		require.Equal(t, "test-destination", output.DestinationID)
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload discards inserts status failed", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", &model.ChannelResponse{
			ChannelID: "test-users-channel",
			SnowpipeSchema: map[string]string{
				"ID":          "int",
				"NAME":        "int",
				"AGE":         "int",
				"RECEIVED_AT": "datetime",
			},
		})
		sm.channelCache.Store("PRODUCTS", &model.ChannelResponse{
			ChannelID: "test-products-channel",
			SnowpipeSchema: map[string]string{
				"ID":          "int",
				"PRODUCT_ID":  "int",
				"PRICE":       "float",
				"IN_STOCK":    "boolean",
				"RECEIVED_AT": "datetime",
			},
		})

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: false, Errors: []model.InsertError{{Message: assert.AnError.Error()}}}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
				"test-rudder-discards-channel": func() error {
					return nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel", "test-users-channel"},
					}, nil
				},
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Nil(t, output.ImportingJobIDs)
		require.Zero(t, output.ImportingCount)
		require.Nil(t, output.ImportingParameters)
		require.Equal(t, []int64{1001, 1003, 1002, 1004}, output.FailedJobIDs)
		require.Equal(t, 4, output.FailedCount)
		require.Contains(t, output.FailedReason, assert.AnError.Error())
		require.Equal(t, "test-destination", output.DestinationID)
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload discards inserts status failed with deletion error", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", &model.ChannelResponse{
			ChannelID: "test-users-channel",
			SnowpipeSchema: map[string]string{
				"ID":          "int",
				"NAME":        "int",
				"AGE":         "int",
				"RECEIVED_AT": "datetime",
			},
		})
		sm.channelCache.Store("PRODUCTS", &model.ChannelResponse{
			ChannelID: "test-products-channel",
			SnowpipeSchema: map[string]string{
				"ID":          "int",
				"PRODUCT_ID":  "int",
				"PRICE":       "float",
				"IN_STOCK":    "boolean",
				"RECEIVED_AT": "datetime",
			},
		})

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: false, Errors: []model.InsertError{{Message: assert.AnError.Error()}}}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return assert.AnError
				},
				"test-products-channel": func() error {
					return assert.AnError
				},
				"test-rudder-discards-channel": func() error {
					return assert.AnError
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel", "test-products-channel"},
					}, nil
				},
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Nil(t, output.ImportingJobIDs)
		require.Zero(t, output.ImportingCount)
		require.Nil(t, output.ImportingParameters)
		require.Equal(t, []int64{1001, 1003, 1002, 1004}, output.FailedJobIDs)
		require.Equal(t, 4, output.FailedCount)
		require.Contains(t, output.FailedReason, assert.AnError.Error())
		require.Equal(t, "test-destination", output.DestinationID)
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload discards inserts error", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", &model.ChannelResponse{
			ChannelID: "test-users-channel",
			SnowpipeSchema: map[string]string{
				"ID":          "int",
				"NAME":        "int",
				"AGE":         "int",
				"RECEIVED_AT": "datetime",
			},
		})
		sm.channelCache.Store("PRODUCTS", &model.ChannelResponse{
			ChannelID: "test-products-channel",
			SnowpipeSchema: map[string]string{
				"ID":          "int",
				"PRODUCT_ID":  "int",
				"PRICE":       "float",
				"IN_STOCK":    "boolean",
				"RECEIVED_AT": "datetime",
			},
		})

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return nil, assert.AnError
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
				"test-rudder-discards-channel": func() error {
					return nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel", "test-products-channel"},
					}, nil
				},
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel"},
					}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Nil(t, output.ImportingJobIDs)
		require.Zero(t, output.ImportingCount)
		require.Nil(t, output.ImportingParameters)
		require.Equal(t, []int64{1001, 1003, 1002, 1004}, output.FailedJobIDs)
		require.Equal(t, 4, output.FailedCount)
		require.Contains(t, output.FailedReason, assert.AnError.Error())
		require.Equal(t, "test-destination", output.DestinationID)
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload sort based on latest job id", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return nil, assert.AnError
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_sort_records.txt",
		})
		require.Equal(t, []int64{1002, 1003, 1001, 1004}, output.ImportingJobIDs)
		require.Equal(t, 4, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}], "importCount":4}`, string(output.ImportingParameters))
		require.Nil(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload latest discards offset", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", &model.ChannelResponse{
			ChannelID: "test-users-channel",
			SnowpipeSchema: map[string]string{
				"ID":          "int",
				"NAME":        "int",
				"AGE":         "int",
				"RECEIVED_AT": "datetime",
			},
		})
		sm.channelCache.Store("PRODUCTS", &model.ChannelResponse{
			ChannelID: "test-products-channel",
			SnowpipeSchema: map[string]string{
				"ID":          "int",
				"PRODUCT_ID":  "int",
				"PRICE":       "float",
				"IN_STOCK":    "boolean",
				"RECEIVED_AT": "datetime",
			},
		})

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return nil, assert.AnError
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_sort_records.txt",
		})
		require.Equal(t, []int64{1002, 1003, 1001, 1004}, output.ImportingJobIDs)
		require.Equal(t, 4, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2},{"channelId":"test-rudder-discards-channel","offset":"1004","table":"RUDDER_DISCARDS","failed":false,"reason":"","count":4}], "importCount":4}`, string(output.ImportingParameters))
		require.Nil(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload failed some events", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: false, Errors: []model.InsertError{{Message: assert.AnError.Error()}}}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return nil, assert.AnError
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})
		require.Equal(t, []int64{1001, 1003}, output.ImportingJobIDs)
		require.Equal(t, 2, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-users-channel","offset":"1003","table":"USERS","failed":false,"reason":"","count":2}], "importCount": 2}`, string(output.ImportingParameters))
		require.Equal(t, []int64{1002, 1004}, output.FailedJobIDs)
		require.Equal(t, 2, output.FailedCount)
		require.Contains(t, output.FailedReason, assert.AnError.Error())
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload with some events succeeding and some aborting", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)

		sm.api = &mockAPI{
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{
						Success:              false,
						SnowflakeAPIMessage:  "Unknown error occurred",
						SnowflakeAPIHttpCode: http.StatusBadRequest,
					}, nil
				},
			},
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{Success: true}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_records.txt",
		})

		// Verify output: USERS table succeeds (jobs 1001, 1003), PRODUCTS table aborts (jobs 1002, 1004)
		require.Equal(t, common.AsyncUploadOutput{
			ImportingJobIDs:     []int64{1001, 1003},
			ImportingCount:      2,
			ImportingParameters: []byte(`{"importId":[{"channelId":"test-users-channel","offset":"1003","table":"USERS","failed":false,"reason":"","count":2}],"importCount":2}`),
			JobImportingParameters: map[int64]json.RawMessage{
				1001: []byte(`{"table":"USERS"}`),
				1003: []byte(`{"table":"USERS"}`),
			},
			AbortJobIDs:   []int64{1002, 1004},
			AbortCount:    2,
			AbortReason:   output.AbortReason,
			DestinationID: "test-destination",
		}, output)
		require.Contains(t, output.AbortReason, "Unknown error occurred")

		// Verify stats
		require.Equal(t, map[string]float64{
			"importing": 2,
			"aborted":   2,
		}, map[string]float64{
			"importing": statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
				"module":        "batch_router",
				"workspaceId":   "test-workspace",
				"destType":      "SNOWPIPE_STREAMING",
				"destinationId": "test-destination",
				"status":        "importing",
			}).LastValue(),
			"aborted": statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
				"module":        "batch_router",
				"workspaceId":   "test-workspace",
				"destType":      "SNOWPIPE_STREAMING",
				"destinationId": "test-destination",
				"status":        "aborted",
			}).LastValue(),
		})
	})

	t.Run("Upload success", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return nil, assert.AnError
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_sort_records.txt",
		})
		require.Equal(t, []int64{1002, 1003, 1001, 1004}, output.ImportingJobIDs)
		require.Equal(t, 4, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}],"importCount":4}`, string(output.ImportingParameters))
		require.Len(t, output.JobImportingParameters, 4)
		for jobID, table := range map[int64]string{1001: "USERS", 1002: "PRODUCTS", 1003: "PRODUCTS", 1004: "USERS"} {
			require.JSONEq(t, `{"table":"`+table+`"}`, string(output.JobImportingParameters[jobID]))
		}
		require.Nil(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Upload with duplicate ids in batch", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true},
						},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_duplicate_records.txt",
		})
		require.Equal(t, []int64{1001, 1003, 1005, 1007, 1002, 1004, 1006, 1008}, output.ImportingJobIDs)
		require.Equal(t, 8, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-users-channel","offset":"1007","table":"USERS","failed":false,"reason":"","count":4},{"channelId":"test-products-channel","offset":"1008","table":"PRODUCTS","failed":false,"reason":"","count":4}],"importCount":8}`, string(output.ImportingParameters))
		require.Nil(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 8, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_duplicate_events", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"reason":        "batch",
		}).LastValue())
	})

	t.Run("Upload with duplicate ids due to offset", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "1002"},
						},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_sort_records.txt",
		})
		require.Equal(t, []int64{1002, 1003, 1001, 1004}, output.ImportingJobIDs)
		require.Equal(t, 4, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}],"importCount":4}`, string(output.ImportingParameters))
		require.Nil(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
		require.EqualValues(t, 0, statsStore.Get("snowpipe_streaming_duplicate_events", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"reason":        "batch",
		}).LastValue())
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_duplicate_events", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"reason":        "offset",
		}).LastValue())
	})

	t.Run("Upload with duplicate ids due to offset with bulk status enabled", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		conf := config.New()
		conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "1002"},
						},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_sort_records.txt",
		})
		require.Equal(t, []int64{1002, 1003, 1001, 1004}, output.ImportingJobIDs)
		require.Equal(t, 4, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}],"importCount":4}`, string(output.ImportingParameters))
		require.Nil(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
		require.EqualValues(t, 0, statsStore.Get("snowpipe_streaming_duplicate_events", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"reason":        "batch",
		}).LastValue())
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_duplicate_events", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"reason":        "offset",
		}).LastValue())
	})

	t.Run("Upload with duplicate ids due to offset with bulk status enabled but failed to get bulk status for all channels", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		conf := config.New()
		conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)
		sm.channelCache.Store("PRODUCTS", productsChannelResponse)

		sm.api = &mockAPI{
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-users-channel", "test-products-channel"},
						Statuses: map[string]*model.StatusResponse{},
					}, nil
				},
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-users-channel": {Valid: true, Success: true, Offset: "1002"},
						},
					}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "1002"},
						},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_sort_records.txt",
		})
		require.Equal(t, []int64{1002, 1003, 1001, 1004}, output.ImportingJobIDs)
		require.Equal(t, 4, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}],"importCount":4}`, string(output.ImportingParameters))
		require.Nil(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
		require.Equal(t, "test-destination", output.DestinationID)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "importing",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
		require.EqualValues(t, 0, statsStore.Get("snowpipe_streaming_duplicate_events", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"reason":        "batch",
		}).LastValue())
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_duplicate_events", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"reason":        "offset",
		}).LastValue())
	})

	t.Run("Upload success but with a 404 error in the first call to insert", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.channelCache.Store("RUDDER_DISCARDS", rudderDiscardsChannelResponse)
		sm.channelCache.Store("USERS", usersChannelResponse)

		productsCount := 0
		productSchema := map[string]string{
			"ID":          "int",
			"PRODUCT_ID":  "string",
			"PRICE":       "float",
			"IN_STOCK":    "boolean",
			"RECEIVED_AT": "datetime",
		}

		sm.api = &mockAPI{
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				// For the first call to createChannel, we return a channel for which the insert will return a 404 error
				// For the second call to createChannel, we return a channel for which the insert will be successful
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					if productsCount == 0 {
						productsCount++
						return &model.ChannelResponse{
							Success:        true,
							ChannelID:      "invalid-test-products-channel",
							SnowpipeSchema: productSchema,
						}, nil
					}
					return &model.ChannelResponse{
						Success:        true,
						ChannelID:      "test-products-channel",
						SnowpipeSchema: productSchema,
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"invalid-test-products-channel": func() error {
					return nil
				},
			},
			insertOutputMap: map[string]func() (*model.InsertResponse, error){
				"test-users-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"test-products-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
				"invalid-test-products-channel": func() (*model.InsertResponse, error) {
					return nil, internalapi.ErrChannelNotFound
				},
				"test-rudder-discards-channel": func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				},
			},
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-users-channel": {Valid: true, Success: true},
						},
					}, nil
				},
				"invalid-test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"invalid-test-products-channel": {Valid: true, Success: true},
						},
					}, nil
				},
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true},
						},
					}, nil
				},
			},
		}
		output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{
			Destination: destination,
			FileName:    "testdata/successful_sort_records.txt",
		})
		require.Equal(t, []int64{1002, 1003, 1001, 1004}, output.ImportingJobIDs)
		require.Equal(t, 4, output.ImportingCount)
		require.JSONEq(t, `{"importId":[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}],"importCount":4}`, string(output.ImportingParameters))
		require.Nil(t, output.FailedJobIDs)
		require.Zero(t, output.FailedCount)
	})

	t.Run("Poll with invalid importID", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: "invalid",
		})
		require.False(t, output.InProgress)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.Equal(t, http.StatusBadRequest, output.StatusCode)
		require.NotEmpty(t, output.Error)
	})

	t.Run("Poll in progress", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "0", LatestInsertedOffset: "1003"},
							"test-users-channel":    {Valid: true, Success: true, Offset: "0", LatestInsertedOffset: "1004"},
						},
					}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.True(t, output.InProgress)
	})

	t.Run("Poll status invalid, recreated channel but still status is invalid", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-products-channel": {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-users-channel": {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-products-channel"}, nil
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-users-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"invalid status response after recreation with valid: false, success: false","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"invalid status response after recreation with valid: false, success: false","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status invalid, recreated channel failed", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return nil, fmt.Errorf("failed to recreate channel")
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return nil, fmt.Errorf("failed to recreate channel")
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"recreating channel: failed to recreate channel","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"recreating channel: failed to recreate channel","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status invalid, recreated channel but getting status failed", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					return nil, fmt.Errorf("failed to get status")
				},
				"test-recreated-users-channel": func() (*model.BulkStatusResponse, error) {
					return nil, fmt.Errorf("failed to get status")
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-products-channel"}, nil
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-users-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"getting status after channel recreation: failed to get bulk status: failed to get status","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"getting status after channel recreation: failed to get bulk status: failed to get status","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status invalid, recreated channel and status is successful", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-products-channel": {Valid: true, Success: true, Offset: "1003"},
						},
					}, nil
				},
				"test-recreated-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-users-channel": {Valid: true, Success: true, Offset: "1004"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-products-channel"}, nil
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-users-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.False(t, output.HasFailed)
		require.False(t, output.HasWarning)
		require.Empty(t, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "succeeded",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status failed with deletion error", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-products-channel": {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-users-channel": {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return assert.AnError
				},
				"test-products-channel": func() error {
					return assert.AnError
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-products-channel"}, nil
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-users-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"invalid status response after recreation with valid: false, success: false","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"invalid status response after recreation with valid: false, success: false","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status invalid, recreated channel but still status is invalid with bulk status enabled", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		conf := config.New()
		conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-products-channel": {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-users-channel": {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-products-channel"}, nil
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-users-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"invalid status response after recreation with valid: false, success: false","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"invalid status response after recreation with valid: false, success: false","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status invalid, recreated channel failed with bulk status enabled", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		conf := config.New()
		conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return nil, fmt.Errorf("failed to recreate channel")
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return nil, fmt.Errorf("failed to recreate channel")
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"recreating channel: failed to recreate channel","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"recreating channel: failed to recreate channel","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status invalid, recreated channel but getting status failed with bulk status enabled", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		conf := config.New()
		conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					return nil, fmt.Errorf("failed to get status")
				},
				"test-recreated-users-channel": func() (*model.BulkStatusResponse, error) {
					return nil, fmt.Errorf("failed to get status")
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-products-channel"}, nil
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-users-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"getting status after channel recreation: failed to get bulk status: failed to get status","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"getting status after channel recreation: failed to get bulk status: failed to get status","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status invalid, recreated channel and status is successful with bulk status enabled", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		conf := config.New()
		conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-products-channel": {Valid: true, Success: true, Offset: "1003"},
						},
					}, nil
				},
				"test-recreated-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-users-channel": {Valid: true, Success: true, Offset: "1004"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return nil
				},
				"test-products-channel": func() error {
					return nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-products-channel"}, nil
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-users-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.False(t, output.HasFailed)
		require.False(t, output.HasWarning)
		require.Empty(t, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "succeeded",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll status failed with deletion error with bulk status enabled", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		conf := config.New()
		conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)

		sm := New(conf, logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: false, Success: false, Offset: "0"},
							"test-users-channel":    {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-products-channel": {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
				"test-recreated-users-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-users-channel": {Valid: false, Success: false, Offset: "0"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-users-channel": func() error {
					return assert.AnError
				},
				"test-products-channel": func() error {
					return assert.AnError
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-products-channel"}, nil
				},
				"USERS": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-users-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"invalid status response after recreation with valid: false, success: false","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"invalid status response after recreation with valid: false, success: false","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll error", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{Success: true}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
				"test-users-channel": func() error {
					return nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.JSONEq(t, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"channel not found in bulk status: test-products-channel","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"channel not found in bulk status: test-users-channel","count":2}]`, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll success", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-products-channel", "test-users-channel"): func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "1003"},
							"test-users-channel":    {Valid: true, Success: true, Offset: "1004"},
						},
					}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.False(t, output.HasFailed)
		require.False(t, output.HasWarning)
		require.Empty(t, output.FailedJobParameters)
		require.EqualValues(t, 4, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "succeeded",
		}).LastValue())
		require.Zero(t, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
	})

	t.Run("Poll 404 channel not found - successful recreation", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS"}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		getStatusCallCount := 0
		createChannelCallCount := 0
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					getStatusCallCount++
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
				"recreated-products-channel": func() (*model.BulkStatusResponse, error) {
					getStatusCallCount++
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"recreated-products-channel": {Success: true, Valid: true, Offset: "1003"},
						},
					}, nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					createChannelCallCount++
					return &model.ChannelResponse{Success: true, ChannelID: "recreated-products-channel"}, nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, 2, getStatusCallCount)
		require.Equal(t, 1, createChannelCallCount)
	})

	t.Run("Poll 404 channel not found - recreation fails", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS"}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)
		createChannelCallCount := 0

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success:  true,
						NotFound: []string{"test-products-channel"},
					}, nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"PRODUCTS": func() (*model.ChannelResponse, error) {
					createChannelCallCount++
					return nil, fmt.Errorf("failed to recreate channel")
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, 1, createChannelCallCount)
	})

	t.Run("Poll caching", func(t *testing.T) {
		importID := `[{"channelId":"test-channel-1","offset":"1","table":"1","failed":false,"reason":"","count":1},{"channelId":"test-channel-2","offset":"2","table":"2","failed":false,"reason":"","count":2},{"channelId":"test-channel-3","offset":"3","table":"3","failed":false,"reason":"","count":3},{"channelId":"test-channel-4","offset":"4","table":"4","failed":false,"reason":"","count":4}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		statusCalls := 0
		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				bulkStatusKey("test-channel-1", "test-channel-2", "test-channel-3", "test-channel-4"): func() (*model.BulkStatusResponse, error) {
					statusCalls++
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-channel-1": {Valid: false, Success: true},
							"test-channel-2": {Valid: true, Success: false},
							"test-channel-3": {Valid: true, Success: true, Offset: "0", LatestInsertedOffset: "3"},
							"test-channel-4": {Valid: true, Success: true, Offset: "4", LatestInsertedOffset: "4"},
						},
					}, nil
				},
				"test-recreated-channel-1": func() (*model.BulkStatusResponse, error) {
					statusCalls++
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-recreated-channel-1": {Valid: false, Success: true, Offset: "1"},
						},
					}, nil
				},
			},
			createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
				"1": func() (*model.ChannelResponse, error) {
					return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-channel-1"}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-channel-1": func() error {
					return nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.True(t, output.InProgress)

		t.Log("Polling again should not call getBulkStatus for channels 1, 2 and 4 since they already reached the terminal state")
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-channel-3": func() (*model.BulkStatusResponse, error) {
					statusCalls++
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-channel-3": {Valid: true, Success: true, Offset: "3"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-channel-1": func() error {
					return nil
				},
				"test-channel-2": func() error {
					return nil
				},
			},
		}
		output = sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.Complete)
		require.True(t, output.HasFailed)
		require.Equal(t, `[{"channelId":"test-channel-1","offset":"1","table":"1","failed":true,"reason":"invalid status response after recreation with valid: false, success: true","count":1},{"channelId":"test-channel-2","offset":"2","table":"2","failed":true,"reason":"failed to get status with success: false","count":2},{"channelId":"test-channel-3","offset":"3","table":"3","failed":false,"reason":"","count":3},{"channelId":"test-channel-4","offset":"4","table":"4","failed":false,"reason":"","count":4}]`, output.FailedJobParameters)
		require.EqualValues(t, 3, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "failed",
		}).LastValue())
		require.EqualValues(t, 7, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
			"status":        "succeeded",
		}).LastValue())
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_polling_in_progress", stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "test-workspace",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "test-destination",
		}).LastValue())
		require.Equal(t, 3, statusCalls) // 1 bulk poll + 1 recreation bulk poll + 1 second poll
	})

	// Unexpected polling state encountered mark events as failed
	t.Run("Poll marks imports as failed when unexpected polling state is encountered", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "1005", LatestInsertedOffset: "1003"},
						},
					}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
			},
		}
		output := sm.Poll(context.Background(), common.AsyncPoll{
			ImportId: importID,
		})
		require.False(t, output.InProgress)
		require.True(t, output.Complete)
		require.Equal(t, http.StatusOK, output.StatusCode)
		require.True(t, output.HasFailed)
		require.JSONEq(t, output.FailedJobParameters, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"unexpected polling state encountered, latestCommittedOffset=1005, latestInsertedOffset=1003, expectedOffset=1003","count":2}]`)
	})

	t.Run("Poll marks in-progress imports as failed after threshold", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "0", LatestInsertedOffset: "1003"},
						},
					}, nil
				},
			},
			// At the threshold the channel is re-checked via single-channel status.
			// It reports valid, so the channel is treated as genuinely stuck.
			getStatusOutputMap: map[string]func() (*model.StatusResponse, error){
				"test-products-channel": func() (*model.StatusResponse, error) {
					return &model.StatusResponse{Valid: true, Success: true, Offset: "0", LatestInsertedOffset: "1003"}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
			},
		}

		now := time.Now().UTC()
		sm.now = func() time.Time { return now }

		first := sm.Poll(context.Background(), common.AsyncPoll{ImportId: importID})
		require.True(t, first.InProgress)

		now = now.Add(1 * time.Hour)
		second := sm.Poll(context.Background(), common.AsyncPoll{ImportId: importID})
		require.False(t, second.InProgress)
		require.True(t, second.Complete)
		require.Equal(t, http.StatusOK, second.StatusCode)
		require.True(t, second.HasFailed)
		require.JSONEq(t, second.FailedJobParameters, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"events still in progress after threshold: 1h0m0s > 15m0s","count":2}]`)
	})

	t.Run("Poll recovers invalid channel at threshold without stuck-pipeline alert", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			// Bulk status silently reports the broken channel as valid (snowflake-ingest-java#1154).
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "0", LatestInsertedOffset: "1003"},
						},
					}, nil
				},
			},
			// Single-channel status surfaces the real state: the channel is invalid.
			getStatusOutputMap: map[string]func() (*model.StatusResponse, error){
				"test-products-channel": func() (*model.StatusResponse, error) {
					return &model.StatusResponse{Valid: false, Success: false}, nil
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
			},
		}

		now := time.Now().UTC()
		sm.now = func() time.Time { return now }

		first := sm.Poll(context.Background(), common.AsyncPoll{ImportId: importID})
		require.True(t, first.InProgress)

		now = now.Add(1 * time.Hour)
		second := sm.Poll(context.Background(), common.AsyncPoll{ImportId: importID})
		require.False(t, second.InProgress)
		require.True(t, second.Complete)
		require.Equal(t, http.StatusOK, second.StatusCode)
		require.True(t, second.HasFailed)
		// Failed via the per-channel invalid path, not the stuck-pipeline path.
		require.JSONEq(t, second.FailedJobParameters, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"channel reported invalid by per-channel status check after threshold","count":2}]`)
	})

	t.Run("Poll treats inconclusive single-channel check at threshold as stuck", func(t *testing.T) {
		importID := `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2}]`
		statsStore, err := memstats.New()
		require.NoError(t, err)

		sm := New(config.New(), logger.NOP, statsStore, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"test-products-channel": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{
						Success: true,
						Statuses: map[string]*model.StatusResponse{
							"test-products-channel": {Valid: true, Success: true, Offset: "0", LatestInsertedOffset: "1003"},
						},
					}, nil
				},
			},
			// Single-channel status check errors out: we cannot confirm invalidity,
			// so the channel is treated as genuinely stuck (fail-safe).
			getStatusOutputMap: map[string]func() (*model.StatusResponse, error){
				"test-products-channel": func() (*model.StatusResponse, error) {
					return nil, errors.New("service unavailable")
				},
			},
			deleteChannelOutputMap: map[string]func() error{
				"test-products-channel": func() error {
					return nil
				},
			},
		}

		now := time.Now().UTC()
		sm.now = func() time.Time { return now }

		first := sm.Poll(context.Background(), common.AsyncPoll{ImportId: importID})
		require.True(t, first.InProgress)

		now = now.Add(1 * time.Hour)
		second := sm.Poll(context.Background(), common.AsyncPoll{ImportId: importID})
		require.False(t, second.InProgress)
		require.True(t, second.Complete)
		require.Equal(t, http.StatusOK, second.StatusCode)
		require.True(t, second.HasFailed)
		require.JSONEq(t, second.FailedJobParameters, `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":true,"reason":"events still in progress after threshold: 1h0m0s > 15m0s","count":2}]`)
	})

	t.Run("GetUploadStats", func(t *testing.T) {
		tests := []struct {
			name                  string
			failedJobParameters   string
			importingList         []*jobsdb.JobT
			expectedStatusCode    int
			expectedError         bool
			expectedFailedKeys    []int64
			expectedFailedReasons map[int64]string
			expectedSucceededKeys []int64
		}{
			{
				name:                "invalid importInfo",
				failedJobParameters: "invalid",
				expectedStatusCode:  http.StatusBadRequest,
				expectedError:       true,
			},
			{
				name:                "success and failed events",
				failedJobParameters: `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"users polling failed","count":2}]`,
				importingList: []*jobsdb.JobT{
					{
						JobID:        1001,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
					{
						JobID:        1002,
						EventPayload: []byte(`{"metadata":{"table":"PRODUCTS"}}`),
					},
					{
						JobID:        1003,
						EventPayload: []byte(`{"metadata":{"table":"PRODUCTS"}}`),
					},
					{
						JobID:        1004,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
				},
				expectedStatusCode:    http.StatusOK,
				expectedFailedKeys:    []int64{1001, 1004},
				expectedFailedReasons: map[int64]string{1001: "users polling failed", 1004: "users polling failed"},
				expectedSucceededKeys: []int64{1002, 1003},
			},
			{
				name:                "failed events with specific job ID range",
				failedJobParameters: `[{"channelId":"test-users-channel","offset":"1010","table":"USERS","failed":true,"reason":"partial failure","count":5,"failedJobIds":{"start":1008,"end":1009}}]`,
				importingList: []*jobsdb.JobT{
					{
						JobID:        1006,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
					{
						JobID:        1008,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
					{
						JobID:        1009,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
					{
						JobID:        1010,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
				},
				expectedStatusCode:    http.StatusOK,
				expectedFailedKeys:    []int64{1008, 1009},
				expectedFailedReasons: map[int64]string{1008: "partial failure", 1009: "partial failure"},
				expectedSucceededKeys: []int64{1006, 1010},
			},
			{
				name:                "failed events with job ID range - all jobs outside range",
				failedJobParameters: `[{"channelId":"test-users-channel","offset":"1010","table":"USERS","failed":true,"reason":"range failure","count":3,"failedJobIds":{"start":2000,"end":2005}}]`,
				importingList: []*jobsdb.JobT{
					{
						JobID:        1001,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
					{
						JobID:        1002,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
				},
				expectedStatusCode:    http.StatusOK,
				expectedFailedKeys:    nil,
				expectedFailedReasons: map[int64]string{},
				expectedSucceededKeys: []int64{1001, 1002},
			},
			{
				name:                "failed events with job ID range - all jobs inside range",
				failedJobParameters: `[{"channelId":"test-users-channel","offset":"1010","table":"USERS","failed":true,"reason":"complete range failure","count":3,"failedJobIds":{"start":1001,"end":1003}}]`,
				importingList: []*jobsdb.JobT{
					{
						JobID:        1001,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
					{
						JobID:        1002,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
					{
						JobID:        1003,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
				},
				expectedStatusCode:    http.StatusOK,
				expectedFailedKeys:    []int64{1001, 1002, 1003},
				expectedFailedReasons: map[int64]string{1001: "complete range failure", 1002: "complete range failure", 1003: "complete range failure"},
				expectedSucceededKeys: nil,
			},
			{
				name:                "mixed success, failed without range, and failed with range",
				failedJobParameters: `[{"channelId":"test-products-channel","offset":"1005","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1010","table":"USERS","failed":true,"reason":"all users failed","count":2},{"channelId":"test-orders-channel","offset":"1015","table":"ORDERS","failed":true,"reason":"partial orders failure","count":3,"failedJobIds":{"start":2008,"end":2009}}]`,
				importingList: []*jobsdb.JobT{
					{
						JobID:        1001,
						EventPayload: []byte(`{"metadata":{"table":"PRODUCTS"}}`),
					},
					{
						JobID:        1002,
						EventPayload: []byte(`{"metadata":{"table":"USERS"}}`),
					},
					{
						JobID:        2007,
						EventPayload: []byte(`{"metadata":{"table":"ORDERS"}}`),
					},
					{
						JobID:        2008,
						EventPayload: []byte(`{"metadata":{"table":"ORDERS"}}`),
					},
					{
						JobID:        2009,
						EventPayload: []byte(`{"metadata":{"table":"ORDERS"}}`),
					},
					{
						JobID:        2010,
						EventPayload: []byte(`{"metadata":{"table":"ORDERS"}}`),
					},
				},
				expectedStatusCode:    http.StatusOK,
				expectedFailedKeys:    []int64{1002, 2008, 2009},
				expectedFailedReasons: map[int64]string{1002: "all users failed", 2008: "partial orders failure", 2009: "partial orders failure"},
				expectedSucceededKeys: []int64{1001, 2007, 2010},
			},
			{
				name:                "table from job status parameters",
				failedJobParameters: `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"users polling failed","count":2}]`,
				importingList: []*jobsdb.JobT{
					{
						JobID:         1001,
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importIdRef":"ref","importCount":4,"metadata":{"table":"USERS"}}`)},
					},
					{
						JobID:         1002,
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importIdRef":"ref","importCount":4,"metadata":{"table":"PRODUCTS"}}`)},
					},
					{
						JobID:         1003,
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importIdRef":"ref","importCount":4,"metadata":{"table":"PRODUCTS"}}`)},
					},
					{
						JobID:         1004,
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importIdRef":"ref","importCount":4,"metadata":{"table":"USERS"}}`)},
					},
				},
				expectedStatusCode:    http.StatusOK,
				expectedFailedKeys:    []int64{1001, 1004},
				expectedFailedReasons: map[int64]string{1001: "users polling failed", 1004: "users polling failed"},
				expectedSucceededKeys: []int64{1002, 1003},
			},
			{
				name:                "table from event payload when job status parameters have none",
				failedJobParameters: `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"users polling failed","count":2}]`,
				importingList: []*jobsdb.JobT{
					{
						JobID:         1001,
						EventPayload:  []byte(`{"metadata":{"table":"USERS"}}`),
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importIdRef":"ref","importCount":2}`)},
					},
					{
						JobID:         1002,
						EventPayload:  []byte(`{"metadata":{"table":"PRODUCTS"}}`),
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importIdRef":"ref","importCount":2}`)},
					},
				},
				expectedStatusCode:    http.StatusOK,
				expectedFailedKeys:    []int64{1001},
				expectedFailedReasons: map[int64]string{1001: "users polling failed"},
				expectedSucceededKeys: []int64{1002},
			},
			{
				name:                "table from job status parameters and event payload",
				failedJobParameters: `[{"channelId":"test-products-channel","offset":"1003","table":"PRODUCTS","failed":false,"reason":"","count":2},{"channelId":"test-users-channel","offset":"1004","table":"USERS","failed":true,"reason":"users polling failed","count":2}]`,
				importingList: []*jobsdb.JobT{
					{
						JobID:         1001,
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importCount":3,"metadata":{"table":"USERS"}}`)},
					},
					{
						JobID:         1002,
						EventPayload:  []byte(`{"metadata":{"table":"PRODUCTS"}}`),
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importCount":3}`)},
					},
					{
						JobID:         1003,
						EventPayload:  []byte(`{"metadata":{"table":"USERS"}}`),
						LastJobStatus: jobsdb.JobStatusT{Parameters: []byte(`{"importCount":3,"metadata":{"table":"PRODUCTS"}}`)},
					},
				},
				expectedStatusCode:    http.StatusOK,
				expectedFailedKeys:    []int64{1001},
				expectedFailedReasons: map[int64]string{1001: "users polling failed"},
				expectedSucceededKeys: []int64{1002, 1003},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				statsStore, err := memstats.New()
				require.NoError(t, err)

				sm := New(config.New(), logger.NOP, statsStore, destination)
				output := sm.GetUploadStats(common.GetUploadStatsInput{
					FailedJobParameters: tt.failedJobParameters,
					ImportingList:       tt.importingList,
				})

				require.Equal(t, tt.expectedStatusCode, output.StatusCode)

				if tt.expectedError {
					require.NotEmpty(t, output.Error)
				} else {
					require.Equal(t, tt.expectedFailedKeys, output.Metadata.FailedKeys)
					require.Equal(t, tt.expectedFailedReasons, output.Metadata.FailedReasons)
					require.Equal(t, tt.expectedSucceededKeys, output.Metadata.SucceededKeys)
				}
			})
		}
	})

	t.Run("getBulkStatus batches and merges responses", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			channelCount  int
			reloadSize    int
			expectedSizes []int
		}{
			{name: "150 channels by default", channelCount: 150, expectedSizes: []int{100, 50}},
			{name: "500 channels by default", channelCount: 500, expectedSizes: slices.Repeat([]int{100}, 5)},
			{name: "1000 channels by default", channelCount: 1000, expectedSizes: slices.Repeat([]int{100}, 10)},
			{name: "1001 channels by default", channelCount: 1001, expectedSizes: append(slices.Repeat([]int{100}, 10), 1)},
			{name: "reloaded smaller batch size", channelCount: 200, reloadSize: 40, expectedSizes: slices.Repeat([]int{40}, 5)},
			{name: "reloaded larger batch size", channelCount: 600, reloadSize: 250, expectedSizes: []int{250, 250, 100}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				conf := config.New()
				sm := New(conf, logger.NOP, stats.NOP, destination)
				if tc.reloadSize > 0 {
					conf.Set("SnowpipeStreaming.bulkStatusBatchSize", tc.reloadSize)
				}

				channelIDs := make([]string, tc.channelCount)
				expectedStatuses := make(map[string]*model.StatusResponse)
				var expectedNotFound []string
				for i := range channelIDs {
					channelIDs[i] = fmt.Sprintf("channel-%04d", i)
					if i%2 == 0 {
						expectedStatuses[channelIDs[i]] = &model.StatusResponse{Success: true, Offset: "5", Valid: true}
					} else {
						expectedNotFound = append(expectedNotFound, channelIDs[i])
					}
				}

				var callSizes []int
				responses := make(map[string]func() (*model.BulkStatusResponse, error))
				start := 0
				for _, size := range tc.expectedSizes {
					chunk := channelIDs[start : start+size]
					start += size
					statuses := make(map[string]*model.StatusResponse)
					var notFound []string
					for _, id := range chunk {
						if status, ok := expectedStatuses[id]; ok {
							statuses[id] = status
						} else {
							notFound = append(notFound, id)
						}
					}
					responses[strings.Join(chunk, ",")] = func() (*model.BulkStatusResponse, error) {
						callSizes = append(callSizes, len(chunk))
						return &model.BulkStatusResponse{Success: true, Statuses: statuses, NotFound: notFound}, nil
					}
				}
				sm.api = &mockAPI{getBulkStatusOutputMap: responses}

				statuses, notFound, err := sm.getBulkStatus(context.Background(), channelIDs)
				require.NoError(t, err)
				require.Equal(t, tc.expectedSizes, callSizes)
				require.Equal(t, expectedStatuses, statuses)
				require.Equal(t, expectedNotFound, notFound)
			})
		}
	})

	t.Run("provideInProgressImportInfos", func(t *testing.T) {
		tests := []struct {
			name                       string
			infos                      []*importInfo
			prePopulatedCache          map[string]*importInfo
			mockGetBulkStatusResponses map[string]func() (*model.BulkStatusResponse, error)
			mockDeleteChannelResponses map[string]func() error
			mockCreateChannelResponses map[string]func() (*model.ChannelResponse, error)
			expectedInProgress         bool
			expectedCacheSize          int
			expectedFailedChannels     []string
			expectedResetInfos         []string                 // ChannelIDs that should have Failed=false and FailedJobIds=nil
			expectedFailedJobIds       map[string]*failedJobIds // ChannelID -> expected FailedJobIds for failed channels
		}{
			{
				name:               "empty infos slice",
				infos:              []*importInfo{},
				expectedInProgress: false,
				expectedCacheSize:  0,
			},
			{
				name: "single info already processed (cached)",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				prePopulatedCache: map[string]*importInfo{
					"test-channel-1": {
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
						Failed:    false,
					},
				},
				expectedInProgress: false,
				expectedCacheSize:  1,
			},
			{
				name: "single info - getImportStatus returns error",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{Success: true}, nil
					},
				},
				expectedInProgress:     false,
				expectedCacheSize:      1,
				expectedFailedChannels: []string{"test-channel-1"},
			},
			{
				name: "single info - in progress (flushing)",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "50",
									LatestInsertedOffset: "100",
								},
							},
						}, nil
					},
				},
				expectedInProgress: true,
				expectedCacheSize:  0, // In progress items not cached
				expectedResetInfos: []string{"test-channel-1"},
			},
			{
				name: "single info - completed successfully",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "100",
									LatestInsertedOffset: "100",
								},
							},
						}, nil
					},
				},
				expectedInProgress: false,
				expectedCacheSize:  1,
				expectedResetInfos: []string{"test-channel-1"},
			},
			{
				name: "single info - events lost scenario",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "50",
									LatestInsertedOffset: "50",
								},
							},
						}, nil
					},
				},
				expectedInProgress:     false,
				expectedCacheSize:      1,
				expectedFailedChannels: []string{"test-channel-1"},
				expectedFailedJobIds: map[string]*failedJobIds{
					"test-channel-1": {
						Start: 51,
						End:   100,
					},
				},
			},
			{
				name: "multiple infos - mixed scenarios",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
					{
						ChannelID: "test-channel-2", // Pre-cached
						Offset:    "200",
						Table:     "PRODUCTS",
						Count:     3,
					},
					{
						ChannelID: "test-channel-3",
						Offset:    "300",
						Table:     "ORDERS",
						Count:     7,
					},
					{
						ChannelID: "test-channel-4",
						Offset:    "400",
						Table:     "INVENTORY",
						Count:     2,
					},
				},
				prePopulatedCache: map[string]*importInfo{
					"test-channel-2": {
						ChannelID: "test-channel-2",
						Offset:    "200",
						Table:     "PRODUCTS",
						Count:     3,
						Failed:    false,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					bulkStatusKey("test-channel-1", "test-channel-3", "test-channel-4"): func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-3": {
									Valid:                true,
									Success:              true,
									Offset:               "250",
									LatestInsertedOffset: "300",
								},
								"test-channel-4": {
									Valid:                true,
									Success:              true,
									Offset:               "400",
									LatestInsertedOffset: "400",
								},
							},
						}, nil
					},
				},
				expectedInProgress:     true, // Because channel-3 is in progress
				expectedCacheSize:      3,    // channel-1 (failed) + channel-2 (pre-existing) + channel-4 (completed)
				expectedFailedChannels: []string{"test-channel-1"},
				expectedResetInfos:     []string{"test-channel-3", "test-channel-4"},
			},
			{
				name: "all infos in progress",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
					{
						ChannelID: "test-channel-2",
						Offset:    "200",
						Table:     "PRODUCTS",
						Count:     3,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					bulkStatusKey("test-channel-1", "test-channel-2"): func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "50",
									LatestInsertedOffset: "100",
								},
								"test-channel-2": {
									Valid:                true,
									Success:              true,
									Offset:               "150",
									LatestInsertedOffset: "200",
								},
							},
						}, nil
					},
				},
				expectedInProgress: true,
				expectedCacheSize:  0, // None cached when in progress
				expectedResetInfos: []string{"test-channel-1", "test-channel-2"},
			},
			{
				name: "all infos completed or failed",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
					{
						ChannelID: "test-channel-2",
						Offset:    "200",
						Table:     "PRODUCTS",
						Count:     3,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					bulkStatusKey("test-channel-1", "test-channel-2"): func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "100",
									LatestInsertedOffset: "100",
								},
							},
						}, nil
					},
				},
				expectedInProgress:     false,
				expectedCacheSize:      2,
				expectedFailedChannels: []string{"test-channel-2"},
				expectedResetInfos:     []string{"test-channel-1"},
			},
			{
				name: "info state reset - failed info becomes successful",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
						Failed:    true,
						Reason:    "previous error",
						FailedJobIds: &failedJobIds{
							Start: math.MinInt64 + 1,
							End:   10,
						},
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "100",
									LatestInsertedOffset: "100",
								},
							},
						}, nil
					},
				},
				expectedInProgress: false,
				expectedCacheSize:  1,
				expectedResetInfos: []string{"test-channel-1"},
			},
			{
				name: "invalid status response - valid=false",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {Valid: false, Success: true, Offset: "100"},
							},
						}, nil
					},
					"test-recreated-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-recreated-channel-1": {Valid: false, Success: true, Offset: "100"},
							},
						}, nil
					},
				},
				mockDeleteChannelResponses: map[string]func() error{
					"test-channel-1": func() error {
						return nil
					},
				},
				mockCreateChannelResponses: map[string]func() (*model.ChannelResponse, error){
					"USERS": func() (*model.ChannelResponse, error) {
						return &model.ChannelResponse{Success: true, Valid: true, ChannelID: "test-recreated-channel-1"}, nil
					},
				},
				expectedInProgress:     false,
				expectedCacheSize:      1,
				expectedFailedChannels: []string{"test-channel-1"},
			},
			{
				name: "invalid status response - success=false",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {Valid: true, Success: false, Offset: "100"},
							},
						}, nil
					},
				},
				expectedInProgress:     false,
				expectedCacheSize:      1,
				expectedFailedChannels: []string{"test-channel-1"},
			},
			{
				name: "empty Offset - treated as in progress",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "",
									LatestInsertedOffset: "100",
								},
							},
						}, nil
					},
				},
				expectedInProgress: true,
				expectedCacheSize:  0,
				expectedResetInfos: []string{"test-channel-1"},
			},
			{
				name: "both Offset and LatestInsertedOffset empty - events lost",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "",
									LatestInsertedOffset: "",
								},
							},
						}, nil
					},
				},
				expectedInProgress:     false,
				expectedCacheSize:      1,
				expectedFailedChannels: []string{"test-channel-1"},
				expectedFailedJobIds: map[string]*failedJobIds{
					"test-channel-1": {
						Start: math.MinInt64 + 1,
						End:   100,
					},
				},
			},
			{
				name: "empty Offset with LatestInsertedOffset less than expected - events lost",
				infos: []*importInfo{
					{
						ChannelID: "test-channel-1",
						Offset:    "100",
						Table:     "USERS",
						Count:     5,
					},
				},
				mockGetBulkStatusResponses: map[string]func() (*model.BulkStatusResponse, error){
					"test-channel-1": func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "",
									LatestInsertedOffset: "75",
								},
							},
						}, nil
					},
				},
				expectedInProgress:     false,
				expectedCacheSize:      1,
				expectedFailedChannels: []string{"test-channel-1"},
				expectedFailedJobIds: map[string]*failedJobIds{
					"test-channel-1": {
						Start: math.MinInt64 + 1,
						End:   100,
					},
				},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				statsStore, err := memstats.New()
				require.NoError(t, err)
				sm := New(config.New(), logger.NOP, statsStore, destination)

				// Pre-populate cache if needed
				if tt.prePopulatedCache != nil {
					maps.Copy(sm.polledImportInfoMap, tt.prePopulatedCache)
				}

				// Set up mock API if needed
				sm.api = &mockAPI{
					getBulkStatusOutputMap: tt.mockGetBulkStatusResponses,
					deleteChannelOutputMap: tt.mockDeleteChannelResponses,
					createChannelOutputMap: tt.mockCreateChannelResponses,
				}

				inProgressInfos := sm.provideInProgressImportInfos(context.Background(), tt.infos)

				// Assert expected in progress state
				assert.Equal(t, tt.expectedInProgress, len(inProgressInfos) > 0, "Expected inProgress state mismatch")

				// Assert expected cache size
				assert.Len(t, sm.polledImportInfoMap, tt.expectedCacheSize, "Expected cache size mismatch")

				// Assert expected failed channels are marked as failed in cache
				for _, channelID := range tt.expectedFailedChannels {
					cachedInfo, exists := sm.polledImportInfoMap[channelID]
					assert.True(t, exists, "Expected failed channel %s to be in cache", channelID)
					assert.True(t, cachedInfo.Failed, "Expected channel %s to be marked as failed", channelID)
					assert.NotEmpty(t, cachedInfo.Reason, "Expected channel %s to have failure reason", channelID)
					assert.Equal(t, tt.expectedFailedJobIds[channelID], cachedInfo.FailedJobIds, "Expected failed job ids mismatch")
				}

				// Assert expected reset infos have Failed=false and FailedJobIds=nil
				for _, channelID := range tt.expectedResetInfos {
					var targetInfo *importInfo
					for _, info := range tt.infos {
						if info.ChannelID == channelID {
							targetInfo = info
							break
						}
					}
					assert.NotNil(t, targetInfo, "Could not find info with channelID %s", channelID)
					assert.False(t, targetInfo.Failed, "Expected info %s to have Failed=false", channelID)
					assert.Nil(t, targetInfo.FailedJobIds, "Expected info %s to have FailedJobIds=nil", channelID)
				}
			})
		}
	})

	t.Run("provideInProgressImportInfos with bulk status enabled", func(t *testing.T) {
		t.Run("channel not found in bulk status triggers recreate and bulk re-poll", func(t *testing.T) {
			statsStore, err := memstats.New()
			require.NoError(t, err)

			conf := config.New()
			conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)
			sm := New(conf, logger.NOP, statsStore, destination)

			bulkCallCount := 0
			sm.api = &mockAPI{
				getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
					bulkStatusKey("test-channel-1", "test-channel-2"): func() (*model.BulkStatusResponse, error) {
						bulkCallCount++
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-2": {
									Valid:                true,
									Success:              true,
									Offset:               "100",
									LatestInsertedOffset: "100",
								},
							},
							NotFound: []string{"test-channel-1"},
						}, nil
					},
					"test-recreated-channel-1": func() (*model.BulkStatusResponse, error) {
						bulkCallCount++
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-recreated-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "100",
									LatestInsertedOffset: "100",
								},
							},
						}, nil
					},
				},
				createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
					"USERS": func() (*model.ChannelResponse, error) {
						return &model.ChannelResponse{
							Success:   true,
							Valid:     true,
							ChannelID: "test-recreated-channel-1",
						}, nil
					},
				},
			}

			infos := []*importInfo{
				{
					ChannelID: "test-channel-1",
					Offset:    "100",
					Table:     "USERS",
					Count:     5,
				},
				{
					ChannelID: "test-channel-2",
					Offset:    "100",
					Table:     "TRACKING",
					Count:     5,
				},
			}

			inProgressInfos := sm.provideInProgressImportInfos(context.Background(), infos)
			require.Empty(t, inProgressInfos)
			require.Len(t, sm.polledImportInfoMap, 2)
			require.Contains(t, sm.polledImportInfoMap, "test-channel-1")
			require.False(t, sm.polledImportInfoMap["test-channel-1"].Failed)
			require.Contains(t, sm.polledImportInfoMap, "test-channel-2")
			require.False(t, sm.polledImportInfoMap["test-channel-2"].Failed)
			require.Equal(t, 2, bulkCallCount)
		})

		t.Run("invalid bulk status triggers delete and recreate with bulk re-poll", func(t *testing.T) {
			statsStore, err := memstats.New()
			require.NoError(t, err)

			conf := config.New()
			conf.Set("SnowpipeStreaming.bulkStatusEnabled", true)
			sm := New(conf, logger.NOP, statsStore, destination)

			bulkCallCount := 0
			sm.api = &mockAPI{
				getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
					bulkStatusKey("test-channel-1", "test-channel-2"): func() (*model.BulkStatusResponse, error) {
						bulkCallCount++
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-channel-1": {
									Valid:                false,
									Success:              true,
									Offset:               "100",
									LatestInsertedOffset: "100",
								},
								"test-channel-2": {
									Valid:                true,
									Success:              true,
									Offset:               "100",
									LatestInsertedOffset: "100",
								},
							},
						}, nil
					},
					"test-recreated-channel-1": func() (*model.BulkStatusResponse, error) {
						bulkCallCount++
						return &model.BulkStatusResponse{
							Success: true,
							Statuses: map[string]*model.StatusResponse{
								"test-recreated-channel-1": {
									Valid:                true,
									Success:              true,
									Offset:               "100",
									LatestInsertedOffset: "100",
								},
							},
						}, nil
					},
				},
				deleteChannelOutputMap: map[string]func() error{
					"test-channel-1": func() error {
						return nil
					},
				},
				createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
					"USERS": func() (*model.ChannelResponse, error) {
						return &model.ChannelResponse{
							Success:   true,
							Valid:     true,
							ChannelID: "test-recreated-channel-1",
						}, nil
					},
				},
			}

			infos := []*importInfo{
				{
					ChannelID: "test-channel-1",
					Offset:    "100",
					Table:     "USERS",
					Count:     5,
				},
				{
					ChannelID: "test-channel-2",
					Offset:    "100",
					Table:     "TRACKING",
					Count:     5,
				},
			}

			inProgressInfos := sm.provideInProgressImportInfos(context.Background(), infos)
			require.Empty(t, inProgressInfos)
			require.Len(t, sm.polledImportInfoMap, 2)
			require.Contains(t, sm.polledImportInfoMap, "test-channel-1")
			require.False(t, sm.polledImportInfoMap["test-channel-1"].Failed)
			require.Contains(t, sm.polledImportInfoMap, "test-channel-2")
			require.False(t, sm.polledImportInfoMap["test-channel-2"].Failed)
			require.Equal(t, 2, bulkCallCount)
		})
	})
}

func TestSplitEventsExceedingMaxInsertRequestSize(t *testing.T) {
	newEvent := func(jobID, size int64) *event {
		e := &event{MessageDataByteSize: size}
		e.Metadata.JobID = jobID
		e.Message.Metadata.Table = "USERS"
		return e
	}
	jobIDs := func(events []*event) []int64 {
		ids := make([]int64, 0, len(events))
		for _, e := range events {
			ids = append(ids, e.Metadata.JobID)
		}
		return ids
	}

	t.Run("overflows current and later events after first overflow", func(t *testing.T) {
		included, overflowed, oversized := splitEventsExceedingMaxInsertRequestSize(map[string][]*event{
			"USERS": {
				newEvent(1, 3), // rows payload: [] + row = 5 bytes
				newEvent(2, 6), // would exceed max with comma separator
				newEvent(3, 4), // would fit if considered after skipping event 2, but must overflow to preserve order
			},
		}, 10)

		require.Equal(t, []int64{1}, jobIDs(included["USERS"]))
		require.Equal(t, []int64{2, 3}, jobIDs(overflowed))
		require.Empty(t, oversized)
	})

	t.Run("overflows single oversized event before keeping any event", func(t *testing.T) {
		included, overflowed, oversized := splitEventsExceedingMaxInsertRequestSize(map[string][]*event{
			"USERS": {
				newEvent(1, 9), // [] + row exceeds max
			},
		}, 10)

		require.Empty(t, included)
		require.Equal(t, []int64{1}, jobIDs(overflowed))
		require.Empty(t, oversized)
	})

	t.Run("keeps events that fit exactly at boundary", func(t *testing.T) {
		included, overflowed, oversized := splitEventsExceedingMaxInsertRequestSize(map[string][]*event{
			"USERS": {
				newEvent(1, 3), // [] + row = 5 bytes
				newEvent(2, 4), // comma + row reaches exactly 10 bytes
			},
		}, 10)

		require.Equal(t, []int64{1, 2}, jobIDs(included["USERS"]))
		require.Empty(t, overflowed)
		require.Empty(t, oversized)
	})

	t.Run("aborts individually oversized events and continues", func(t *testing.T) {
		included, overflowed, oversized := splitEventsExceedingMaxInsertRequestSize(map[string][]*event{
			"USERS": {
				newEvent(1, 3),  // [] + row = 5 bytes
				newEvent(2, 11), // individually exceeds max, aborted
				newEvent(3, 4),  // comma + row reaches exactly 10 bytes
			},
		}, 10)

		require.Equal(t, []int64{1, 3}, jobIDs(included["USERS"]))
		require.Empty(t, overflowed)
		require.Equal(t, []int64{2}, jobIDs(oversized))
	})

	t.Run("aborts individually oversized events found in overflow remainder", func(t *testing.T) {
		included, overflowed, oversized := splitEventsExceedingMaxInsertRequestSize(map[string][]*event{
			"USERS": {
				newEvent(1, 3),  // [] + row = 5 bytes
				newEvent(2, 6),  // exceeds remaining capacity, starts overflow
				newEvent(3, 11), // individually exceeds max, aborted instead of overflowed
			},
		}, 10)

		require.Equal(t, []int64{1}, jobIDs(included["USERS"]))
		require.Equal(t, []int64{2}, jobIDs(overflowed))
		require.Equal(t, []int64{3}, jobIDs(oversized))
	})

	t.Run("handles mixed safe, oversized, and overflow sequence", func(t *testing.T) {
		// Sequence: safe, safe, oversized, safe, safe, overflow, oversized, overflow
		included, overflowed, oversized := splitEventsExceedingMaxInsertRequestSize(map[string][]*event{
			"USERS": {
				newEvent(1, 20),  // safe: [] + 20 = 22
				newEvent(2, 20),  // safe: + ,20 = 43
				newEvent(3, 101), // oversized → aborted and skipped
				newEvent(4, 20),  // safe: + ,20 = 64
				newEvent(5, 20),  // safe: + ,20 = 85
				newEvent(6, 20),  // overflow: + ,20 = 106 > 100
				newEvent(7, 101), // oversized in remainder → aborted
				newEvent(8, 20),  // overflow remainder → failed
			},
		}, 100)

		require.Equal(t, []int64{1, 2, 4, 5}, jobIDs(included["USERS"]))
		require.Equal(t, []int64{6, 8}, jobIDs(overflowed))
		require.Equal(t, []int64{3, 7}, jobIDs(oversized))
	})
}

func TestFindNewColumns(t *testing.T) {
	tests := []struct {
		name           string
		eventSchema    whutils.ModelTableSchema
		snowpipeSchema whutils.ModelTableSchema
		expected       []whutils.ColumnInfo
	}{
		{
			name: "new column with different data type in event schema",
			eventSchema: whutils.ModelTableSchema{
				"new_column":      "STRING",
				"existing_column": "FLOAT",
			},
			snowpipeSchema: whutils.ModelTableSchema{
				"existing_column": "INT",
			},
			expected: []whutils.ColumnInfo{
				{Name: "new_column", Type: "STRING"},
			},
		},
		{
			name: "new and existing columns with multiple data types",
			eventSchema: whutils.ModelTableSchema{
				"new_column1":     "STRING",
				"new_column2":     "BOOLEAN",
				"existing_column": "INT",
			},
			snowpipeSchema: whutils.ModelTableSchema{
				"existing_column":         "INT",
				"another_existing_column": "FLOAT",
			},
			expected: []whutils.ColumnInfo{
				{Name: "new_column1", Type: "STRING"},
				{Name: "new_column2", Type: "BOOLEAN"},
			},
		},
		{
			name: "all columns in event schema are new",
			eventSchema: whutils.ModelTableSchema{
				"new_column1": "STRING",
				"new_column2": "BOOLEAN",
				"new_column3": "FLOAT",
			},
			snowpipeSchema: whutils.ModelTableSchema{},
			expected: []whutils.ColumnInfo{
				{Name: "new_column1", Type: "STRING"},
				{Name: "new_column2", Type: "BOOLEAN"},
				{Name: "new_column3", Type: "FLOAT"},
			},
		},
		{
			name: "case sensitivity check",
			eventSchema: whutils.ModelTableSchema{
				"ColumnA": "STRING",
				"columna": "BOOLEAN",
			},
			snowpipeSchema: whutils.ModelTableSchema{
				"columna": "BOOLEAN",
			},
			expected: []whutils.ColumnInfo{
				{Name: "ColumnA", Type: "STRING"},
			},
		},
		{
			name: "all columns match with identical types",
			eventSchema: whutils.ModelTableSchema{
				"existing_column1": "STRING",
				"existing_column2": "FLOAT",
			},
			snowpipeSchema: whutils.ModelTableSchema{
				"existing_column1": "STRING",
				"existing_column2": "FLOAT",
			},
			expected: []whutils.ColumnInfo{},
		},
		{
			name:        "event schema is empty, Snowpipe schema has columns",
			eventSchema: whutils.ModelTableSchema{},
			snowpipeSchema: whutils.ModelTableSchema{
				"existing_column": "STRING",
			},
			expected: []whutils.ColumnInfo{},
		},
		{
			name: "Snowpipe schema is nil",
			eventSchema: whutils.ModelTableSchema{
				"new_column": "STRING",
			},
			snowpipeSchema: nil,
			expected: []whutils.ColumnInfo{
				{Name: "new_column", Type: "STRING"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := findNewColumns(tt.eventSchema, tt.snowpipeSchema)
			assert.ElementsMatch(t, tt.expected, result)
		})
	}
}

func TestSnowpipeStreamingLogSummaries(t *testing.T) {
	destination := &backendconfig.DestinationT{
		ID: "test-destination", WorkspaceID: "test-workspace",
		DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "SNOWPIPE_STREAMING"},
		Config:                map[string]any{},
	}

	t.Run("cold-cache upload has a fixed number of INFO logs", func(t *testing.T) {
		for _, tableCount := range []int{1, 4} {
			t.Run(fmt.Sprintf("%d tables", tableCount), func(t *testing.T) {
				log := newRecordingLogger()
				sm := New(config.New(), log, stats.NOP, destination)
				createdTables := make(map[string]bool)
				fake := &fakeWarehouseManager{createTable: func(table string, _ whutils.ModelTableSchema) error {
					createdTables[table] = true
					return nil
				}}
				sm.managerCreator = func(context.Context, whutils.ModelWarehouse, *config.Config, logger.Logger, stats.Stats) (manager.Manager, error) {
					return fake, nil
				}
				mock := &mockAPI{
					createChannelOutputMap: map[string]func() (*model.ChannelResponse, error){
						discardsTable(): func() (*model.ChannelResponse, error) {
							return &model.ChannelResponse{Success: true, ChannelID: rudderDiscardsChannelResponse.ChannelID, SnowpipeSchema: discardsSchema()}, nil
						},
					},
					insertOutputMap:        map[string]func() (*model.InsertResponse, error){},
					getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){},
				}
				mock.insertOutputMap[rudderDiscardsChannelResponse.ChannelID] = func() (*model.InsertResponse, error) {
					return &model.InsertResponse{Success: true}, nil
				}
				file, err := os.CreateTemp(t.TempDir(), "events-*.jsonl")
				require.NoError(t, err)
				channelIDs := make([]string, 0, tableCount)
				for i := range tableCount {
					table := fmt.Sprintf("TABLE_%d", i)
					channelID := fmt.Sprintf("channel-%d", i)
					channelIDs = append(channelIDs, channelID)
					mock.createChannelOutputMap[table] = func() (*model.ChannelResponse, error) {
						if !createdTables[table] {
							return &model.ChannelResponse{Success: false, Code: internalapi.ErrTableDoesNotExistOrNotAuthorized}, nil
						}
						return &model.ChannelResponse{Success: true, ChannelID: channelID, SnowpipeSchema: map[string]string{"ID": "int"}}, nil
					}
					mock.insertOutputMap[channelID] = func() (*model.InsertResponse, error) {
						return &model.InsertResponse{Success: true}, nil
					}
					_, err = fmt.Fprintf(file, `{"message":{"metadata":{"table":%q,"columns":{"ID":"int"}},"data":{"ID":%d}},"metadata":{"job_id":%d}}`+"\n", table, i+1, i+1001)
					require.NoError(t, err)
				}
				require.NoError(t, file.Close())
				for _, id := range channelIDs {
					mock.getBulkStatusOutputMap[id] = func() (*model.BulkStatusResponse, error) {
						return &model.BulkStatusResponse{Success: true, Statuses: map[string]*model.StatusResponse{
							id: {Success: true, Valid: true},
						}}, nil
					}
				}
				mock.getBulkStatusOutputMap[bulkStatusKey(channelIDs...)] = func() (*model.BulkStatusResponse, error) {
					statuses := make(map[string]*model.StatusResponse, tableCount)
					for _, id := range channelIDs {
						statuses[id] = &model.StatusResponse{Success: true, Valid: true}
					}
					return &model.BulkStatusResponse{Success: true, Statuses: statuses}, nil
				}
				// Wrap the raw mock so CreateChannel's cold-cache logs are included.
				sm.api = newApiAdapter(sm.logger, stats.NOP, mock, destination)
				output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{Destination: destination, FileName: file.Name(), Count: tableCount})
				require.Equal(t, tableCount, output.ImportingCount)
				require.Len(t, createdTables, tableCount)
				require.Equal(t, tableCount, fake.createTableCalls)
				require.Len(t, log.entriesFor("info", ""), 4) // start, read, discards, completion
				require.Len(t, log.entriesFor("debug", "Creating channel"), 2*tableCount+1)
				require.Len(t, log.entriesFor("debug", "Create channel response"), 2*tableCount+1)
				require.Len(t, log.entriesFor("debug", "Handling table error"), tableCount)
				require.Empty(t, log.entriesFor("info", "Handling table error"))
				for _, message := range []string{"Sending events to Snowpipe", "Prepared channel", "Sent events to Snowpipe"} {
					require.Len(t, log.entriesFor("debug", message), tableCount)
					require.Empty(t, log.entriesFor("info", message))
				}
				require.Empty(t, log.entriesFor("info", "Creating channel"))
				require.Empty(t, log.entriesFor("info", "Create channel response"))
				summaries := log.entriesFor("info", "Uploaded data to snowpipe streaming destination")
				require.Len(t, summaries, 1)
				require.Equal(t, destination.ID, summaries[0].fields["destinationId"])
				require.Equal(t, destination.WorkspaceID, summaries[0].fields["workspaceId"])
				require.Equal(t, destination.DestinationDefinition.Name, summaries[0].fields["destinationType"])
				require.EqualValues(t, tableCount, summaries[0].fields["tables"])
				require.EqualValues(t, tableCount, summaries[0].fields["events"])
				require.EqualValues(t, tableCount, summaries[0].fields["importingJobs"])
				require.EqualValues(t, 0, summaries[0].fields["failedJobs"])
				require.EqualValues(t, 0, summaries[0].fields["abortedJobs"])
				require.EqualValues(t, 1001, summaries[0].fields["minJobID"])
				require.EqualValues(t, 1000+tableCount, summaries[0].fields["maxJobID"])
			})
		}
	})
}

func TestSnowpipeStreamingDiscardLogLevel(t *testing.T) {
	log := newRecordingLogger()
	destination := &backendconfig.DestinationT{
		ID: "destination", WorkspaceID: "workspace",
		DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "SNOWPIPE_STREAMING"}, Config: map[string]any{},
	}
	sm := New(config.New(), log, stats.NOP, destination)
	sm.channelCache.Store(discardsTable(), rudderDiscardsChannelResponse)
	sm.channelCache.Store("PRODUCTS", productsChannelResponse)
	sm.api = &mockAPI{
		insertOutputMap: map[string]func() (*model.InsertResponse, error){
			productsChannelResponse.ChannelID:       func() (*model.InsertResponse, error) { return &model.InsertResponse{Success: true}, nil },
			rudderDiscardsChannelResponse.ChannelID: func() (*model.InsertResponse, error) { return &model.InsertResponse{Success: true}, nil },
		},
		getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
			productsChannelResponse.ChannelID: func() (*model.BulkStatusResponse, error) {
				return &model.BulkStatusResponse{Success: true, Statuses: map[string]*model.StatusResponse{
					productsChannelResponse.ChannelID: {Success: true, Valid: true},
				}}, nil
			},
		},
	}
	file, err := os.CreateTemp(t.TempDir(), "discards-*.jsonl")
	require.NoError(t, err)
	_, err = fmt.Fprintln(file, `{"message":{"metadata":{"table":"PRODUCTS","columns":{"ID":"int","PRICE":"string","RECEIVED_AT":"datetime"}},"data":{"ID":1,"PRICE":"not-a-number","RECEIVED_AT":"2023-05-12T04:36:50.199Z"}},"metadata":{"job_id":1001}}`)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	output := sm.Upload(context.Background(), &common.AsyncDestinationStruct{Destination: destination, FileName: file.Name(), Count: 1})
	require.Equal(t, 1, output.ImportingCount)
	require.Len(t, log.entriesFor("debug", "Inserting events into discards table"), 1)
	require.Empty(t, log.entriesFor("info", "Inserting events into discards table"))
}

func TestSnowpipeStreamingPollLogSummary(t *testing.T) {
	destination := &backendconfig.DestinationT{
		ID: "test-destination", WorkspaceID: "test-workspace",
		DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "SNOWPIPE_STREAMING"}, Config: map[string]any{},
	}
	for _, tableCount := range []int{1, 4} {
		t.Run(fmt.Sprintf("%d tables", tableCount), func(t *testing.T) {
			log := newRecordingLogger()
			sm := New(config.New(), log, stats.NOP, destination)
			mock := &mockAPI{
				getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){},
				deleteChannelOutputMap: map[string]func() error{},
			}
			var infos []*importInfo
			ids := make([]string, tableCount)
			for i := range tableCount {
				id := fmt.Sprintf("channel-%d", i)
				ids[i] = id
				offset := i + 1001
				if tableCount > 2 && i == 0 {
					// The first table also contains job 1001, but only its latest offset is available to Poll.
					offset = 1003
				}
				infos = append(infos, &importInfo{ChannelID: id, Offset: fmt.Sprint(offset), Table: fmt.Sprintf("TABLE_%d", i), Count: 1})
				mock.deleteChannelOutputMap[id] = func() error { return nil }
			}
			mock.getBulkStatusOutputMap[bulkStatusKey(ids...)] = func() (*model.BulkStatusResponse, error) {
				statuses := make(map[string]*model.StatusResponse)
				for i, id := range ids {
					switch i {
					case 0: // cached committed on a subsequent call
						statuses[id] = &model.StatusResponse{Success: true, Valid: true, Offset: infos[i].Offset}
					case 1: // failed, including while another table remains in progress
						statuses[id] = &model.StatusResponse{Success: false, Valid: true}
					default:
						statuses[id] = &model.StatusResponse{Success: true, Valid: true, Offset: "0", LatestInsertedOffset: fmt.Sprint(i + 1001)}
					}
				}
				return &model.BulkStatusResponse{Success: true, Statuses: statuses}, nil
			}
			if tableCount > 2 {
				pendingIDs := ids[2:]
				mock.getBulkStatusOutputMap[bulkStatusKey(pendingIDs...)] = func() (*model.BulkStatusResponse, error) {
					statuses := make(map[string]*model.StatusResponse)
					for i, id := range pendingIDs {
						statuses[id] = &model.StatusResponse{Success: true, Valid: true, Offset: fmt.Sprint(i + 1003)}
					}
					return &model.BulkStatusResponse{Success: true, Statuses: statuses}, nil
				}
			}
			sm.api = mock
			importID, err := jsonrs.Marshal(infos)
			require.NoError(t, err)
			first := sm.Poll(context.Background(), common.AsyncPoll{ImportId: string(importID)})
			require.Equal(t, tableCount > 2, first.InProgress)
			infoLogs := log.entriesFor("info", "")
			require.Len(t, infoLogs, 2) // start and summary; no per-table info
			summary := log.entriesFor("info", "Polled snowpipe streaming destination")
			require.Len(t, summary, 1)
			require.EqualValues(t, tableCount, summary[0].fields["tables"])
			require.EqualValues(t, 1, summary[0].fields["committed"])
			if tableCount > 1 {
				require.EqualValues(t, 1, summary[0].fields["failed"])
				require.EqualValues(t, tableCount-2, summary[0].fields["inProgress"])
			} else {
				require.EqualValues(t, 0, summary[0].fields["failed"])
				require.EqualValues(t, 0, summary[0].fields["inProgress"])
			}
			expectedMinOffset := 1001
			if tableCount > 2 {
				expectedMinOffset = 1002 // job 1001 belongs to the first table but is not an offset
			}
			require.EqualValues(t, expectedMinOffset, summary[0].fields["minTableOffset"])
			require.EqualValues(t, 1000+tableCount, summary[0].fields["maxTableOffset"])
			require.NotContains(t, summary[0].fields, "minJobID")
			require.Equal(t, destination.ID, summary[0].fields["destinationId"])
			require.Equal(t, destination.WorkspaceID, summary[0].fields["workspaceId"])
			require.Equal(t, destination.DestinationDefinition.Name, summary[0].fields["destinationType"])
			if tableCount > 2 {
				second := sm.Poll(context.Background(), common.AsyncPoll{ImportId: string(importID)})
				require.False(t, second.InProgress)
				require.Len(t, log.entriesFor("info", ""), 4)
				summaries := log.entriesFor("info", "Polled snowpipe streaming destination")
				require.Len(t, summaries, 2)
				require.EqualValues(t, tableCount-1, summaries[1].fields["committed"])
				require.EqualValues(t, 1, summaries[1].fields["failed"])
				require.EqualValues(t, 0, summaries[1].fields["inProgress"])
			}
		})
	}

	t.Run("malformed import ID", func(t *testing.T) {
		log := newRecordingLogger()
		sm := New(config.New(), log, stats.NOP, destination)
		response := sm.Poll(context.Background(), common.AsyncPoll{ImportId: "invalid"})
		require.True(t, response.HasFailed)
		require.Len(t, log.entriesFor("info", ""), 2)
		summary := log.entriesFor("info", "Polled snowpipe streaming destination")
		require.Len(t, summary, 1)
		require.EqualValues(t, 0, summary[0].fields["tables"])
		require.Equal(t, true, summary[0].fields["invalidImportID"])
	})

	t.Run("stuck threshold", func(t *testing.T) {
		log := newRecordingLogger()
		sm := New(config.New(), log, stats.NOP, destination)
		sm.api = &mockAPI{
			getBulkStatusOutputMap: map[string]func() (*model.BulkStatusResponse, error){
				"channel-1": func() (*model.BulkStatusResponse, error) {
					return &model.BulkStatusResponse{Success: true, Statuses: map[string]*model.StatusResponse{
						"channel-1": {Valid: true, Success: true, Offset: "0", LatestInsertedOffset: "1001"},
					}}, nil
				},
			},
			getStatusOutputMap: map[string]func() (*model.StatusResponse, error){
				"channel-1": func() (*model.StatusResponse, error) { return &model.StatusResponse{Valid: true, Success: true}, nil },
			},
			deleteChannelOutputMap: map[string]func() error{"channel-1": func() error { return nil }},
		}
		now := time.Now()
		sm.now = func() time.Time { return now }
		importID := `[{"channelId":"channel-1","offset":"1001","table":"TABLE_1","count":1}]`
		require.True(t, sm.Poll(context.Background(), common.AsyncPoll{ImportId: importID}).InProgress)
		now = now.Add(time.Hour)
		require.True(t, sm.Poll(context.Background(), common.AsyncPoll{ImportId: importID}).HasFailed)
		summaries := log.entriesFor("info", "Polled snowpipe streaming destination")
		require.Len(t, summaries, 2)
		require.EqualValues(t, 1, summaries[0].fields["inProgress"])
		require.EqualValues(t, 0, summaries[0].fields["failed"])
		require.EqualValues(t, 0, summaries[1].fields["inProgress"])
		require.EqualValues(t, 1, summaries[1].fields["failed"])
	})
}

func TestDestConfig_Decode(t *testing.T) {
	tests := []struct {
		name      string
		input     map[string]any
		expected  destConfig
		wantError bool
	}{
		{
			name: "Valid Input",
			input: map[string]any{
				"account":              "test-account",
				"warehouse":            "test-warehouse",
				"database":             "test-database",
				"user":                 "test-user",
				"role":                 "test-role",
				"privateKey":           "test-key",
				"privateKeyPassphrase": "test-passphrase",
				"namespace":            "test-namespace",
				"enableIceberg":        true,
			},
			expected: destConfig{
				Account:              "test-account",
				Warehouse:            "test-warehouse",
				Database:             "test-database",
				User:                 "test-user",
				Role:                 "test-role",
				PrivateKey:           "test-key",
				PrivateKeyPassphrase: "test-passphrase",
				Namespace:            "TEST_NAMESPACE",
				EnableIceberg:        true,
			},
			wantError: false,
		},
		{
			name: "Invalid Input",
			input: map[string]any{
				"account": 123, // Invalid type
			},
			expected:  destConfig{},
			wantError: true,
		},
		{
			name:  "Empty Map",
			input: map[string]any{},
			expected: destConfig{
				Namespace: "STRINGEMPTY",
			},
			wantError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var c destConfig
			err := c.Decode(tt.input)

			if tt.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, c)
			}
		})
	}
}

// transformPayload is a job's payload as the transformer produces it for Snowpipe Streaming, with the given number of
// columns.
func transformPayload(columns int) []byte {
	var cols, data strings.Builder
	for i := range columns {
		if i > 0 {
			cols.WriteByte(',')
			data.WriteByte(',')
		}
		fmt.Fprintf(&cols, `"COL_%d":"string"`, i)
		fmt.Fprintf(&data, `"COL_%d":"value <%d> & \"quoted\" é"`, i, i)
	}
	return fmt.Appendf(nil, `{"metadata":{"table":"TRACKS","columns":{%s,"ID":"int"}},"data":{%s,"ID":12345678901234567890}}`,
		cols.String(), data.String())
}

func TestTransform(t *testing.T) {
	m := &Manager{}

	t.Run("copies the payload as stored", func(t *testing.T) {
		payload := transformPayload(5)
		line, err := m.Transform(&jobsdb.JobT{JobID: 42, EventPayload: payload})
		require.NoError(t, err)
		require.Equal(t, `{"message":`+string(payload)+`,"metadata":{"job_id":42}}`, line)

		old, err := common.GetMarshalledData(string(payload), 42)
		require.NoError(t, err)
		require.JSONEq(t, strings.Replace(old, "12345678901234567000", "12345678901234567890", 1), line,
			"the same line as before, but for the rounding of the large number the old decoding did")
		require.NotContains(t, line, "\n")

		var decoded hpEventLine
		require.NoError(t, jsonrs.Unmarshal([]byte(line), &decoded))
		require.Equal(t, "TRACKS", decoded.Message.Metadata.Table)
		require.EqualValues(t, 42, decoded.Metadata.JobID)
		require.Contains(t, string(decoded.Message.Data), `"ID":12345678901234567890`, "large integers are kept exactly")
	})

	t.Run("trims surrounding whitespace", func(t *testing.T) {
		line, err := m.Transform(&jobsdb.JobT{JobID: 7, EventPayload: []byte(" \t{\"data\":{\"A\":1}} ")})
		require.NoError(t, err)
		require.Equal(t, `{"message":{"data":{"A":1}},"metadata":{"job_id":7}}`, line)
	})

	for _, tc := range []struct {
		name    string
		payload string
	}{
		{name: "payload over several lines", payload: "{\n  \"data\": {\"A\": 1}\n}"},
		{name: "null payload", payload: "null"},
		{name: "invalid payload", payload: `{"data":`},
		{name: "array payload", payload: `[1,2]`},
		{name: "empty payload", payload: ``},
	} {
		t.Run("falls back to the generic encoding: "+tc.name, func(t *testing.T) {
			line, err := m.Transform(&jobsdb.JobT{JobID: 9, EventPayload: []byte(tc.payload)})
			old, oldErr := common.GetMarshalledData(tc.payload, 9)
			require.Equal(t, old, line)
			require.Equal(t, oldErr != nil, err != nil)
		})
	}
}

func BenchmarkTransform(b *testing.B) {
	m := &Manager{}
	for _, columns := range []int{10, 50} {
		job := &jobsdb.JobT{JobID: 123456789, EventPayload: transformPayload(columns)}
		b.Run(fmt.Sprintf("columns=%d/generic", columns), func(b *testing.B) {
			b.SetBytes(int64(len(job.EventPayload)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := common.GetMarshalledData(string(job.EventPayload), job.JobID); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("columns=%d/copy", columns), func(b *testing.B) {
			b.SetBytes(int64(len(job.EventPayload)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := m.Transform(job); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
