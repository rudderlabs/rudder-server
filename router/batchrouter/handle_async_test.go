package batchrouter

import (
	"context"
	stdjson "encoding/json"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"go.uber.org/mock/gomock"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"
	kitsync "github.com/rudderlabs/rudder-go-kit/sync"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	mocksJobsDB "github.com/rudderlabs/rudder-server/mocks/jobsdb"
	mockdestinationdebugger "github.com/rudderlabs/rudder-server/mocks/services/debugger/destination"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	routerutils "github.com/rudderlabs/rudder-server/router/utils"
	destinationdebugger "github.com/rudderlabs/rudder-server/services/debugger/destination"
	"github.com/rudderlabs/rudder-server/services/rsources"
	"github.com/rudderlabs/rudder-server/utils/misc"
)

type mockAsyncDestinationManager struct {
	uploadOutput common.AsyncUploadOutput
	pollOutput   common.PollStatusResponse
	statsOutput  common.GetUploadStatsResponse
}

func (m mockAsyncDestinationManager) Transform(job *jobsdb.JobT) (string, error) {
	return common.GetMarshalledData(string(job.EventPayload), job.JobID)
}

func (m mockAsyncDestinationManager) Upload(context.Context, *common.AsyncUploadInput) common.AsyncUploadOutput {
	return m.uploadOutput
}

func (m mockAsyncDestinationManager) Poll(context.Context, common.AsyncPoll) common.PollStatusResponse {
	return m.pollOutput
}

func (m mockAsyncDestinationManager) GetUploadStats(common.GetUploadStatsInput) common.GetUploadStatsResponse {
	return m.statsOutput
}

func defaultHandle(destType string) *Handle {
	batchRouter := &Handle{}
	batchRouter.destType = destType
	batchRouter.maxPayloadSizeInBytes = config.SingleValueLoader(10000)
	batchRouter.maxEventsInABatch = config.SingleValueLoader(100)
	batchRouter.destinationsMap = make(map[string]*routerutils.DestinationWithSources)
	batchRouter.setupReloadableVars()
	batchRouter.logger = logger.NOP
	batchRouter.conf = config.Default
	batchRouter.asyncManagerFactory = asyncdestinationmanager.NewManager
	batchRouter.rsourcesSyncSettings = rsources.NewStaticSyncSettingDelegate("", nil)
	batchRouter.adaptiveLimit = func(i int64) int64 {
		return i
	}
	batchRouter.now = func() time.Time {
		return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return batchRouter
}

// newTestAsyncWorker returns the async worker of a destination in brt's destinations map, with the given manager. The
// test runs the worker's steps itself.
func newTestAsyncWorker(t *testing.T, brt *Handle, destinationID string, manager common.AsyncDestinationManager) *asyncWorker {
	t.Helper()
	brt.asyncDestinations = map[string]*asyncDestination{destinationID: {
		DestinationWithSources: *brt.destinationsMap[destinationID],
		manager:                manager,
	}}
	brt.asyncCalls = newAsyncCallTracker(brt.destType, stats.Default)
	var limiterGroup sync.WaitGroup
	brt.limiter.read = kitsync.NewLimiter(t.Context(), &limiterGroup, "brt_read", 1, stats.NOP)
	brt.limiter.asyncUpload = kitsync.NewLimiter(t.Context(), &limiterGroup, "brt_async_upload", 1, stats.NOP)
	brt.limiter.asyncPoll = kitsync.NewLimiter(t.Context(), &limiterGroup, "brt_async_poll", 1, stats.NOP)
	return newAsyncWorker(t.Context(), destinationID, brt)
}

// pollWithAsyncWorker finds the imports in progress of destinationID, as its async worker does at start, and polls the
// oldest one with the given manager.
func pollWithAsyncWorker(t *testing.T, brt *Handle, manager common.AsyncDestinationManager) {
	t.Helper()
	w := newTestAsyncWorker(t, brt, "destinationID", manager)
	require.NoError(t, w.loadImports())
	require.NotEmpty(t, w.imports)
	w.pollImport(w.imports[0])
}

// importingOnce returns a GetImporting stub that returns jobs to the first query, and no jobs to the next ones.
func importingOnce(jobs ...*jobsdb.JobT) func(context.Context, jobsdb.GetQueryParams, any) (*jobsdb.MoreJobsResult, error) {
	var returned bool
	return func(context.Context, jobsdb.GetQueryParams, any) (*jobsdb.MoreJobsResult, error) {
		if returned {
			return &jobsdb.MoreJobsResult{}, nil
		}
		returned = true
		return &jobsdb.MoreJobsResult{Jobs: jobs}, nil
	}
}

// useMemStats replaces stats.Default with an in-memory store until the test ends.
func useMemStats(t *testing.T) *memstats.Store {
	t.Helper()
	statsStore, err := memstats.New()
	require.NoError(t, err)
	originalStats := stats.Default
	stats.Default = statsStore
	t.Cleanup(func() { stats.Default = originalStats })
	return statsStore
}

func TestAsyncDestinationManager(t *testing.T) {
	misc.Init()

	config.Reset()
	defer config.Reset()

	config.Set("BatchRouter.pollStatusLoopSleep", "10ms")
	config.Set("BatchRouter.pingFrequency", "10ms")
	config.Set("BatchRouter.maxEventsInABatch", 1)
	config.Set("BatchRouter.maxPayloadSizeInBytes", 1*bytesize.KB)
	config.Set("Router.jobRetention", "175200h")

	destType := "MARKETO_BULK_UPLOAD"

	sources := []backendconfig.SourceT{
		{
			ID:      "sourceID",
			Enabled: true,
			Destinations: []backendconfig.DestinationT{
				{
					ID:   "destinationID",
					Name: "Marketo Bulk Upload",
					DestinationDefinition: backendconfig.DestinationDefinitionT{
						Name:        destType,
						DisplayName: "Marketo Bulk Upload",
					},
					Enabled:            true,
					IsProcessorEnabled: true,
				},
			},
			WorkspaceID: "workspaceID",
		},
	}

	// uploadJobs are the jobs of a batch that an async worker uploads
	uploadJobs := func(jobIDs ...int64) []*jobsdb.JobT {
		var jobs []*jobsdb.JobT
		for _, jobID := range jobIDs {
			jobs = append(jobs, &jobsdb.JobT{
				JobID:       jobID,
				WorkspaceId: "workspaceID",
				Parameters:  []byte(`{"source_id": "sourceID", "destination_id": "destinationID"}`),
			})
		}
		return jobs
	}
	setDestinations := func(batchRouter *Handle) {
		for _, source := range sources {
			for _, destination := range source.Destinations {
				batchRouter.destinationsMap[destination.ID] = &routerutils.DestinationWithSources{
					Destination: destination,
					Sources:     []backendconfig.SourceT{source},
				}
			}
		}
	}

	t.Run("Upload", func(t *testing.T) {
		t.Run("All Status", func(t *testing.T) {
			mockCtrl := gomock.NewController(t)
			mockBatchRouterJobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
			mockDestinationDebugger := mockdestinationdebugger.NewMockDestinationDebugger(mockCtrl)

			batchRouter := defaultHandle(destType)
			batchRouter.jobsDB = mockBatchRouterJobsDB
			batchRouter.debugger = mockDestinationDebugger

			mockBatchRouterJobsDB.EXPECT().UpdateJobStatusInTx(
				gomock.Any(), gomock.Any(), gomock.Any(),
			).Times(1).Do(func(ctx context.Context, _ any, statuses []*jobsdb.JobStatusT) {
				require.Len(t, statuses, 4)

				require.Equal(t, int64(1), statuses[0].JobID)
				require.Equal(t, jobsdb.Importing.State, statuses[0].JobState)
				require.Equal(t, "200", statuses[0].ErrorCode)
				require.Empty(t, gjson.GetBytes(statuses[0].ErrorResponse, "error").String())
				require.JSONEq(t, `{"importID": "importID"}`, string(statuses[0].Parameters))
				require.NotEmpty(t, gjson.GetBytes(statuses[0].JobParameters, "destination_id").String())

				require.Equal(t, int64(2), statuses[1].JobID)
				require.Equal(t, jobsdb.Succeeded.State, statuses[1].JobState)
				require.Equal(t, "200", statuses[1].ErrorCode)
				require.Empty(t, gjson.GetBytes(statuses[1].ErrorResponse, "error").String())
				require.JSONEq(t, `{}`, string(statuses[1].Parameters))
				require.NotEmpty(t, gjson.GetBytes(statuses[1].JobParameters, "destination_id").String())

				require.Equal(t, int64(3), statuses[2].JobID)
				require.Equal(t, jobsdb.Failed.State, statuses[2].JobState)
				require.Equal(t, "500", statuses[2].ErrorCode)
				require.Equal(t, "mocked failed reason", gjson.GetBytes(statuses[2].ErrorResponse, "error").String())
				require.JSONEq(t, `{}`, string(statuses[2].Parameters))
				require.NotEmpty(t, gjson.GetBytes(statuses[2].JobParameters, "destination_id").String())

				require.Equal(t, int64(4), statuses[3].JobID)
				require.Equal(t, jobsdb.Aborted.State, statuses[3].JobState)
				require.Equal(t, "400", statuses[3].ErrorCode)
				require.Equal(t, "mocked abort reason", gjson.GetBytes(statuses[3].ErrorResponse, "error").String())
				require.JSONEq(t, `{}`, string(statuses[3].Parameters))
				require.NotEmpty(t, gjson.GetBytes(statuses[3].JobParameters, "destination_id").String())
			}).Return(nil)
			mockBatchRouterJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil)
			mockDestinationDebugger.EXPECT().RecordEventDeliveryStatus(gomock.Any(), gomock.Any()).Times(1).Do(func(destinationID string, deliveryStatus *destinationdebugger.DeliveryStatusT) {
				require.Equal(t, "3 events", deliveryStatus.EventName)
				require.Empty(t, deliveryStatus.EventType)
				require.JSONEq(t, `{"success":"1 events","failed":"2 events"}`, string(deliveryStatus.Payload))
				require.Equal(t, 1, deliveryStatus.AttemptNum)
				require.Equal(t, jobsdb.Failed.State, deliveryStatus.JobState)
				require.Equal(t, "500", deliveryStatus.ErrorCode)
				require.NotEmpty(t, deliveryStatus.ErrorResponse)
			}).Return(true)

			setDestinations(batchRouter)
			w := newTestAsyncWorker(t, batchRouter, "destinationID", &mockAsyncDestinationManager{
				uploadOutput: common.AsyncUploadOutput{
					ImportingJobIDs:     []int64{1},
					ImportingParameters: []byte(`{"importID": "importID"}`),
					SucceededJobIDs:     []int64{2},
					SuccessResponse:     "mocked success response",
					FailedJobIDs:        []int64{3},
					FailedReason:        "mocked failed reason",
					AbortJobIDs:         []int64{4},
					AbortReason:         "mocked abort reason",
					ImportingCount:      1,
					FailedCount:         1,
					AbortCount:          1,
				},
			})
			w.batch.jobs = uploadJobs(1, 2, 3, 4)
			w.uploadBatch()
			require.Len(t, w.imports, 1)
		})
		t.Run("Importing Status", func(t *testing.T) {
			mockCtrl := gomock.NewController(t)
			mockBatchRouterJobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
			mockDestinationDebugger := mockdestinationdebugger.NewMockDestinationDebugger(mockCtrl)

			batchRouter := defaultHandle(destType)
			batchRouter.jobsDB = mockBatchRouterJobsDB
			batchRouter.debugger = mockDestinationDebugger

			mockBatchRouterJobsDB.EXPECT().UpdateJobStatusInTx(
				gomock.Any(), gomock.Any(), gomock.Any(),
			).Times(1).Do(func(ctx context.Context, _ any, statuses []*jobsdb.JobStatusT) {
				require.Len(t, statuses, 4)

				for i := range 4 {
					require.Equal(t, int64(i+1), statuses[i].JobID)
					require.Equal(t, jobsdb.Importing.State, statuses[i].JobState)
					require.Equal(t, "200", statuses[i].ErrorCode)
					require.Empty(t, gjson.GetBytes(statuses[i].ErrorResponse, "error").String())
					require.JSONEq(t, `{"importID": "importID"}`, string(statuses[i].Parameters))
					require.NotEmpty(t, gjson.GetBytes(statuses[i].JobParameters, "destination_id").String())
				}
			}).Return(nil)
			mockBatchRouterJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil)
			mockDestinationDebugger.EXPECT().RecordEventDeliveryStatus(gomock.Any(), gomock.Any()).Times(0)

			setDestinations(batchRouter)
			w := newTestAsyncWorker(t, batchRouter, "destinationID", &mockAsyncDestinationManager{
				uploadOutput: common.AsyncUploadOutput{
					ImportingJobIDs:     []int64{1, 2, 3, 4},
					ImportingParameters: []byte(`{"importID": "importID"}`),
					ImportingCount:      4,
				},
			})
			w.batch.jobs = uploadJobs(1, 2, 3, 4)
			w.uploadBatch()
			require.Len(t, w.imports, 1)
			require.Len(t, w.imports[0].jobs, 4)
		})
	})
	t.Run("Poll (StatusCode=StatusBadRequest)", func(t *testing.T) {
		mockCtrl := gomock.NewController(t)
		mockBatchRouterJobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
		mockDestinationDebugger := mockdestinationdebugger.NewMockDestinationDebugger(mockCtrl)

		batchRouter := defaultHandle(destType)
		batchRouter.jobsDB = mockBatchRouterJobsDB
		batchRouter.debugger = mockDestinationDebugger

		statsStore := useMemStats(t)

		batchRouter.asyncGetImportingIterations = statsStore.NewStat("async_get_importing_iterations", stats.HistogramType)

		mockBatchRouterJobsDB.EXPECT().GetImporting(
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(
			importingOnce(&jobsdb.JobT{
				UUID:         uuid.New(),
				UserID:       "u1",
				JobID:        1,
				CreatedAt:    time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
				ExpireAt:     time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
				CustomVal:    destType,
				EventPayload: []byte(`{"key": "value"}`),
				LastJobStatus: jobsdb.JobStatusT{
					AttemptNum:    1,
					ErrorResponse: []byte(`{"firstAttemptedAt": "2024-01-01T00:00:00.000Z"}`),
					Parameters:    []byte(`{"importId": "importID", "importCount": 1}`),
				},
				Parameters: []byte(`{"source_id": "sourceID", "destination_id": "destinationID"}`),
			}),
		).AnyTimes()
		mockBatchRouterJobsDB.EXPECT().UpdateJobStatusInTx(
			gomock.Any(), gomock.Any(), gomock.Any(),
		).Times(1).Do(func(ctx context.Context, _ any, statuses []*jobsdb.JobStatusT) {
			require.Len(t, statuses, 1)
			require.Equal(t, int64(1), statuses[0].JobID)
			require.Equal(t, jobsdb.Aborted.State, statuses[0].JobState)
			require.Empty(t, statuses[0].ErrorCode)
			require.Equal(t, "", gjson.GetBytes(statuses[0].ErrorResponse, "error").String())
			require.JSONEq(t, `{}`, string(statuses[0].Parameters))
			require.JSONEq(t, `{"source_id": "sourceID", "destination_id": "destinationID"}`, string(statuses[0].JobParameters))
		}).Return(nil)
		mockBatchRouterJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
			_ = f(jobsdb.EmptyUpdateSafeTx())
		}).Return(nil)
		mockDestinationDebugger.EXPECT().RecordEventDeliveryStatus(gomock.Any(), gomock.Any()).Times(1).Do(func(destinationID string, deliveryStatus *destinationdebugger.DeliveryStatusT) {
			require.Equal(t, "1 events", deliveryStatus.EventName)
			require.Empty(t, deliveryStatus.EventType)
			require.JSONEq(t, `{"success":"0 events","failed":"1 events"}`, string(deliveryStatus.Payload))
			require.Equal(t, 1, deliveryStatus.AttemptNum)
			require.Equal(t, jobsdb.Failed.State, deliveryStatus.JobState)
			require.Equal(t, "500", deliveryStatus.ErrorCode)
			require.NotEmpty(t, deliveryStatus.ErrorResponse)
		}).Return(true)

		setDestinations(batchRouter)
		pollWithAsyncWorker(t, batchRouter, &mockAsyncDestinationManager{
			pollOutput: common.PollStatusResponse{
				InProgress: false,
				StatusCode: http.StatusBadRequest,
			},
		})
		require.EqualValues(t, 1, statsStore.Get("async_aborted_job_count", batchRouter.asyncDestinationTags("destinationID")).LastValue())
		require.EqualValues(t, 2, statsStore.Get("async_get_importing_iterations", stats.Tags{}).LastValue(), "a query that finds the import, and one that finds no more jobs")
		require.Len(t, statsStore.Get("async_find_import_time", batchRouter.asyncDestinationTags("destinationID")).Durations(), 1)
		require.Len(t, statsStore.Get("async_poll_status_update_time", batchRouter.asyncDestinationTags("destinationID")).Durations(), 1)
		require.Len(t, statsStore.Get("async_import_duration", batchRouter.asyncDestinationTags("destinationID")).Durations(), 1)
	})
	t.Run("Poll (StatusCode=StatusOK)", func(t *testing.T) {
		t.Run("not HasFailed and HasWarning", func(t *testing.T) {
			mockCtrl := gomock.NewController(t)
			mockBatchRouterJobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
			mockDestinationDebugger := mockdestinationdebugger.NewMockDestinationDebugger(mockCtrl)

			batchRouter := defaultHandle(destType)
			batchRouter.jobsDB = mockBatchRouterJobsDB
			batchRouter.debugger = mockDestinationDebugger

			statsStore := useMemStats(t)

			batchRouter.asyncGetImportingIterations = statsStore.NewStat("async_get_importing_iterations", stats.HistogramType)

			mockBatchRouterJobsDB.EXPECT().GetImporting(
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
			).DoAndReturn(
				importingOnce(&jobsdb.JobT{
					UUID:         uuid.New(),
					UserID:       "u1",
					JobID:        1,
					CreatedAt:    time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
					ExpireAt:     time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
					CustomVal:    destType,
					EventPayload: []byte(`{"key": "value"}`),
					LastJobStatus: jobsdb.JobStatusT{
						AttemptNum:    1,
						ErrorResponse: []byte(`{"firstAttemptedAt": "2024-01-01T00:00:00.000Z"}`),
						Parameters:    []byte(`{"importId": "importID", "importCount": 1}`),
					},
					Parameters: []byte(`{"source_id": "sourceID", "destination_id": "destinationID"}`),
				}),
			).AnyTimes()
			mockBatchRouterJobsDB.EXPECT().UpdateJobStatusInTx(
				gomock.Any(), gomock.Any(), gomock.Any(),
			).Times(1).Do(func(ctx context.Context, _ any, statuses []*jobsdb.JobStatusT) {
				require.Len(t, statuses, 1)
				require.Equal(t, int64(1), statuses[0].JobID)
				require.Equal(t, jobsdb.Succeeded.State, statuses[0].JobState)
				require.Empty(t, statuses[0].ErrorCode)
				require.Empty(t, gjson.GetBytes(statuses[0].ErrorResponse, "error").String())
				require.JSONEq(t, `{}`, string(statuses[0].Parameters))
				require.JSONEq(t, `{"source_id": "sourceID", "destination_id": "destinationID"}`, string(statuses[0].JobParameters))
			}).Return(nil)
			mockBatchRouterJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil)
			mockDestinationDebugger.EXPECT().RecordEventDeliveryStatus(gomock.Any(), gomock.Any()).Times(1).Do(func(destinationID string, deliveryStatus *destinationdebugger.DeliveryStatusT) {
				require.Equal(t, "1 events", deliveryStatus.EventName)
				require.Empty(t, deliveryStatus.EventType)
				require.JSONEq(t, `{"success":"1 events","failed":"0 events"}`, string(deliveryStatus.Payload))
				require.Equal(t, 1, deliveryStatus.AttemptNum)
				require.Equal(t, jobsdb.Succeeded.State, deliveryStatus.JobState)
				require.Equal(t, "200", deliveryStatus.ErrorCode)
				require.JSONEq(t, `{"success":"OK"}`, string(deliveryStatus.ErrorResponse))
			}).Return(true)

			setDestinations(batchRouter)
			pollWithAsyncWorker(t, batchRouter, &mockAsyncDestinationManager{
				pollOutput: common.PollStatusResponse{
					InProgress: false,
					StatusCode: http.StatusOK,
					Complete:   true,
					HasFailed:  false,
					HasWarning: false,
				},
			})
			require.EqualValues(t, 1, statsStore.Get("async_successful_job_count", batchRouter.asyncDestinationTags("destinationID")).LastValue())
		})
		t.Run("HasFailed and HasWarning", func(t *testing.T) {
			mockCtrl := gomock.NewController(t)
			mockBatchRouterJobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
			mockDestinationDebugger := mockdestinationdebugger.NewMockDestinationDebugger(mockCtrl)

			batchRouter := defaultHandle(destType)
			batchRouter.now = func() time.Time {
				return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
			}
			batchRouter.jobsDB = mockBatchRouterJobsDB
			batchRouter.debugger = mockDestinationDebugger

			statsStore := useMemStats(t)

			batchRouter.asyncGetImportingIterations = statsStore.NewStat("async_get_importing_iterations", stats.HistogramType)

			var importingJobs []*jobsdb.JobT
			for i := range 4 {
				importingJobs = append(importingJobs, &jobsdb.JobT{
					UUID:         uuid.New(),
					UserID:       "u" + strconv.Itoa(i+1),
					JobID:        int64(i + 1),
					CreatedAt:    time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
					ExpireAt:     time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
					CustomVal:    destType,
					EventPayload: []byte(`{"key": "value"}`),
					LastJobStatus: jobsdb.JobStatusT{
						AttemptNum:    1,
						ErrorResponse: []byte(`{"firstAttemptedAt": "2024-01-01T00:00:00.000Z"}`),
						Parameters:    []byte(`{"importId": "importID", "importCount": 4}`),
					},
					Parameters: []byte(`{"source_id": "sourceID", "destination_id": "destinationID"}`),
				})
			}
			mockBatchRouterJobsDB.EXPECT().GetImporting(
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
			).DoAndReturn(
				importingOnce(importingJobs...),
			).AnyTimes()
			mockBatchRouterJobsDB.EXPECT().UpdateJobStatusInTx(
				gomock.Any(), gomock.Any(), gomock.Any(),
			).Times(1).Do(func(ctx context.Context, _ any, statuses []*jobsdb.JobStatusT) {
				require.Len(t, statuses, 4)
				require.Equal(t, int64(1), statuses[0].JobID)
				require.Equal(t, jobsdb.Succeeded.State, statuses[0].JobState)
				require.Equal(t, "200", statuses[0].ErrorCode)
				require.Empty(t, gjson.GetBytes(statuses[0].ErrorResponse, "error").String())
				require.JSONEq(t, `{}`, string(statuses[0].Parameters))
				require.JSONEq(t, `{"source_id": "sourceID", "destination_id": "destinationID"}`, string(statuses[0].JobParameters))

				require.Equal(t, int64(2), statuses[1].JobID)
				require.Equal(t, jobsdb.Failed.State, statuses[1].JobState)
				require.Equal(t, "400", statuses[1].ErrorCode)
				require.Equal(t, "failed reason", gjson.GetBytes(statuses[1].ErrorResponse, "Error").String())
				require.JSONEq(t, `{}`, string(statuses[1].Parameters))
				require.JSONEq(t, `{"source_id": "sourceID", "destination_id": "destinationID"}`, string(statuses[1].JobParameters))

				require.Equal(t, int64(3), statuses[2].JobID)
				require.Equal(t, jobsdb.Succeeded.State, statuses[2].JobState)
				require.Equal(t, "200", statuses[2].ErrorCode)
				require.Equal(t, "warning reason", gjson.GetBytes(statuses[2].ErrorResponse, "Remarks").String())
				require.JSONEq(t, `{}`, string(statuses[2].Parameters))
				require.JSONEq(t, `{"source_id": "sourceID", "destination_id": "destinationID"}`, string(statuses[2].JobParameters))

				require.Equal(t, int64(4), statuses[3].JobID)
				require.Equal(t, jobsdb.Aborted.State, statuses[3].JobState)
				require.Equal(t, "400", statuses[3].ErrorCode)
				require.Equal(t, "aborted reason", gjson.GetBytes(statuses[3].ErrorResponse, "Error").String())
				require.JSONEq(t, `{}`, string(statuses[3].Parameters))
				require.JSONEq(t, `{"source_id": "sourceID", "destination_id": "destinationID"}`, string(statuses[3].JobParameters))
			}).Return(nil)
			mockBatchRouterJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
				_ = f(jobsdb.EmptyUpdateSafeTx())
			}).Return(nil)
			mockDestinationDebugger.EXPECT().RecordEventDeliveryStatus(gomock.Any(), gomock.Any()).Times(1).Do(func(destinationID string, deliveryStatus *destinationdebugger.DeliveryStatusT) {
				require.Equal(t, "4 events", deliveryStatus.EventName)
				require.Empty(t, deliveryStatus.EventType)
				require.JSONEq(t, `{"success":"2 events","failed":"2 events"}`, string(deliveryStatus.Payload))
				require.Equal(t, 1, deliveryStatus.AttemptNum)
				require.Equal(t, jobsdb.Failed.State, deliveryStatus.JobState)
				require.Equal(t, "500", deliveryStatus.ErrorCode)
				require.NotEmpty(t, deliveryStatus.ErrorResponse)
			}).Return(true)

			setDestinations(batchRouter)
			pollWithAsyncWorker(t, batchRouter, &mockAsyncDestinationManager{
				pollOutput: common.PollStatusResponse{
					InProgress: false,
					StatusCode: http.StatusOK,
					Complete:   true,
					HasFailed:  true,
					HasWarning: true,
				},
				statsOutput: common.GetUploadStatsResponse{
					StatusCode: http.StatusOK,
					Metadata: common.EventStatMeta{
						SucceededKeys: []int64{1},
						FailedKeys:    []int64{2},
						WarningKeys:   []int64{3},
						AbortedKeys:   []int64{4},
						FailedReasons: map[int64]string{
							2: "failed reason",
						},
						WarningReasons: map[int64]string{
							3: "warning reason",
						},
						AbortedReasons: map[int64]string{
							4: "aborted reason",
						},
					},
				},
			})
			require.EqualValues(t, 2, statsStore.Get("async_successful_job_count", batchRouter.asyncDestinationTags("destinationID")).LastValue())
			require.EqualValues(t, 1, statsStore.Get("async_failed_job_count", batchRouter.asyncDestinationTags("destinationID")).LastValue())
			require.EqualValues(t, 1, statsStore.Get("async_aborted_job_count", batchRouter.asyncDestinationTags("destinationID")).LastValue())
		})
	})
	t.Run("Poll (StatusCode not StatusOK and StatusBadRequest)", func(t *testing.T) {
		mockCtrl := gomock.NewController(t)
		mockBatchRouterJobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
		mockDestinationDebugger := mockdestinationdebugger.NewMockDestinationDebugger(mockCtrl)

		batchRouter := defaultHandle(destType)
		batchRouter.now = func() time.Time {
			return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		}
		batchRouter.jobsDB = mockBatchRouterJobsDB
		batchRouter.debugger = mockDestinationDebugger

		statsStore := useMemStats(t)

		batchRouter.asyncGetImportingIterations = statsStore.NewStat("async_get_importing_iterations", stats.HistogramType)

		mockBatchRouterJobsDB.EXPECT().GetImporting(
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(
			importingOnce(&jobsdb.JobT{
				UUID:         uuid.New(),
				UserID:       "u1",
				JobID:        1,
				CreatedAt:    time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
				ExpireAt:     time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
				CustomVal:    destType,
				EventPayload: []byte(`{"key": "value"}`),
				LastJobStatus: jobsdb.JobStatusT{
					AttemptNum:    1,
					ErrorResponse: []byte(`{"firstAttemptedAt": "2024-01-01T00:00:00.000Z"}`),
					Parameters:    []byte(`{"importId": "importID", "importCount": 1}`),
				},
				Parameters: []byte(`{"source_id": "sourceID", "destination_id": "destinationID"}`),
			}),
		).AnyTimes()
		mockBatchRouterJobsDB.EXPECT().UpdateJobStatusInTx(
			gomock.Any(), gomock.Any(), gomock.Any(),
		).Times(1).Do(func(ctx context.Context, _ any, statuses []*jobsdb.JobStatusT) {
			require.Len(t, statuses, 1)
			require.Equal(t, int64(1), statuses[0].JobID)
			require.Equal(t, jobsdb.Failed.State, statuses[0].JobState)
			require.Equal(t, "401", statuses[0].ErrorCode)
			require.Equal(t, "failed with status code 401", gjson.GetBytes(statuses[0].ErrorResponse, "error").String())
			require.JSONEq(t, `{}`, string(statuses[0].Parameters))
			require.JSONEq(t, `{"source_id": "sourceID", "destination_id": "destinationID"}`, string(statuses[0].JobParameters))
		}).Return(nil)
		mockBatchRouterJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
			_ = f(jobsdb.EmptyUpdateSafeTx())
		}).Return(nil)
		mockDestinationDebugger.EXPECT().RecordEventDeliveryStatus(gomock.Any(), gomock.Any()).Times(1).Do(func(destinationID string, deliveryStatus *destinationdebugger.DeliveryStatusT) {
			require.Equal(t, "1 events", deliveryStatus.EventName)
			require.Empty(t, deliveryStatus.EventType)
			require.JSONEq(t, `{"success":"0 events","failed":"1 events"}`, string(deliveryStatus.Payload))
			require.Equal(t, 1, deliveryStatus.AttemptNum)
			require.Equal(t, jobsdb.Failed.State, deliveryStatus.JobState)
			require.Equal(t, "500", deliveryStatus.ErrorCode)
			require.NotEmpty(t, deliveryStatus.ErrorResponse)
		}).Return(true)

		setDestinations(batchRouter)
		pollWithAsyncWorker(t, batchRouter, &mockAsyncDestinationManager{
			pollOutput: common.PollStatusResponse{
				InProgress: false,
				StatusCode: http.StatusUnauthorized,
				Error:      "failed with status code 401",
			},
		})
		require.EqualValues(t, 1, statsStore.Get("async_failed_job_count", batchRouter.asyncDestinationTags("destinationID")).LastValue())
	})
	t.Run("Fetch", func(t *testing.T) {
		t.Run("Invalid Destination", func(t *testing.T) {
			destType := "SOME_INVALID_DESTINATION_TYPE"
			destination := backendconfig.DestinationT{
				ID:      "destinationID",
				Name:    destType,
				Enabled: true,
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Name: destType,
				},
			}
			source := backendconfig.SourceT{
				ID: "sourceID",
				Destinations: []backendconfig.DestinationT{
					destination,
				},
			}

			batchRouter := defaultHandle(destType)
			invalidManager, ok := batchRouter.newAsyncDestinationManager(&destination).(*common.InvalidManager)
			require.True(t, ok)
			require.Equal(t, batchRouter.now(), invalidManager.FailedAt)
			batchRouter.destinationsMap[destination.ID] = &routerutils.DestinationWithSources{
				Destination: destination,
				Sources:     []backendconfig.SourceT{source},
			}
			batchRouter.drainer = routerutils.NewDrainer(config.Default, func(destinationID string) (*routerutils.DestinationWithSources, bool) {
				dest, ok := batchRouter.destinationsMap[destinationID]
				return dest, ok
			})
			mockCtrl := gomock.NewController(t)
			mockJobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
			batchRouter.jobsDB = mockJobsDB
			job := &jobsdb.JobT{
				JobID:        1,
				CreatedAt:    time.Now(),
				EventPayload: []byte(`{"key": "value"}`),
				Parameters:   []byte(`{"source_id": "sourceID", "destination_id": "destinationID"}`),
			}
			mockJobsDB.EXPECT().GetJobs(gomock.Any(), gomock.Any(), gomock.Any()).Times(1).
				Return(jobsdb.JobsResult{Jobs: []*jobsdb.JobT{job}}, nil)
			mockJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Times(1).
				Do(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) {
					_ = f(jobsdb.EmptyUpdateSafeTx())
				}).Return(nil)
			mockJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Any()).Times(1).
				Do(func(ctx context.Context, _ any, statuses []*jobsdb.JobStatusT) {
					require.Len(t, statuses, 1)
					require.Equal(t, job.JobID, statuses[0].JobID)
					require.Equal(t, jobsdb.Aborted.State, statuses[0].JobState)
					require.Equal(t, "SOME_INVALID_DESTINATION_TYPE initialization failed with error: invalid destination type", gjson.GetBytes(statuses[0].ErrorResponse, "Error").String())
				}).Return(nil)

			w := newTestAsyncWorker(t, batchRouter, destination.ID, invalidManager)
			w.fetch(t.Context(), w.batch)
			require.True(t, w.batch.empty())
		})
	})

	t.Run("setMultipleJobStatus marks failed jobs as drained when retry limit is reached", func(t *testing.T) {
		mockCtrl := gomock.NewController(t)
		mockBatchRouterJobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)

		batchRouter := defaultHandle(destType)
		batchRouter.jobsDB = mockBatchRouterJobsDB
		batchRouter.rsourcesService = rsources.NewNoOpService()
		batchRouter.maxFailedCountForJob = config.SingleValueLoader(1)
		batchRouter.retryTimeWindow = config.SingleValueLoader(time.Nanosecond)
		batchRouter.destinationsMap["destinationID"] = &routerutils.DestinationWithSources{
			Destination: backendconfig.DestinationT{ID: "destinationID"},
			Sources: []backendconfig.SourceT{
				{ID: "sourceID", WorkspaceID: "workspaceID"},
			},
		}

		jobID := int64(101)
		jobParameters := []byte(`{"source_id":"sourceID","destination_id":"destinationID","workspaceId":"workspaceID"}`)
		firstAttempt := time.Now().Add(-1 * time.Hour)

		mockBatchRouterJobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).Times(1).DoAndReturn(func(ctx context.Context, f func(tx jobsdb.UpdateSafeTx) error) error {
			return f(jobsdb.EmptyUpdateSafeTx())
		})
		mockBatchRouterJobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Any()).Times(1).Do(func(ctx context.Context, tx any, statuses []*jobsdb.JobStatusT) {
			require.Len(t, statuses, 1)
			require.Equal(t, jobID, statuses[0].JobID)
			require.Equal(t, jobsdb.Aborted.State, statuses[0].JobState)
			require.Equal(t, routerutils.DRAIN_ERROR_CODE, statuses[0].ErrorCode)
		}).Return(nil)

		batchRouter.setMultipleJobStatus(setMultipleJobStatusParams{
			AttemptNums:       map[int64]int{jobID: 1},
			FirstAttemptedAts: map[int64]time.Time{jobID: firstAttempt},
			JobParameters:     map[int64]stdjson.RawMessage{jobID: jobParameters},
			PartitionIDs:      map[int64]string{jobID: "partition-1"},
			AsyncOutput: common.AsyncUploadOutput{
				DestinationID: "destinationID",
				FailedJobIDs:  []int64{jobID},
				FailedReason:  "transient failure",
			},
		})
	})

	t.Run("prepareJobStatusList marks failed jobs as drained when retry limit is reached", func(t *testing.T) {
		batchRouter := defaultHandle(destType)
		batchRouter.maxFailedCountForJob = config.SingleValueLoader(1)
		batchRouter.retryTimeWindow = config.SingleValueLoader(time.Nanosecond)

		importingList := []*jobsdb.JobT{
			{
				JobID: 201,
				LastJobStatus: jobsdb.JobStatusT{
					AttemptNum:    1,
					ErrorResponse: []byte(`{"firstAttemptedAt":"2024-01-01T00:00:00.000Z"}`),
				},
				Parameters:  []byte(`{"source_id":"sourceID","destination_id":"destinationID"}`),
				WorkspaceId: "workspaceID",
				PartitionID: "partition-1",
				CustomVal:   destType,
			},
		}

		statusList, abortedJobsList, _ := batchRouter.prepareJobStatusList(
			importingList,
			jobsdb.JobStatusT{JobState: jobsdb.Failed.State, ErrorCode: "500", ErrorResponse: []byte(`{"error":"failed"}`)},
			"sourceID",
			"destinationID",
		)

		require.Len(t, statusList, 1)
		require.Len(t, abortedJobsList, 1)
		require.Equal(t, jobsdb.Aborted.State, statusList[0].JobState)
		require.Equal(t, routerutils.DRAIN_ERROR_CODE, statusList[0].ErrorCode)
	})
}
