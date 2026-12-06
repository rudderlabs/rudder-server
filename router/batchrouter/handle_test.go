package batchrouter

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/filemanager/mock_filemanager"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	mocksJobsDB "github.com/rudderlabs/rudder-server/mocks/jobsdb"
	"github.com/rudderlabs/rudder-server/services/rsources"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/timeutil"
)

// TestGenerateSchemaMapCornerCases tests various corner cases for the generateSchemaMap function
func TestGenerateSchemaMap(t *testing.T) {
	testCases := []struct {
		name      string
		setupJobs func() []*jobsdb.JobT
		expected  map[string]map[string]string
	}{
		{
			name: "Empty Jobs List",
			setupJobs: func() []*jobsdb.JobT {
				return []*jobsdb.JobT{}
			},
			expected: map[string]map[string]string{},
		},
		{
			name: "Jobs With No Table Name",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 3)
				for i := range 3 {
					// Create metadata without table name
					metadata := map[string]any{
						"columns": map[string]string{
							"column_1": "string",
						},
					}
					eventPayload := map[string]any{
						"metadata": metadata,
					}
					payload, _ := jsonrs.Marshal(eventPayload)
					jobs[i] = &jobsdb.JobT{
						JobID:        int64(i + 1),
						EventPayload: payload,
					}
				}
				return jobs
			},
			expected: map[string]map[string]string{},
		},
		{
			name: "Jobs With Empty Columns",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 3)
				for i := range 3 {
					metadata := map[string]any{
						"table":   "table_1",
						"columns": map[string]string{},
					}
					eventPayload := map[string]any{
						"metadata": metadata,
					}
					payload, _ := jsonrs.Marshal(eventPayload)
					jobs[i] = &jobsdb.JobT{
						JobID:        int64(i + 1),
						EventPayload: payload,
					}
				}
				return jobs
			},
			expected: map[string]map[string]string{
				"table_1": {},
			},
		},
		{
			name: "Type Precedence - Text Over String",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 2)

				// First job with string type
				metadata1 := map[string]any{
					"table": "table_1",
					"columns": map[string]string{
						"column_1": "string",
					},
				}
				eventPayload1 := map[string]any{
					"metadata": metadata1,
				}
				payload1, _ := jsonrs.Marshal(eventPayload1)
				jobs[0] = &jobsdb.JobT{
					JobID:        1,
					EventPayload: payload1,
				}

				// Second job with text type for same column
				metadata2 := map[string]any{
					"table": "table_1",
					"columns": map[string]string{
						"column_1": "text",
					},
				}
				eventPayload2 := map[string]any{
					"metadata": metadata2,
				}
				payload2, _ := jsonrs.Marshal(eventPayload2)
				jobs[1] = &jobsdb.JobT{
					JobID:        2,
					EventPayload: payload2,
				}

				return jobs
			},
			expected: map[string]map[string]string{
				"table_1": {
					"column_1": "text",
				},
			},
		},
		{
			name: "Type Precedence - String Not Overriding Text",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 2)

				// First job with text type
				metadata1 := map[string]any{
					"table": "table_1",
					"columns": map[string]string{
						"column_1": "text",
					},
				}
				eventPayload1 := map[string]any{
					"metadata": metadata1,
				}
				payload1, _ := jsonrs.Marshal(eventPayload1)
				jobs[0] = &jobsdb.JobT{
					JobID:        1,
					EventPayload: payload1,
				}

				// Second job with string type for same column
				metadata2 := map[string]any{
					"table": "table_1",
					"columns": map[string]string{
						"column_1": "string",
					},
				}
				eventPayload2 := map[string]any{
					"metadata": metadata2,
				}
				payload2, _ := jsonrs.Marshal(eventPayload2)
				jobs[1] = &jobsdb.JobT{
					JobID:        2,
					EventPayload: payload2,
				}

				return jobs
			},
			expected: map[string]map[string]string{
				"table_1": {
					"column_1": "text",
				},
			},
		},
		{
			name: "Multiple Tables With Overlapping Column Names",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 2)

				// Job for table_1
				metadata1 := map[string]any{
					"table": "table_1",
					"columns": map[string]string{
						"column_1": "string",
						"column_2": "int",
					},
				}
				eventPayload1 := map[string]any{
					"metadata": metadata1,
				}
				payload1, _ := jsonrs.Marshal(eventPayload1)
				jobs[0] = &jobsdb.JobT{
					JobID:        1,
					EventPayload: payload1,
				}

				// Job for table_2 with some overlapping column names
				metadata2 := map[string]any{
					"table": "table_2",
					"columns": map[string]string{
						"column_1": "text",  // Same name but different type
						"column_3": "float", // Unique to table_2
					},
				}
				eventPayload2 := map[string]any{
					"metadata": metadata2,
				}
				payload2, _ := jsonrs.Marshal(eventPayload2)
				jobs[1] = &jobsdb.JobT{
					JobID:        2,
					EventPayload: payload2,
				}

				return jobs
			},
			expected: map[string]map[string]string{
				"table_1": {
					"column_1": "string",
					"column_2": "int",
				},
				"table_2": {
					"column_1": "text",
					"column_3": "float",
				},
			},
		},
		{
			name: "Mixed Valid and Invalid Jobs",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 4)

				// Valid job 1
				metadata1 := map[string]any{
					"table": "table_1",
					"columns": map[string]string{
						"column_1": "string",
					},
				}
				eventPayload1 := map[string]any{
					"metadata": metadata1,
				}
				payload1, _ := jsonrs.Marshal(eventPayload1)
				jobs[0] = &jobsdb.JobT{
					JobID:        1,
					EventPayload: payload1,
				}

				// Invalid job - no table name
				metadata2 := map[string]any{
					"columns": map[string]string{
						"column_1": "int",
					},
				}
				eventPayload2 := map[string]any{
					"metadata": metadata2,
				}
				payload2, _ := jsonrs.Marshal(eventPayload2)
				jobs[1] = &jobsdb.JobT{
					JobID:        2,
					EventPayload: payload2,
				}

				// Valid job 2 - same table as job 1
				metadata3 := map[string]any{
					"table": "table_1",
					"columns": map[string]string{
						"column_2": "float",
					},
				}
				eventPayload3 := map[string]any{
					"metadata": metadata3,
				}
				payload3, _ := jsonrs.Marshal(eventPayload3)
				jobs[2] = &jobsdb.JobT{
					JobID:        3,
					EventPayload: payload3,
				}

				// Invalid job - empty payload
				jobs[3] = &jobsdb.JobT{
					JobID:        4,
					EventPayload: []byte{},
				}

				return jobs
			},
			expected: map[string]map[string]string{
				"table_1": {
					"column_1": "string",
					"column_2": "float",
				},
			},
		},
		{
			name: "Many Tables With Few Jobs Each",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 10)

				// Create 10 jobs with 10 different tables
				for i := range 10 {
					tableName := fmt.Sprintf("table_%d", i)
					metadata := map[string]any{
						"table": tableName,
						"columns": map[string]string{
							"column_1": "string",
							"column_2": "int",
						},
					}
					eventPayload := map[string]any{
						"metadata": metadata,
					}
					payload, _ := jsonrs.Marshal(eventPayload)
					jobs[i] = &jobsdb.JobT{
						JobID:        int64(i + 1),
						EventPayload: payload,
					}
				}

				return jobs
			},
			expected: func() map[string]map[string]string {
				result := make(map[string]map[string]string)
				for i := range 10 {
					tableName := fmt.Sprintf("table_%d", i)
					result[tableName] = map[string]string{
						"column_1": "string",
						"column_2": "int",
					}
				}
				return result
			}(),
		},
		{
			name: "Few Tables With Many Jobs Each",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 20)

				// Create 20 jobs with only 2 different tables
				for i := range 20 {
					tableIndex := i % 2
					tableName := fmt.Sprintf("table_%d", tableIndex)

					// Add some variation in columns based on job index
					columns := map[string]string{
						"column_1": "string",
						"column_2": "int",
					}

					// Every third job adds an extra column
					if i%3 == 0 {
						columns[fmt.Sprintf("extra_column_%d", i)] = "float"
					}

					metadata := map[string]any{
						"table":   tableName,
						"columns": columns,
					}
					eventPayload := map[string]any{
						"metadata": metadata,
					}
					payload, _ := jsonrs.Marshal(eventPayload)
					jobs[i] = &jobsdb.JobT{
						JobID:        int64(i + 1),
						EventPayload: payload,
					}
				}

				return jobs
			},
			expected: map[string]map[string]string{
				"table_0": {
					"column_1":        "string",
					"column_2":        "int",
					"extra_column_0":  "float",
					"extra_column_6":  "float",
					"extra_column_12": "float",
					"extra_column_18": "float",
				},
				"table_1": {
					"column_1":        "string",
					"column_2":        "int",
					"extra_column_3":  "float",
					"extra_column_9":  "float",
					"extra_column_15": "float",
				},
			},
		},
		{
			name: "Nil EventPayload",
			setupJobs: func() []*jobsdb.JobT {
				jobs := make([]*jobsdb.JobT, 2)

				// Valid job
				metadata1 := map[string]any{
					"table": "table_1",
					"columns": map[string]string{
						"column_1": "string",
					},
				}
				eventPayload1 := map[string]any{
					"metadata": metadata1,
				}
				payload1, _ := jsonrs.Marshal(eventPayload1)
				jobs[0] = &jobsdb.JobT{
					JobID:        1,
					EventPayload: payload1,
				}

				// Job with nil EventPayload
				jobs[1] = &jobsdb.JobT{
					JobID:        2,
					EventPayload: nil,
				}

				return jobs
			},
			expected: map[string]map[string]string{
				"table_1": {
					"column_1": "string",
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			brt := &Handle{
				schemaGenerationWorkers: config.GetReloadableIntVar(4, 1, "BatchRouter.processingWorkers"),
			}

			jobs := tc.setupJobs()
			batchJobs := &BatchedJobs{Jobs: jobs}

			// Test the current implementation in handle.go
			result := brt.generateSchemaMap(batchJobs)

			// Verify results against expected
			require.Equal(t, tc.expected, result, "generateSchemaMap failed for case: %s", tc.name)
		})
	}
}

type testCase struct {
	name               string
	jobs               []*jobsdb.JobT
	expectedTableBytes map[string]int64
	expectedTotalBytes int
	isWarehouse        bool
}

func TestBytesPerTable(t *testing.T) {
	newHandle := func(isWarehouse bool) *Handle {
		mockCtrl := gomock.NewController(t)
		mockFileManager := mock_filemanager.NewMockFileManager(mockCtrl)
		mockFileManagerFactory := func(settings *filemanager.Settings) (filemanager.FileManager, error) { return mockFileManager, nil }
		mockFileManager.EXPECT().Prefix().Return("mockPrefix")
		mockFileObjects := []*filemanager.FileInfo{}
		mockFileManager.EXPECT().ListFilesWithPrefix(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(filemanager.MockListSession(mockFileObjects, nil))
		mockFileManager.EXPECT().Upload(gomock.Any(), gomock.Any(), gomock.Any()).Return(filemanager.UploadedFile{Location: "local", ObjectName: "file"}, nil)
		jobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
		if !isWarehouse {
			jobsDB.EXPECT().JournalMarkStart(gomock.Any(), gomock.Any()).Times(1).Return(int64(1), nil)
		}
		return &Handle{
			logger:             logger.NewLogger().Child("batchrouter"),
			fileManagerFactory: mockFileManagerFactory,
			datePrefixOverride: config.GetReloadableStringVar("", "BatchRouter.datePrefixOverride"),
			customDatePrefix:   config.GetReloadableStringVar("", "BatchRouter.customDatePrefix"),
			dateFormatProvider: &storageDateFormatProvider{dateFormatsCache: make(map[string]string)},
			conf:               config.New(),
			now:                timeutil.Now,
			jobsDB:             jobsDB,
		}
	}

	tests := []testCase{
		{
			name: "single table warehouse upload",
			jobs: []*jobsdb.JobT{
				{
					EventPayload: []byte(`{
						"metadata": {
							"table": "users",
						},
					}`),
				},
				{
					EventPayload: []byte(`{
						"metadata": {
							"table": "users",
						},
					}`),
				},
			},
			expectedTableBytes: map[string]int64{
				"users": 126,
			},
			expectedTotalBytes: 126,
			isWarehouse:        true,
		},
		{
			name: "multiple tables warehouse upload",
			jobs: []*jobsdb.JobT{
				{
					EventPayload: []byte(`{
						"metadata": {
							"table": "users1",
						},
					}`),
				},
				{
					EventPayload: []byte(`{
						"metadata": {
							"table": "users2",
						},
					}`),
				},
				{
					EventPayload: []byte(`{
						"metadata": {
							"table": "users1",
						},
					}`),
				},
				{
					EventPayload: []byte(`{
						"metadata": {
							"table": "users3",
						},
					}`),
				},
				{
					EventPayload: []byte(`{}`),
				},
			},
			expectedTableBytes: map[string]int64{
				"users1": 128,
				"users2": 64,
				"users3": 64,
				"":       3,
			},
			expectedTotalBytes: 259,
			isWarehouse:        true,
		},
		{
			name: "non-warehouse upload",
			jobs: []*jobsdb.JobT{
				{
					EventPayload: []byte(`{
						"metadata": {
							"table": "users",
						},
					}`),
				},
			},
			expectedTotalBytes: 63,
			isWarehouse:        false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			batchedJobs := &BatchedJobs{
				Jobs: tc.jobs,
				Connection: &Connection{
					Source: backendconfig.SourceT{
						ID: "test-source",
					},
					Destination: backendconfig.DestinationT{
						ID: "test-destination",
					},
				},
			}
			handle := newHandle(tc.isWarehouse)
			result := handle.upload("S3", batchedJobs, tc.isWarehouse)

			// Verify results
			require.Equal(t, tc.expectedTotalBytes, result.TotalBytes, "total bytes mismatch")
			if tc.isWarehouse {
				require.Equal(t, tc.expectedTableBytes, result.BytesPerTable, "bytes per table mismatch")
			} else {
				require.Len(t, result.BytesPerTable, 0)
			}
		})
	}
}

func TestUploadDatePrefixOverridePrecedence(t *testing.T) {
	now := time.Date(2021, 6, 28, 21, 1, 30, 0, time.UTC)

	testCases := []struct {
		name               string
		workspaceID        string
		destinationID      string
		configure          func()
		expectedDatePrefix string
		expectLookup       bool
	}{
		{
			name:          "destination scoped override has highest precedence",
			workspaceID:   "workspace-1",
			destinationID: "destination-1",
			configure: func() {
				config.Set("BatchRouter.datePrefixOverride", "MM-DD-YYYY")
				config.Set("BatchRouter.datePrefixOverride.workspace-1", "MM-DD-YYYY")
				config.Set("BatchRouter.datePrefixOverride.workspace-1.destination-1", "YYYY-MM-DD")
			},
			expectedDatePrefix: "2021-06-28",
		},
		{
			name:          "workspace scoped override takes precedence over global",
			workspaceID:   "workspace-2",
			destinationID: "destination-2",
			configure: func() {
				config.Set("BatchRouter.datePrefixOverride", "MM-DD-YYYY")
				config.Set("BatchRouter.datePrefixOverride.workspace-2", "YYYY-MM-DD")
			},
			expectedDatePrefix: "2021-06-28",
		},
		{
			name:          "global override is used when scoped keys are absent",
			workspaceID:   "workspace-3",
			destinationID: "destination-3",
			configure: func() {
				config.Set("BatchRouter.datePrefixOverride", "MM-DD-YYYY")
			},
			expectedDatePrefix: "06-28-2021",
		},
		{
			name:               "provider format fallback is used when no override is configured",
			workspaceID:        "workspace-4",
			destinationID:      "destination-4",
			configure:          func() {},
			expectedDatePrefix: "06-28-2021",
			expectLookup:       true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config.Reset()
			t.Cleanup(config.Reset)
			tc.configure()

			mockCtrl := gomock.NewController(t)
			mockFileManager := mock_filemanager.NewMockFileManager(mockCtrl)
			jobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)

			var capturedKeyPrefixes []string
			mockFileManager.EXPECT().Upload(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, _ *os.File, keyPrefixes ...string) (filemanager.UploadedFile, error) {
					capturedKeyPrefixes = append([]string{}, keyPrefixes...)
					return filemanager.UploadedFile{
						Location:   "local",
						ObjectName: strings.Join(append(keyPrefixes, "file"), "/"),
					}, nil
				},
			)

			if tc.expectLookup {
				mockFileManager.EXPECT().Prefix().Return("mockPrefix").Times(1)
				mockFileManager.EXPECT().ListFilesWithPrefix(gomock.Any(), "", "mockPrefix/rudder-logs/source-1", int64(5)).
					Return(filemanager.MockListSession([]*filemanager.FileInfo{
						{Key: "mockPrefix/rudder-logs/source-1/01-02-2006/file"},
					}, nil)).
					Times(1)
			}

			jobsDB.EXPECT().JournalMarkStart(gomock.Any(), gomock.Any()).Times(1).Return(int64(1), nil)

			brt := &Handle{
				logger: logger.NewLogger().Child("batchrouter"),
				fileManagerFactory: func(_ *filemanager.Settings) (filemanager.FileManager, error) {
					return mockFileManager, nil
				},
				datePrefixOverride: config.GetReloadableStringVar("", "BatchRouter.datePrefixOverride"),
				customDatePrefix:   config.GetReloadableStringVar("", "BatchRouter.customDatePrefix"),
				dateFormatProvider: &storageDateFormatProvider{dateFormatsCache: make(map[string]string)},
				conf:               config.Default,
				now: func() time.Time {
					return now
				},
				jobsDB: jobsDB,
			}

			result := brt.upload("S3", &BatchedJobs{
				Jobs: []*jobsdb.JobT{
					{
						EventPayload: []byte(`{"receivedAt": "2019-10-12T07:20:50.52Z"}`),
					},
				},
				Connection: &Connection{
					Source: backendconfig.SourceT{
						ID: "source-1",
					},
					Destination: backendconfig.DestinationT{
						ID:          tc.destinationID,
						WorkspaceID: tc.workspaceID,
					},
				},
			}, false)

			require.NoError(t, result.Error)
			require.Equal(t, tc.expectedDatePrefix, capturedKeyPrefixes[2])
		})
	}
}

func TestCrashRecoverRefusedConfig(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	jobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)

	payload, err := jsonrs.Marshal(ObjectStorageDefinition{
		Config:        map[string]any{"bucketName": "b", "endPoint": "http://localhost:9000"},
		Provider:      "S3",
		DestinationID: "dest",
	})
	require.NoError(t, err)
	jobsDB.EXPECT().GetJournalEntries(jobsdb.RawDataDestUploadOperation).
		Return([]jobsdb.JournalEntryT{{OpID: 1, OpPayload: payload}})

	conf := config.New()
	conf.Set("FileManager.S3.testConfigMode", "block")
	brt := &Handle{
		logger:   logger.NewLogger().Child("batchrouter"),
		destType: "S3",
		conf:     conf,
		jobsDB:   jobsDB,
		fileManagerFactory: func(_ *filemanager.Settings) (filemanager.FileManager, error) {
			return nil, fmt.Errorf("file manager must not be created for a refused config")
		},
	}

	// No JournalDeleteEntry call is expected: the entry is kept for a later recovery.
	brt.crashRecover()
}

func TestUploadBlockPrivateIPs(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)

	// uploadAndUpdate uploads one job to the loopback server and returns the status written for it.
	uploadAndUpdate := func(t *testing.T) *jobsdb.JobStatusT {
		t.Helper()
		requests.Store(0)

		mockCtrl := gomock.NewController(t)
		jobsDB := mocksJobsDB.NewMockJobsDB(mockCtrl)
		jobsDB.EXPECT().JournalMarkStart(gomock.Any(), gomock.Any()).Return(int64(1), nil)
		jobsDB.EXPECT().WithUpdateSafeTx(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, fn func(tx jobsdb.UpdateSafeTx) error) error {
				return fn(jobsdb.EmptyUpdateSafeTx())
			})
		var statuses []*jobsdb.JobStatusT
		jobsDB.EXPECT().UpdateJobStatusInTx(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ jobsdb.UpdateSafeTx, s []*jobsdb.JobStatusT) error {
				statuses = s
				return nil
			})

		conf := config.New()
		brt := &Handle{
			logger:               logger.NewLogger().Child("batchrouter"),
			destType:             "MINIO",
			conf:                 conf,
			jobsDB:               jobsDB,
			rsourcesService:      rsources.NewNoOpService(),
			fileManagerFactory:   filemanager.New,
			datePrefixOverride:   conf.GetReloadableStringVar("", "BatchRouter.datePrefixOverride"),
			customDatePrefix:     conf.GetReloadableStringVar("", "BatchRouter.customDatePrefix"),
			dateFormatProvider:   &storageDateFormatProvider{dateFormatsCache: make(map[string]string)},
			now:                  time.Now,
			jobsDBCommandTimeout: conf.GetReloadableDurationVar(600, time.Second, "JobsDB.BatchRouter.CommandRequestTimeout"),
			jobdDBMaxRetries:     conf.GetReloadableIntVar(2, 1, "JobsDB.BatchRouter.MaxRetries"),
			maxFailedCountForJob: conf.GetReloadableIntVar(128, 1, "BatchRouter.maxFailedCountForJob"),
			retryTimeWindow:      conf.GetReloadableDurationVar(180, time.Minute, "BatchRouter.retryTimeWindow"),
			Diagnostics:          noopDiagnostics{},
		}

		batchJobs := &BatchedJobs{
			Jobs: []*jobsdb.JobT{{
				JobID:        1,
				EventPayload: []byte(`{"receivedAt": "2019-10-12T07:20:50.52Z"}`),
				Parameters:   []byte(`{}`),
			}},
			Connection: &Connection{
				Source: backendconfig.SourceT{ID: "source-1"},
				Destination: backendconfig.DestinationT{
					ID: "dest-1",
					Config: map[string]any{
						"bucketName":      "bucket",
						"endPoint":        strings.TrimPrefix(srv.URL, "http://"),
						"accessKeyID":     "key",
						"secretAccessKey": "secret",
						"useSSL":          false,
					},
					DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "MINIO"},
				},
			},
		}

		result := brt.upload("MINIO", batchJobs, false)
		require.Error(t, result.Error)
		brt.updateJobStatus(batchJobs, false, result.Error, false)
		require.Len(t, statuses, 1)
		return statuses[0]
	}

	t.Run("loopback endpoint aborts the jobs when blocked", func(t *testing.T) {
		t.Setenv("RSERVER_FILE_MANAGER_MINIO_BLOCK_PRIVATE_IPS", "true")

		status := uploadAndUpdate(t)
		require.Equal(t, jobsdb.Aborted.State, status.JobState)
		var resp struct {
			Reason string `json:"reason"`
		}
		require.NoError(t, jsonrs.Unmarshal(status.ErrorResponse, &resp), "error response must be valid JSON: %s", status.ErrorResponse)
		require.Contains(t, resp.Reason, privateip.ErrDenied.Error())
		require.Zero(t, requests.Load())
	})

	t.Run("loopback endpoint is reached and retried when not blocked", func(t *testing.T) {
		status := uploadAndUpdate(t)
		require.Equal(t, jobsdb.Failed.State, status.JobState)
		require.NotContains(t, string(status.ErrorResponse), privateip.ErrDenied.Error())
		require.Positive(t, requests.Load())
	})
}

// noopDiagnostics stands in for diagnostics.Diagnostics, which updateJobStatus uses for failed jobs once any
// test in the package has enabled diagnostics.
type noopDiagnostics struct{}

func (noopDiagnostics) Track(string, map[string]any) {}
func (noopDiagnostics) DisableMetrics(bool)          {}
func (noopDiagnostics) Identify(map[string]any)      {}
