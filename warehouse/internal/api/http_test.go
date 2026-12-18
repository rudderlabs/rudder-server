package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/warehouse/internal/api"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/multitenant"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

type memRepo struct {
	files []model.StagingFileWithSchema
	err   error
}

func (m *memRepo) Insert(_ context.Context, stagingFile *model.StagingFileWithSchema) (int64, error) {
	if m.err != nil {
		return 0, m.err
	}

	m.files = append(m.files, *stagingFile)
	return int64(len(m.files)), nil
}

func loadFile(t *testing.T, path string) string {
	t.Helper()

	b, err := os.ReadFile(path)
	require.NoError(t, err)

	return string(b)
}

type mockStagingFileSchemaSnapshotGetter struct {
	getFunc func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error)
}

func (m *mockStagingFileSchemaSnapshotGetter) GetOrCreate(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
	return m.getFunc(ctx, sourceID, destinationID, workspaceID, schemaBytes)
}

type fakeConnections struct {
	notReady    bool
	connections map[string]map[string]model.Warehouse // destID -> sourceID -> warehouse
}

func (f *fakeConnections) IsInitialized() bool { return !f.notReady }

func (f *fakeConnections) ConnectionSourcesMap(destID string) (map[string]model.Warehouse, bool) {
	m, ok := f.connections[destID]
	return m, ok
}

// newFakeConnections configures one connection to the fixture destination.
func newFakeConnections(workspaceID, sourceID string) *fakeConnections {
	return &fakeConnections{connections: map[string]map[string]model.Warehouse{
		"27CHciD6leAhurSyFAeN4dp14qZ": {sourceID: {WorkspaceID: workspaceID}},
	}}
}

func filterPayload(text, match string) string {
	var output strings.Builder
	for line := range strings.SplitSeq(text, "\n") {
		if !strings.Contains(line, match) {
			output.WriteString(line + "\n")
		}
	}
	return output.String()
}

func TestAPI_Process(t *testing.T) {
	body := loadFile(t, "./testdata/process_request.json")

	expectedSnapshot := &model.StagingFileSchemaSnapshot{
		ID:            uuid.New(),
		Schema:        json.RawMessage("{\"product_track\":{\"context_destination_id\":\"string\",\"context_destination_type\":\"string\",\"context_ip\":\"string\",\"context_library_name\":\"string\",\"context_passed_ip\":\"string\",\"context_request_ip\":\"string\",\"context_source_id\":\"string\",\"context_source_type\":\"string\",\"event\":\"string\",\"event_text\":\"string\",\"id\":\"string\",\"original_timestamp\":\"datetime\",\"product_id\":\"string\",\"rating\":\"int\",\"received_at\":\"datetime\",\"revenue\":\"float\",\"review_body\":\"string\",\"review_id\":\"string\",\"sent_at\":\"datetime\",\"timestamp\":\"datetime\",\"user_id\":\"string\",\"uuid_ts\":\"datetime\"},\"tracks\":{\"context_destination_id\":\"string\",\"context_destination_type\":\"string\",\"context_ip\":\"string\",\"context_library_name\":\"string\",\"context_passed_ip\":\"string\",\"context_request_ip\":\"string\",\"context_source_id\":\"string\",\"context_source_type\":\"string\",\"event\":\"string\",\"event_text\":\"string\",\"id\":\"string\",\"original_timestamp\":\"datetime\",\"received_at\":\"datetime\",\"sent_at\":\"datetime\",\"timestamp\":\"datetime\",\"user_id\":\"string\",\"uuid_ts\":\"datetime\"}}"),
		SourceID:      "279L3gEKqwruBoKGsXZtSVX7vIy",
		DestinationID: "27CHciD6leAhurSyFAeN4dp14qZ",
		WorkspaceID:   "279L3V7FSpx43LaNJ0nIs9KRaNC",
		CreatedAt:     time.Now().Add(-time.Hour),
	}
	expectedStagingFile := model.StagingFileWithSchema{
		ID:                    0,
		WorkspaceID:           "279L3V7FSpx43LaNJ0nIs9KRaNC",
		Location:              "rudder-warehouse-staging-logs/279L3gEKqwruBoKGsXZtSVX7vIy/2022-11-08/1667913810.279L3gEKqwruBoKGsXZtSVX7vIy.7a6e7785-7a75-4345-8d3c-d7a1ce49a43f.json.gz",
		SourceID:              "279L3gEKqwruBoKGsXZtSVX7vIy",
		DestinationID:         "27CHciD6leAhurSyFAeN4dp14qZ",
		Status:                "",
		Error:                 nil,
		FirstEventAt:          time.Date(2022, time.November, 8, 13, 23, 7, 0, time.UTC),
		LastEventAt:           time.Date(2022, time.November, 8, 13, 23, 7, 0, time.UTC),
		UseRudderStorage:      false,
		DestinationRevisionID: "2H1cLBvL3v0prRBNzpe8D34XTzU",
		TotalEvents:           2,
		TotalBytes:            2000,
		BytesPerTable:         map[string]int64{"product_track": 1000, "tracks": 1000},
		SourceTaskRunID:       "<source-task-run-id>",
		SourceJobID:           "<source-job-id>",
		SourceJobRunID:        "<source-job-run-id>",
		TimeWindow:            time.Date(1, 1, 1, 0, 40, 0, 0, time.UTC),
		CreatedAt:             time.Time{},
		UpdatedAt:             time.Time{},
		ServerInstanceID:      "test-instance-id-v0",
		Schema:                json.RawMessage("{\"product_track\":{\"context_destination_id\":\"string\",\"context_destination_type\":\"string\",\"context_ip\":\"string\",\"context_library_name\":\"string\",\"context_passed_ip\":\"string\",\"context_request_ip\":\"string\",\"context_source_id\":\"string\",\"context_source_type\":\"string\",\"event\":\"string\",\"event_text\":\"string\",\"id\":\"string\",\"original_timestamp\":\"datetime\",\"product_id\":\"string\",\"rating\":\"int\",\"received_at\":\"datetime\",\"revenue\":\"float\",\"review_body\":\"string\",\"review_id\":\"string\",\"sent_at\":\"datetime\",\"timestamp\":\"datetime\",\"user_id\":\"string\",\"uuid_ts\":\"datetime\"},\"tracks\":{\"context_destination_id\":\"string\",\"context_destination_type\":\"string\",\"context_ip\":\"string\",\"context_library_name\":\"string\",\"context_passed_ip\":\"string\",\"context_request_ip\":\"string\",\"context_source_id\":\"string\",\"context_source_type\":\"string\",\"event\":\"string\",\"event_text\":\"string\",\"id\":\"string\",\"original_timestamp\":\"datetime\",\"received_at\":\"datetime\",\"sent_at\":\"datetime\",\"timestamp\":\"datetime\",\"user_id\":\"string\",\"uuid_ts\":\"datetime\"}}"),
		SnapshotID:            expectedSnapshot.ID,
		SnapshotPatch:         json.RawMessage("[]"),
	}

	testcases := []struct {
		name                 string
		reqBody              string
		degradedWorkspaceIDs []string
		storeErr             error
		connections          *fakeConnections
		authToken            string
		enforceAuth          bool
		reqAuthHeader        string

		storage []model.StagingFileWithSchema

		expectedRespBody    string
		expectedRespCode    int
		expectedSchemaSize  int
		expectedTotalEvents int
	}{
		{
			name:    "normal process request",
			reqBody: body,

			storage: []model.StagingFileWithSchema{expectedStagingFile},

			expectedRespCode:    http.StatusOK,
			expectedSchemaSize:  1003,
			expectedTotalEvents: 2,
		},
		{
			name:     "process request storage error",
			reqBody:  body,
			storeErr: fmt.Errorf("internal warehouse error"),

			expectedRespCode: http.StatusInternalServerError,
			expectedRespBody: "can't insert staging file\n",
		},
		{
			name:                 "process degraded workspace",
			reqBody:              body,
			degradedWorkspaceIDs: []string{"279L3V7FSpx43LaNJ0nIs9KRaNC"},

			expectedRespCode: http.StatusServiceUnavailable,
			expectedRespBody: "workspace is degraded\n",
		},
		{
			name: "invalid request body missing",

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid JSON in request body\n",
		},
		{
			name:    "invalid request workspace id missing",
			reqBody: filterPayload(body, "279L3V7FSpx43LaNJ0nIs9KRaNC"),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid payload: workspaceId is required\n",
		},
		{
			name:    "invalid request location missing",
			reqBody: filterPayload(body, "rudder-warehouse-staging-logs"),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid payload: location is required\n",
		},
		{
			name:    "invalid request source id missing",
			reqBody: filterPayload(body, "\"279L3gEKqwruBoKGsXZtSVX7vIy\""),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid payload: batchDestination.source.id is required\n",
		},
		{
			name:    "invalid request destination id missing",
			reqBody: filterPayload(body, "\"27CHciD6leAhurSyFAeN4dp14qZ\""),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid payload: batchDestination.destination.id is required\n",
		},
		{
			name:    "invalid request schema missing",
			reqBody: loadFile(t, "./testdata/process_request_missing_schema.json"),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid payload: schema is required\n",
		},
		{
			name:          "authorized request with the configured token",
			reqBody:       body,
			authToken:     "secret",
			reqAuthHeader: "Bearer secret",

			storage: []model.StagingFileWithSchema{expectedStagingFile},

			expectedRespCode:    http.StatusOK,
			expectedSchemaSize:  1003,
			expectedTotalEvents: 2,
		},
		{
			name:        "request without a token when one is configured",
			reqBody:     body,
			authToken:   "secret",
			enforceAuth: true,

			expectedRespCode: http.StatusUnauthorized,
			expectedRespBody: "unauthorized\n",
		},
		{
			name:          "request with a wrong token",
			reqBody:       body,
			authToken:     "secret",
			enforceAuth:   true,
			reqAuthHeader: "Bearer other",

			expectedRespCode: http.StatusUnauthorized,
			expectedRespBody: "unauthorized\n",
		},
		{
			name:      "request without a token is accepted while not enforced",
			reqBody:   body,
			authToken: "secret",

			storage: []model.StagingFileWithSchema{expectedStagingFile},

			expectedRespCode:    http.StatusOK,
			expectedSchemaSize:  1003,
			expectedTotalEvents: 2,
		},
		{
			name:          "request with a wrong token is accepted while not enforced",
			reqBody:       body,
			authToken:     "secret",
			reqAuthHeader: "Bearer other",

			storage: []model.StagingFileWithSchema{expectedStagingFile},

			expectedRespCode:    http.StatusOK,
			expectedSchemaSize:  1003,
			expectedTotalEvents: 2,
		},
		{
			name:        "connection is not configured",
			reqBody:     body,
			connections: newFakeConnections("279L3V7FSpx43LaNJ0nIs9KRaNC", "otherSource"),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "unknown warehouse connection\n",
		},
		{
			name:        "connection belongs to another workspace",
			reqBody:     body,
			connections: newFakeConnections("otherWorkspace", "279L3gEKqwruBoKGsXZtSVX7vIy"),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "workspace does not own the connection\n",
		},
		{
			name:        "backend config not loaded yet",
			reqBody:     body,
			connections: &fakeConnections{notReady: true},

			expectedRespCode: http.StatusServiceUnavailable,
			expectedRespBody: "backend config not ready\n",
		},
		{
			name:    "location with a parent directory segment",
			reqBody: strings.Replace(body, "rudder-warehouse-staging-logs/", "rudder-warehouse-staging-logs/../../", 1),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid payload: location must be a relative object key\n",
		},
		{
			name:    "absolute location",
			reqBody: strings.Replace(body, "rudder-warehouse-staging-logs/", "/rudder-warehouse-staging-logs/", 1),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid payload: location must be a relative object key\n",
		},
		{
			name:    "location with a backslash",
			reqBody: strings.Replace(body, "rudder-warehouse-staging-logs/", `rudder-warehouse-staging-logs\\`, 1),

			expectedRespCode: http.StatusBadRequest,
			expectedRespBody: "invalid payload: location must be a relative object key\n",
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			r := &memRepo{
				err: tc.storeErr,
			}

			c := config.New()
			c.Set("Warehouse.degradedWorkspaceIDs", tc.degradedWorkspaceIDs)

			m := multitenant.New(c, backendconfig.DefaultBackendConfig)

			statsStore, err := memstats.New()
			require.NoError(t, err)

			connections := tc.connections
			if connections == nil {
				connections = newFakeConnections("279L3V7FSpx43LaNJ0nIs9KRaNC", "279L3gEKqwruBoKGsXZtSVX7vIy")
			}
			wAPI := api.WarehouseAPI{
				Repo:        r,
				Logger:      logger.NOP,
				Stats:       statsStore,
				Multitenant: m,
				Connections: connections,
				AuthToken:   tc.authToken,
				EnforceAuth: config.SingleValueLoader(tc.enforceAuth),
				SchemaSnapshotHandler: &api.StagingFileSchemaSnapshotHandler{
					Snapshots: &mockStagingFileSchemaSnapshotGetter{
						getFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
							return expectedSnapshot, nil
						},
					},
					PatchGen: whutils.GenerateJSONPatch,
				},
			}

			req, err := http.NewRequest(http.MethodPost, "https://localhost:8080/v1/process", bytes.NewBuffer([]byte(tc.reqBody)))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			if tc.reqAuthHeader != "" {
				req.Header.Set("Authorization", tc.reqAuthHeader)
			}
			resp := httptest.NewRecorder()

			h := wAPI.Handler()
			h.ServeHTTP(resp, req)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			t.Log(string(body))

			require.Equal(t, tc.expectedRespCode, resp.Code)
			require.Equal(t, tc.expectedRespBody, string(body))
			require.Equal(t, tc.storage, r.files)
			if tc.expectedRespCode == http.StatusOK {
				require.EqualValues(t, tc.expectedSchemaSize, statsStore.Get("warehouse_staged_schema_size", stats.Tags{
					"module":        "warehouse",
					"workspaceId":   "279L3V7FSpx43LaNJ0nIs9KRaNC",
					"sourceId":      "279L3gEKqwruBoKGsXZtSVX7vIy",
					"destinationId": "27CHciD6leAhurSyFAeN4dp14qZ",
					"warehouseID":   "__VX7vIy_dp14qZ",
				}).LastValue())
				require.EqualValues(t, tc.expectedTotalEvents, statsStore.Get("rows_staged", stats.Tags{
					"module":        "warehouse",
					"workspaceId":   "279L3V7FSpx43LaNJ0nIs9KRaNC",
					"sourceId":      "279L3gEKqwruBoKGsXZtSVX7vIy",
					"destinationId": "27CHciD6leAhurSyFAeN4dp14qZ",
					"warehouseID":   "__VX7vIy_dp14qZ",
				}).LastValue())
			}
		})
	}
}

func TestRequireToken(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	serve := func(h http.Handler, authHeader string) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/process", nil)
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		resp := httptest.NewRecorder()
		h.ServeHTTP(resp, req)
		return resp.Code
	}

	t.Run("no token configured and not enforced lets every request through", func(t *testing.T) {
		h := api.RequireToken("", config.SingleValueLoader(false), logger.NOP)(ok)
		require.Equal(t, http.StatusOK, serve(h, ""))
	})

	t.Run("no token configured but enforced rejects every request", func(t *testing.T) {
		h := api.RequireToken("", config.SingleValueLoader(true), logger.NOP)(ok)
		for _, authHeader := range []string{"", "Bearer ", "Bearer other"} {
			require.Equal(t, http.StatusUnauthorized, serve(h, authHeader))
		}
	})

	t.Run("no token configured rejects once enforcement is switched on at runtime", func(t *testing.T) {
		c := config.New()
		h := api.RequireToken("", c.GetReloadableBoolVar(false, "Warehouse.apiTokenEnforce"), logger.NOP)(ok)

		require.Equal(t, http.StatusOK, serve(h, ""))
		c.Set("Warehouse.apiTokenEnforce", true)
		require.Equal(t, http.StatusUnauthorized, serve(h, ""))
		require.Equal(t, http.StatusUnauthorized, serve(h, "Bearer "))
	})

	t.Run("enforcement follows the reloadable setting", func(t *testing.T) {
		c := config.New()
		enforce := c.GetReloadableBoolVar(false, "Warehouse.apiTokenEnforce")
		h := api.RequireToken("secret", enforce, logger.NOP)(ok)

		require.Equal(t, http.StatusOK, serve(h, ""))
		c.Set("Warehouse.apiTokenEnforce", true)
		require.Equal(t, http.StatusUnauthorized, serve(h, ""))
		require.Equal(t, http.StatusOK, serve(h, "Bearer secret"))
		c.Set("Warehouse.apiTokenEnforce", false)
		require.Equal(t, http.StatusOK, serve(h, "Bearer other"))
	})
}

func TestAPI_Process_WithSchemaPatch(t *testing.T) {
	body := loadFile(t, "./testdata/process_request.json")
	processRequestSchema := json.RawMessage(`{"product_track":{"context_destination_id":"string","context_destination_type":"string","context_ip":"string","context_library_name":"string","context_passed_ip":"string","context_request_ip":"string","context_source_id":"string","context_source_type":"string","event":"string","event_text":"string","id":"string","original_timestamp":"datetime","product_id":"string","rating":"int","received_at":"datetime","revenue":"float","review_body":"string","review_id":"string","sent_at":"datetime","timestamp":"datetime","user_id":"string","uuid_ts":"datetime"},"tracks":{"context_destination_id":"string","context_destination_type":"string","context_ip":"string","context_library_name":"string","context_passed_ip":"string","context_request_ip":"string","context_source_id":"string","context_source_type":"string","event":"string","event_text":"string","id":"string","original_timestamp":"datetime","received_at":"datetime","sent_at":"datetime","timestamp":"datetime","user_id":"string","uuid_ts":"datetime"}}`)

	createSnapshot := func(schema json.RawMessage) *model.StagingFileSchemaSnapshot {
		return &model.StagingFileSchemaSnapshot{
			ID:            uuid.New(),
			Schema:        schema,
			SourceID:      "279L3gEKqwruBoKGsXZtSVX7vIy",
			DestinationID: "27CHciD6leAhurSyFAeN4dp14qZ",
			WorkspaceID:   "279L3V7FSpx43LaNJ0nIs9KRaNC",
			CreatedAt:     time.Now().Add(-time.Hour),
		}
	}

	mutateSchema := func(t *testing.T, baseSchema json.RawMessage, ops ...func([]byte) ([]byte, error)) json.RawMessage {
		t.Helper()
		b := []byte(baseSchema)
		for _, op := range ops {
			var err error
			b, err = op(b)
			require.NoError(t, err)
		}
		return json.RawMessage(b)
	}

	snapshot := createSnapshot(json.RawMessage("{\"product_track\":{\"id\":\"string\"},\"tracks\":{\"id\":\"string\"}}"))
	emptyPathSnapshot := createSnapshot(processRequestSchema)
	newColumnPatchSnapshot := createSnapshot(mutateSchema(t, processRequestSchema, func(b []byte) ([]byte, error) {
		return sjson.DeleteBytes(b, "product_track.event_text")
	}))
	newTablePatchSnapshot := createSnapshot(mutateSchema(t, processRequestSchema, func(b []byte) ([]byte, error) {
		return sjson.DeleteBytes(b, "tracks")
	}))
	modifiedColumnPatchSnapshot := createSnapshot(mutateSchema(t, processRequestSchema, func(b []byte) ([]byte, error) {
		return sjson.SetBytes(b, "product_track.event_text", "int")
	}))
	removedColumnPatchSnapshot := createSnapshot(mutateSchema(t, processRequestSchema, func(b []byte) ([]byte, error) {
		return sjson.SetBytes(b, "product_track.new_col", "string")
	}))
	removedTablePatchSnapshot := createSnapshot(mutateSchema(t, processRequestSchema, func(b []byte) ([]byte, error) {
		return sjson.SetBytes(b, "new_table.id", "string")
	}))
	multipleChangesPatchSnapshot := createSnapshot(mutateSchema(t, processRequestSchema,
		func(b []byte) ([]byte, error) { return sjson.SetBytes(b, "product_track.event_text", "int") },
		func(b []byte) ([]byte, error) { return sjson.SetBytes(b, "product_track.new_col", "string") },
		func(b []byte) ([]byte, error) { return sjson.SetBytes(b, "new_table.id", "string") },
	))

	testcases := []struct {
		name            string
		getSnapshotFunc func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error)
		patchGenerator  func(original, modified json.RawMessage) (json.RawMessage, error)

		expectedRespCode      int
		expectedRespBody      string
		expectedSnapshotPatch json.RawMessage
		expectedSnapshotID    uuid.UUID
	}{
		{
			name: "success with snapshot and patch",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return snapshot, nil
			},
			patchGenerator:        whutils.GenerateJSONPatch,
			expectedRespCode:      http.StatusOK,
			expectedSnapshotPatch: json.RawMessage(`[{"op":"add","path":"/product_track/event_text","value":"string"},{"op":"add","path":"/product_track/review_id","value":"string"},{"op":"add","path":"/product_track/sent_at","value":"datetime"},{"op":"add","path":"/product_track/timestamp","value":"datetime"},{"op":"add","path":"/product_track/user_id","value":"string"},{"op":"add","path":"/product_track/context_destination_type","value":"string"},{"op":"add","path":"/product_track/context_source_type","value":"string"},{"op":"add","path":"/product_track/original_timestamp","value":"datetime"},{"op":"add","path":"/product_track/received_at","value":"datetime"},{"op":"add","path":"/product_track/revenue","value":"float"},{"op":"add","path":"/product_track/review_body","value":"string"},{"op":"add","path":"/product_track/uuid_ts","value":"datetime"},{"op":"add","path":"/product_track/context_destination_id","value":"string"},{"op":"add","path":"/product_track/context_library_name","value":"string"},{"op":"add","path":"/product_track/product_id","value":"string"},{"op":"add","path":"/product_track/rating","value":"int"},{"op":"add","path":"/product_track/context_ip","value":"string"},{"op":"add","path":"/product_track/context_passed_ip","value":"string"},{"op":"add","path":"/product_track/context_request_ip","value":"string"},{"op":"add","path":"/product_track/context_source_id","value":"string"},{"op":"add","path":"/product_track/event","value":"string"},{"op":"add","path":"/tracks/timestamp","value":"datetime"},{"op":"add","path":"/tracks/context_source_id","value":"string"},{"op":"add","path":"/tracks/received_at","value":"datetime"},{"op":"add","path":"/tracks/user_id","value":"string"},{"op":"add","path":"/tracks/uuid_ts","value":"datetime"},{"op":"add","path":"/tracks/context_request_ip","value":"string"},{"op":"add","path":"/tracks/event_text","value":"string"},{"op":"add","path":"/tracks/context_destination_type","value":"string"},{"op":"add","path":"/tracks/context_source_type","value":"string"},{"op":"add","path":"/tracks/event","value":"string"},{"op":"add","path":"/tracks/context_destination_id","value":"string"},{"op":"add","path":"/tracks/context_ip","value":"string"},{"op":"add","path":"/tracks/context_library_name","value":"string"},{"op":"add","path":"/tracks/context_passed_ip","value":"string"},{"op":"add","path":"/tracks/original_timestamp","value":"datetime"},{"op":"add","path":"/tracks/sent_at","value":"datetime"}]`),
			expectedSnapshotID:    snapshot.ID,
		},
		{
			name: "error on snapshot retrieval",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return nil, fmt.Errorf("db error")
			},
			expectedRespCode: http.StatusInternalServerError,
			expectedRespBody: "Unable to process schema snapshot: get schema snapshot: db error\n",
		},
		{
			name: "error on patch generation",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return snapshot, nil
			},
			patchGenerator: func(original, modified json.RawMessage) (json.RawMessage, error) {
				return nil, fmt.Errorf("patch error")
			},
			expectedRespCode: http.StatusInternalServerError,
			expectedRespBody: "Unable to process schema snapshot: generate schema patch: patch error\n",
		},
		{
			name: "empty patch (should succeed)",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return emptyPathSnapshot, nil
			},
			patchGenerator:        whutils.GenerateJSONPatch,
			expectedRespCode:      http.StatusOK,
			expectedSnapshotPatch: json.RawMessage(`[]`),
			expectedSnapshotID:    emptyPathSnapshot.ID,
		},
		{
			name: "new column added to existing table",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return newColumnPatchSnapshot, nil
			},
			patchGenerator:        whutils.GenerateJSONPatch,
			expectedRespCode:      http.StatusOK,
			expectedSnapshotPatch: json.RawMessage(`[{"op":"add","path":"/product_track/event_text","value":"string"}]`),
			expectedSnapshotID:    newColumnPatchSnapshot.ID,
		},
		{
			name: "new table added",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return newTablePatchSnapshot, nil
			},
			patchGenerator:        whutils.GenerateJSONPatch,
			expectedRespCode:      http.StatusOK,
			expectedSnapshotPatch: json.RawMessage(`[{"op":"add","path":"/tracks","value":{"context_destination_id":"string","context_destination_type":"string","context_ip":"string","context_library_name":"string","context_passed_ip":"string","context_request_ip":"string","context_source_id":"string","context_source_type":"string","event":"string","event_text":"string","id":"string","original_timestamp":"datetime","received_at":"datetime","sent_at":"datetime","timestamp":"datetime","user_id":"string","uuid_ts":"datetime"}}]`),
			expectedSnapshotID:    newTablePatchSnapshot.ID,
		},
		{
			name: "column type changed",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return modifiedColumnPatchSnapshot, nil
			},
			patchGenerator:        whutils.GenerateJSONPatch,
			expectedRespCode:      http.StatusOK,
			expectedSnapshotPatch: json.RawMessage(`[{"op":"replace","path":"/product_track/event_text","value":"string"}]`),
			expectedSnapshotID:    modifiedColumnPatchSnapshot.ID,
		},
		{
			name: "column removed",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return removedColumnPatchSnapshot, nil
			},
			patchGenerator:        whutils.GenerateJSONPatch,
			expectedRespCode:      http.StatusOK,
			expectedSnapshotPatch: json.RawMessage(`[{"op":"remove","path":"/product_track/new_col"}]`),
			expectedSnapshotID:    removedColumnPatchSnapshot.ID,
		},
		{
			name: "table removed",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return removedTablePatchSnapshot, nil
			},
			patchGenerator:        whutils.GenerateJSONPatch,
			expectedRespCode:      http.StatusOK,
			expectedSnapshotPatch: json.RawMessage(`[{"op":"remove","path":"/new_table"}]`),
			expectedSnapshotID:    removedTablePatchSnapshot.ID,
		},
		{
			name: "multiple changes",
			getSnapshotFunc: func(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error) {
				return multipleChangesPatchSnapshot, nil
			},
			patchGenerator:        whutils.GenerateJSONPatch,
			expectedRespCode:      http.StatusOK,
			expectedSnapshotPatch: json.RawMessage(`[{"op":"replace","path":"/product_track/event_text","value":"string"},{"op":"remove","path":"/product_track/new_col"},{"op":"remove","path":"/new_table"}]`),
			expectedSnapshotID:    multipleChangesPatchSnapshot.ID,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			statsStore, err := memstats.New()
			require.NoError(t, err)

			r := &memRepo{}
			c := config.New()
			m := multitenant.New(c, backendconfig.DefaultBackendConfig)
			w := api.WarehouseAPI{
				Repo:        r,
				Logger:      logger.NOP,
				Stats:       statsStore,
				Multitenant: m,
				Connections: newFakeConnections("279L3V7FSpx43LaNJ0nIs9KRaNC", "279L3gEKqwruBoKGsXZtSVX7vIy"),
				EnforceAuth: config.SingleValueLoader(false),
				SchemaSnapshotHandler: &api.StagingFileSchemaSnapshotHandler{
					Snapshots: &mockStagingFileSchemaSnapshotGetter{
						getFunc: tc.getSnapshotFunc,
					},
					PatchGen: tc.patchGenerator,
				},
			}

			req, err := http.NewRequest(http.MethodPost, "https://localhost:8080/v1/process", bytes.NewBuffer([]byte(body)))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			resp := httptest.NewRecorder()

			h := w.Handler()
			h.ServeHTTP(resp, req)
			respBody, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, tc.expectedRespCode, resp.Code)
			require.Equal(t, tc.expectedRespBody, string(respBody))

			if tc.expectedRespCode == http.StatusOK {
				require.Len(t, r.files, 1)
				file := r.files[0]
				require.Equal(t, tc.expectedSnapshotID, file.SnapshotID)
				require.ElementsMatch(t, tc.expectedSnapshotPatch, file.SnapshotPatch)
			}
		})
	}
}
