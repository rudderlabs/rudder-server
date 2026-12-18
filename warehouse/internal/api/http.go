package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"golang.org/x/time/rate"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/utils/misc"
	ierrors "github.com/rudderlabs/rudder-server/warehouse/internal/errors"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	lf "github.com/rudderlabs/rudder-server/warehouse/logfield"
	"github.com/rudderlabs/rudder-server/warehouse/multitenant"
)

type stagingFilesRepo interface {
	Insert(ctx context.Context, stagingFile *model.StagingFileWithSchema) (int64, error)
}

type stagingFileSchemaSnapshotGetter interface {
	GetOrCreate(ctx context.Context, sourceID, destinationID, workspaceID string, schemaBytes json.RawMessage) (*model.StagingFileSchemaSnapshot, error)
}

// StagingFileSchemaSnapshotHandler Handler for schema snapshot logic
type StagingFileSchemaSnapshotHandler struct {
	Snapshots stagingFileSchemaSnapshotGetter
	PatchGen  func(original, modified json.RawMessage) (json.RawMessage, error)
}

func (h *StagingFileSchemaSnapshotHandler) Apply(ctx context.Context, stagingFile model.StagingFileWithSchema) (model.StagingFileWithSchema, error) {
	snapshot, err := h.Snapshots.GetOrCreate(
		ctx,
		stagingFile.SourceID,
		stagingFile.DestinationID,
		stagingFile.WorkspaceID,
		stagingFile.Schema,
	)
	if err != nil {
		return stagingFile, fmt.Errorf("get schema snapshot: %w", err)
	}
	patch, err := h.PatchGen(snapshot.Schema, stagingFile.Schema)
	if err != nil {
		return stagingFile, fmt.Errorf("generate schema patch: %w", err)
	}
	return stagingFile.WithSnapshotIDAndPatch(snapshot.ID, patch), nil
}

type connectionsGetter interface {
	IsInitialized() bool
	ConnectionSourcesMap(destID string) (map[string]model.Warehouse, bool)
}

type WarehouseAPI struct {
	Logger                logger.Logger
	Stats                 stats.Stats
	Repo                  stagingFilesRepo
	Multitenant           *multitenant.Manager
	SchemaSnapshotHandler *StagingFileSchemaSnapshotHandler
	Connections           connectionsGetter
	AuthToken             string                   // Warehouse.apiToken; requests should carry it as a bearer token
	EnforceAuth           config.ValueLoader[bool] // Warehouse.apiTokenEnforce, required; mismatches are rejected only while it is on
}

type destinationSchema struct {
	Source      backendconfig.SourceT
	Destination backendconfig.DestinationT
}

type stagingFileSchema struct {
	WorkspaceID           string
	Schema                map[string]map[string]any
	BatchDestination      destinationSchema
	Location              string
	FirstEventAt          time.Time
	LastEventAt           time.Time
	TotalEvents           int
	TotalBytes            int
	BytesPerTable         map[string]int64
	UseRudderStorage      bool
	DestinationRevisionID string
	// cloud sources specific info
	SourceTaskRunID  string
	SourceJobID      string
	SourceJobRunID   string
	TimeWindow       time.Time
	ServerInstanceID string
}

func mapStagingFile(payload *stagingFileSchema) (model.StagingFileWithSchema, error) {
	if payload.WorkspaceID == "" {
		return model.StagingFileWithSchema{}, errors.New("workspaceId is required")
	}

	if payload.Location == "" {
		return model.StagingFileWithSchema{}, errors.New("location is required")
	}
	if !validLocation(payload.Location) {
		return model.StagingFileWithSchema{}, errors.New("location must be a relative object key")
	}

	if payload.BatchDestination.Source.ID == "" {
		return model.StagingFileWithSchema{}, errors.New("batchDestination.source.id is required")
	}
	if payload.BatchDestination.Destination.ID == "" {
		return model.StagingFileWithSchema{}, errors.New("batchDestination.destination.id is required")
	}

	if len(payload.Schema) == 0 {
		return model.StagingFileWithSchema{}, errors.New("schema is required")
	}

	var schema []byte
	schema, err := jsonrs.Marshal(payload.Schema)
	if err != nil {
		return model.StagingFileWithSchema{}, fmt.Errorf("invalid field: schema: %w", err)
	}

	return (&model.StagingFile{
		WorkspaceID:           payload.WorkspaceID,
		Location:              payload.Location,
		SourceID:              payload.BatchDestination.Source.ID,
		DestinationID:         payload.BatchDestination.Destination.ID,
		FirstEventAt:          payload.FirstEventAt,
		LastEventAt:           payload.LastEventAt,
		UseRudderStorage:      payload.UseRudderStorage,
		DestinationRevisionID: payload.DestinationRevisionID,
		TotalEvents:           payload.TotalEvents,
		TotalBytes:            payload.TotalBytes,
		BytesPerTable:         payload.BytesPerTable,
		SourceTaskRunID:       payload.SourceTaskRunID,
		SourceJobID:           payload.SourceJobID,
		SourceJobRunID:        payload.SourceJobRunID,
		TimeWindow:            payload.TimeWindow,
		ServerInstanceID:      payload.ServerInstanceID,
	}).WithSchema(schema), nil
}

// validLocation reports whether location is an object key that stays relative when used as a local path.
func validLocation(location string) bool {
	if strings.HasPrefix(location, "/") || strings.Contains(location, `\`) {
		return false
	}
	for segment := range strings.SplitSeq(location, "/") {
		if segment == ".." {
			return false
		}
	}
	return true
}

// Handler returns a http handler for the warehouse API.
//
// Implemented routes:
// - POST /v1/process
func (api *WarehouseAPI) Handler() http.Handler {
	srvMux := chi.NewRouter()
	srvMux.With(RequireToken(api.AuthToken, api.EnforceAuth, api.Logger)).Post("/v1/process", api.processHandler)
	return srvMux
}

// RequireToken returns middleware for internal warehouse routes that checks for "Authorization: Bearer <token>".
// Mismatches are rejected only while enforce is on, so callers can be rolled out before enforcement.
// Enforcing without a token rejects every request rather than leaving the route open.
func RequireToken(token string, enforce config.ValueLoader[bool], log logger.Logger) func(http.Handler) http.Handler {
	expected := []byte("Bearer " + token)
	missingTokenLog := &rate.Sometimes{Interval: time.Minute}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if enforce.Load() && (token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), expected) != 1) {
				if token == "" {
					missingTokenLog.Do(func() {
						log.Errorn("rejecting requests: Warehouse.apiTokenEnforce is on but Warehouse.apiToken is not set")
					})
				}
				http.Error(w, ierrors.ErrUnauthorized.Error(), http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// checkConnection verifies that the staging file belongs to a configured warehouse connection of its workspace.
func (api *WarehouseAPI) checkConnection(stagingFile *model.StagingFileWithSchema) (int, error) {
	if !api.Connections.IsInitialized() {
		return http.StatusServiceUnavailable, ierrors.ErrConfigNotReady
	}
	sources, _ := api.Connections.ConnectionSourcesMap(stagingFile.DestinationID)
	warehouse, ok := sources[stagingFile.SourceID]
	if !ok {
		return http.StatusBadRequest, errors.New("unknown warehouse connection")
	}
	if warehouse.WorkspaceID != stagingFile.WorkspaceID {
		return http.StatusBadRequest, errors.New("workspace does not own the connection")
	}
	return http.StatusOK, nil
}

func (api *WarehouseAPI) processHandler(w http.ResponseWriter, r *http.Request) {
	defer func() { _ = r.Body.Close() }()

	var payload stagingFileSchema
	err := jsonrs.NewDecoder(r.Body).Decode(&payload)
	if err != nil {
		api.Logger.Warnn("invalid JSON in request body for processing staging file", obskit.Error(err))
		http.Error(w, ierrors.ErrInvalidJSONRequestBody.Error(), http.StatusBadRequest)
		return
	}

	stagingFile, err := mapStagingFile(&payload)
	if err != nil {
		api.Logger.Warnn("invalid payload for processing staging file", obskit.Error(err))
		http.Error(w, fmt.Sprintf("invalid payload: %s", err.Error()), http.StatusBadRequest)
		return
	}

	if api.Multitenant.DegradedWorkspace(stagingFile.WorkspaceID) {
		api.Logger.Infon("workspace is degraded for processing staging file", logger.NewStringField(lf.WorkspaceID, stagingFile.WorkspaceID))
		http.Error(w, ierrors.ErrWorkspaceDegraded.Error(), http.StatusServiceUnavailable)
		return
	}

	if code, err := api.checkConnection(&stagingFile); err != nil {
		api.Logger.Warnn("rejecting staging file",
			logger.NewStringField(lf.WorkspaceID, stagingFile.WorkspaceID),
			logger.NewStringField(lf.SourceID, stagingFile.SourceID),
			logger.NewStringField(lf.DestinationID, stagingFile.DestinationID),
			obskit.Error(err),
		)
		http.Error(w, err.Error(), code)
		return
	}

	schemaBytes, err := jsonrs.Marshal(stagingFile.Schema)
	if err != nil {
		api.Logger.Warnn("Unable to marshal staging file schema", obskit.Error(err))
		http.Error(w, fmt.Sprintf("Unable to marshal staging file schema: %s", err.Error()), http.StatusBadRequest)
		return
	}
	stagingFile, err = api.SchemaSnapshotHandler.Apply(r.Context(), stagingFile)
	if err != nil {
		api.Logger.Warnn("Unable to process schema snapshot", obskit.Error(err))
		http.Error(w, fmt.Sprintf("Unable to process schema snapshot: %s", err.Error()), http.StatusInternalServerError)
		return
	}

	if _, err := api.Repo.Insert(r.Context(), &stagingFile); err != nil {
		if errors.Is(r.Context().Err(), context.Canceled) {
			http.Error(w, ierrors.ErrRequestCancelled.Error(), http.StatusBadRequest)
			return
		}
		api.Logger.Errorn("inserting staging file", obskit.Error(err))
		http.Error(w, "can't insert staging file", http.StatusInternalServerError)
		return
	}

	tags := stats.Tags{
		"module":        "warehouse",
		"workspaceId":   stagingFile.WorkspaceID,
		"sourceId":      payload.BatchDestination.Source.ID,
		"destinationId": payload.BatchDestination.Destination.ID,
		"warehouseID": misc.GetTagName(
			payload.BatchDestination.Destination.ID,
			payload.BatchDestination.Source.Name,
			payload.BatchDestination.Destination.Name,
			misc.TailTruncateStr(payload.BatchDestination.Source.ID, 6),
		),
	}
	api.Stats.NewTaggedStat("warehouse_staged_schema_size", stats.HistogramType, tags).Observe(float64(len(schemaBytes)))
	api.Stats.NewTaggedStat("rows_staged", stats.CountType, tags).Count(stagingFile.TotalEvents)
	if len(stagingFile.SnapshotPatch) > 0 {
		api.Stats.NewTaggedStat("schema_snapshot_patch_size", stats.HistogramType, tags).Observe(float64(len(stagingFile.SnapshotPatch)))
		api.Stats.NewTaggedStat("schema_snapshot_compression_ratio", stats.HistogramType, tags).Observe(float64(len(stagingFile.SnapshotPatch)) / float64(len(schemaBytes)))
	}
	w.WriteHeader(http.StatusOK)
}
