package snowpipestreaming

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"github.com/snowflakedb/gosnowflake/v2"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"
	"github.com/rudderlabs/rudder-go-kit/testhelper/rand"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/model"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	"github.com/rudderlabs/rudder-server/utils/misc"
	sqlmw "github.com/rudderlabs/rudder-server/warehouse/integrations/middleware/sqlquerywrapper"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// Fakes of Snowflake: the HP REST API and the warehouse.

// fakeHP is an in-memory Snowpipe Streaming HP account. Like the real one, an append with a stale continuation token
// is answered with success but its rows are dropped, and reopening a channel discards its uncommitted rows.
type fakeHP struct {
	mu        sync.Mutex
	channels  map[string]*fakeHPChannel // by pipe + "/" + channel
	opens     int
	openErr   func(ref restapi.ChannelRef) error
	appendErr func(ref restapi.ChannelRef, n int) error // n counts appends, from 1
	appends   int
	statusErr error
	dropped   int      // appends made with a stale token
	order     []string // pipes of the accepted appends, in order
}

type fakeHPChannel struct {
	seq       int
	rowSeq    int
	pending   []fakeAppend // accepted, not committed
	committed []fakeAppend
	offset    *string
	rowErrors int64
	// lastErrorOffset is the end offset of the last append with rejected rows, as Snowflake reports it.
	lastErrorOffset string
	// lastErrorMessage is Snowflake's message for the last rejected row, which can quote its values.
	lastErrorMessage string
}

type fakeAppend struct {
	start, end string
	rows       []map[string]any
}

func newFakeHP() *fakeHP { return &fakeHP{channels: map[string]*fakeHPChannel{}} }

func (f *fakeHP) key(ref restapi.ChannelRef) string { return ref.Pipe + "/" + ref.Channel }

func (f *fakeHP) token(ch *fakeHPChannel) string { return fmt.Sprintf("%d_%d", ch.seq, ch.rowSeq) }

func (f *fakeHP) status(ref restapi.ChannelRef, ch *fakeHPChannel) restapi.ChannelStatus {
	return restapi.ChannelStatus{
		ChannelName:              ref.Channel,
		ChannelStatusCode:        restapi.ChannelStatusSuccess,
		PipeName:                 ref.Pipe,
		LastCommittedOffsetToken: ch.offset,
		RowsErrorCount:           ch.rowErrors,
		LastErrorOffsetUpperBound: func() *string {
			if ch.lastErrorOffset == "" {
				return nil
			}
			return &ch.lastErrorOffset
		}(),
		LastErrorMessage: func() *string {
			if ch.lastErrorMessage == "" {
				return nil
			}
			return &ch.lastErrorMessage
		}(),
	}
}

func (f *fakeHP) OpenChannel(_ context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opens++
	if f.openErr != nil {
		if err := f.openErr(ref); err != nil {
			return nil, err
		}
	}
	ch, ok := f.channels[f.key(ref)]
	if !ok {
		ch = &fakeHPChannel{}
		f.channels[f.key(ref)] = ch
	} else {
		ch.seq++
		ch.pending = nil // reopening discards uncommitted rows
	}
	ch.rowSeq = 1
	return &restapi.OpenChannelResponse{NextContinuationToken: f.token(ch), ChannelStatus: f.status(ref, ch)}, nil
}

func (f *fakeHP) AppendRows(_ context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.appends++
	if f.appendErr != nil {
		if err := f.appendErr(ref, f.appends); err != nil {
			return nil, err
		}
	}
	ch := f.channels[f.key(ref)]
	if ch == nil {
		return nil, &restapi.APIError{StatusCode: http.StatusNotFound, Code: "ERR_CHANNEL_DOES_NOT_EXIST"}
	}
	if req.ContinuationToken != f.token(ch) {
		f.dropped++ // silently dropped, as Snowflake does
		return &restapi.AppendRowsResponse{NextContinuationToken: f.token(ch)}, nil
	}
	ch.pending = append(ch.pending, fakeAppend{start: req.StartOffsetToken, end: req.EndOffsetToken, rows: decodeNDJSON(req.Body)})
	ch.rowSeq++
	f.order = append(f.order, ref.Pipe)
	return &restapi.AppendRowsResponse{NextContinuationToken: f.token(ch)}, nil
}

func (f *fakeHP) BulkChannelStatus(_ context.Context, pipe restapi.PipeRef, names []string) (map[string]restapi.ChannelStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.statusErr != nil {
		return nil, f.statusErr
	}
	out := map[string]restapi.ChannelStatus{}
	for _, name := range names {
		ref := restapi.ChannelRef{PipeRef: pipe, Channel: name}
		if ch, ok := f.channels[f.key(ref)]; ok {
			out[name] = f.status(ref, ch)
		}
	}
	return out, nil
}

// commit commits every pending append of every channel.
func (f *fakeHP) commit() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, ch := range f.channels {
		f.commitN(ch, len(ch.pending))
	}
}

// commitTable commits the first n pending appends of a table's channel.
// nolint: unparam
func (f *fakeHP) commitTable(table string, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for k, ch := range f.channels {
		if strings.HasPrefix(k, table+"-STREAMING/") {
			f.commitN(ch, n)
		}
	}
}

func (f *fakeHP) commitN(ch *fakeHPChannel, n int) {
	for _, a := range ch.pending[:n] {
		end := a.end
		ch.offset = &end
	}
	ch.committed = append(ch.committed, ch.pending[:n]...)
	ch.pending = ch.pending[n:]
}

// nolint: unparam
func (f *fakeHP) committedRows(table string) []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	var rows []map[string]any
	for k, ch := range f.channels {
		if strings.HasPrefix(k, table+"-STREAMING/") {
			for _, a := range ch.committed {
				rows = append(rows, a.rows...)
			}
		}
	}
	return rows
}

func (f *fakeHP) appendsOf(table string) []fakeAppend {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []fakeAppend
	for k, ch := range f.channels {
		if strings.HasPrefix(k, table+"-STREAMING/") {
			out = append(append(out, ch.committed...), ch.pending...)
		}
	}
	return out
}

// rejectRows makes Snowflake report one more rejected row on the TRACKS channel, in the append ending at offset.
func rejectRows(api *fakeHP, offset string) {
	api.mu.Lock()
	defer api.mu.Unlock()
	for k, ch := range api.channels {
		if strings.HasPrefix(k, "TRACKS-STREAMING/") {
			ch.rowErrors++
			ch.lastErrorOffset = offset
		}
	}
}

func decodeNDJSON(body []byte) []map[string]any {
	dec, err := zstd.NewReader(nil)
	if err != nil {
		panic(err)
	}
	defer dec.Close()
	raw, err := dec.DecodeAll(body, nil)
	if err != nil {
		panic(err)
	}
	var rows []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		var row map[string]any
		if err := jsonrs.Unmarshal([]byte(line), &row); err != nil {
			panic(err)
		}
		rows = append(rows, row)
	}
	return rows
}

// fakeWarehouse is an in-memory warehouseSession.
type fakeWarehouse struct {
	mu          sync.Mutex
	tables      map[string]whutils.ModelTableSchema
	columnReads int
	// Namespace reads: SHOW COLUMNS IN SCHEMA, reported truncated when truncateNamespace is set.
	namespaceReads    int
	truncateNamespace bool
	namespaceErr      error
	addedColumns      []string
	loseColumns       bool // AddColumns succeeds without adding anything
	addColumnsErr     error
}

func newFakeWarehouse() *fakeWarehouse {
	return &fakeWarehouse{tables: map[string]whutils.ModelTableSchema{}}
}

func (w *fakeWarehouse) Columns(_ context.Context, table string) (whutils.ModelTableSchema, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.columnReads++
	schema, ok := w.tables[table]
	if !ok {
		return nil, errTableNotFound
	}
	return maps.Clone(schema), nil
}

func (w *fakeWarehouse) allTables() map[string]whutils.ModelTableSchema {
	tables := make(map[string]whutils.ModelTableSchema, len(w.tables))
	for name, schema := range w.tables {
		tables[name] = maps.Clone(schema)
	}
	return tables
}

func (w *fakeWarehouse) NamespaceColumns(context.Context) (map[string]whutils.ModelTableSchema, bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.namespaceReads++
	if w.namespaceErr != nil {
		return nil, false, w.namespaceErr
	}
	if w.truncateNamespace {
		return map[string]whutils.ModelTableSchema{}, true, nil // what SHOW returned is incomplete: ignored anyway
	}
	return w.allTables(), false, nil
}

func (w *fakeWarehouse) CreateSchema(context.Context) error { return nil }

func (w *fakeWarehouse) CreateTable(_ context.Context, table string, schema whutils.ModelTableSchema) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.tables[table] = maps.Clone(schema)
	return nil
}

func (w *fakeWarehouse) AddColumns(_ context.Context, table string, columns []whutils.ColumnInfo) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.addColumnsErr != nil {
		return w.addColumnsErr
	}
	for _, c := range columns {
		w.addedColumns = append(w.addedColumns, c.Name)
		if !w.loseColumns {
			w.tables[table][c.Name] = c.Type
		}
	}
	return nil
}

func (w *fakeWarehouse) Close(context.Context) {}

// warnCounter counts the warnings logged.
type warnCounter struct {
	logger.Logger
	n atomic.Int32
}

func (w *warnCounter) Warnn(string, ...logger.Field) { w.n.Add(1) }

// Test managers, batches and their upload, poll and stats.

var testHPDestination = &backendconfig.DestinationT{
	ID:          "dest-1",
	WorkspaceID: "ws-1",
	DestinationDefinition: backendconfig.DestinationDefinitionT{
		Name: "SNOWPIPE_STREAMING",
	},
	Config: map[string]any{
		"account":    "xy12345",
		"user":       "loader",
		"role":       "LOADER",
		"database":   "DB",
		"namespace":  "rudder",
		"privateKey": "unused by the fake",
	},
}

// newTestManagerV2 creates a manager on the fakes, as its own process (with its own channel state).
// A nil api keeps the real REST client. opts come last, so they override these defaults.
func newTestManagerV2(t testing.TB, api hpAPI, wh *fakeWarehouse, statsFactory stats.Stats, conf *config.Config, opts ...hpOpt) *ManagerV2 {
	t.Helper()
	if conf == nil {
		conf = config.New()
	}
	conf.Set("INSTANCE_ID", "rudder-0")
	base := New(conf, logger.NOP, statsFactory, testHPDestination)
	defaults := []hpOpt{
		withWarehouseSession(func(*destConfig) warehouseSession { return wh }),
		withState(newHPStates().get(testHPDestination.ID)),
	}
	if api != nil {
		defaults = append(defaults, withAPIFactory(func(hpCredentials) (hpAPI, error) { return api, nil }))
	}
	return NewV2(conf, statsFactory, testHPDestination, base, append(defaults, opts...)...)
}

type testEvent struct {
	table   string
	jobID   int64
	columns map[string]string
	data    map[string]any
}

func writeBatch(t testing.TB, events ...testEvent) (string, []int64) {
	t.Helper()
	var sb strings.Builder
	jobIDs := make([]int64, 0, len(events))
	for _, e := range events {
		line, err := jsonrs.Marshal(map[string]any{
			"message":  map[string]any{"metadata": map[string]any{"table": e.table, "columns": e.columns}, "data": e.data},
			"metadata": map[string]any{"job_id": e.jobID},
		})
		require.NoError(t, err)
		sb.Write(line)
		sb.WriteByte('\n')
		jobIDs = append(jobIDs, e.jobID)
	}
	path := filepath.Join(t.TempDir(), "batch.txt")
	require.NoError(t, os.WriteFile(path, []byte(sb.String()), 0o600))
	return path, jobIDs
}

var trackColumns = map[string]string{"ID": "string", "EVENT": "string", "CONTEXT": "json", "TAGS": "string", "RECEIVED_AT": "datetime"}

func track(jobID int64) testEvent {
	return testEvent{
		table:   "TRACKS",
		jobID:   jobID,
		columns: trackColumns,
		data: map[string]any{
			"ID":          "id-" + strconv.FormatInt(jobID, 10),
			"EVENT":       "clicked",
			"CONTEXT":     map[string]any{"ip": "1.2.3.4", "list": []any{1, 2}},
			"TAGS":        []any{"a", "b"},
			"RECEIVED_AT": "2026-11-24T10:00:00.000Z",
		},
	}
}

// tableEvent is a track event written to the given table.
func tableEvent(table string, jobID int64) testEvent {
	e := track(jobID)
	e.table = table
	e.columns = maps.Clone(trackColumns)
	return e
}

func upload(m *ManagerV2, file string, jobIDs []int64) common.AsyncUploadOutput {
	return m.Upload(context.Background(), &common.AsyncUploadInput{
		ImportingJobIDs: jobIDs,
		FileName:        file,
		Destination:     testHPDestination,
	})
}

func importIDOf(t *testing.T, out common.AsyncUploadOutput) (string, []*importInfo) {
	t.Helper()
	var params common.ImportParameters
	require.NoError(t, jsonrs.Unmarshal(out.ImportingParameters, &params))
	raw, err := jsonrs.Marshal(params.ImportId)
	require.NoError(t, err)
	var infos []*importInfo
	require.NoError(t, jsonrs.Unmarshal(raw, &infos))
	return string(raw), infos
}

func poll(m *ManagerV2, importID string) common.PollStatusResponse {
	return m.Poll(context.Background(), common.AsyncPoll{ImportId: importID})
}

func uploadStats(t *testing.T, m asyncManager, file string, jobIDs []int64, failedParams string) common.GetUploadStatsResponse {
	t.Helper()
	raw, err := os.ReadFile(file)
	require.NoError(t, err)
	var jobs []*jobsdb.JobT
	for i, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var e struct {
			Message any `json:"message"`
		}
		require.NoError(t, jsonrs.Unmarshal([]byte(line), &e))
		payload, err := jsonrs.Marshal(e.Message)
		require.NoError(t, err)
		jobs = append(jobs, &jobsdb.JobT{JobID: jobIDs[i], EventPayload: payload})
	}
	return m.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: failedParams, ImportingList: jobs})
}

// tableKey is the key of the pod's channel for the table.
func tableKey(table string) channelKey {
	return channelKey{table: table, channel: "dest-1-rudder-0"}
}

// hpTestTags are the tags of testHPDestination's metrics, with extra ones.
func hpTestTags(extra stats.Tags) stats.Tags {
	return lo.Assign(stats.Tags{"module": "batch_router", "workspaceId": "ws-1", "destType": "SNOWPIPE_STREAMING", "destinationId": "dest-1", "version": "2"}, extra)
}

// ManagerV2, end to end: upload, poll and upload stats.

func TestManagerV2(t *testing.T) {
	t.Run("upload creates the table, sends rows in job order with native JSON, and poll completes once committed", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, api, wh, statsStore, nil)

		file, jobIDs := writeBatch(t, track(1003), track(1001), track(1002))
		out := upload(m, file, jobIDs)
		require.Empty(t, out.FailedJobIDs)
		require.Empty(t, out.AbortJobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		require.Contains(t, wh.tables, "TRACKS")

		importID, infos := importIDOf(t, out)
		require.Len(t, infos, 1)
		require.Equal(t, importInfo{ChannelID: "dest-1-rudder-0", Offset: "1003", Table: "TRACKS", Count: 3, Version: versionHP}, *infos[0])

		appends := api.appendsOf("TRACKS")
		require.Len(t, appends, 1)
		require.Equal(t, "1001", appends[0].start)
		require.Equal(t, "1003", appends[0].end)
		require.Equal(t, []any{"id-1001", "id-1002", "id-1003"}, []any{appends[0].rows[0]["ID"], appends[0].rows[1]["ID"], appends[0].rows[2]["ID"]})
		require.Equal(t, map[string]any{"ip": "1.2.3.4", "list": []any{float64(1), float64(2)}}, appends[0].rows[0]["CONTEXT"], "json columns are sent natively")
		require.Equal(t, `["a","b"]`, appends[0].rows[0]["TAGS"], "arrays in string columns are sent as JSON text")

		// Nothing committed yet on a fresh channel: in progress, not a failure.
		require.True(t, poll(m, importID).InProgress)
		require.True(t, poll(m, importID).InProgress)

		api.commit()
		res := poll(m, importID)
		require.False(t, res.InProgress)
		require.True(t, res.Complete)
		require.False(t, res.HasFailed)
		require.EqualValues(t, 3, statsStore.Get("snowpipe_streaming_jobs", stats.Tags{
			"module": "batch_router", "workspaceId": "ws-1", "destType": "SNOWPIPE_STREAMING", "destinationId": "dest-1", "version": "2", "status": "succeeded",
		}).LastValue())
		require.Len(t, api.committedRows("TRACKS"), 3)
	})

	t.Run("the next upload uses the latest continuation token and keeps the channel open", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)

		for _, batch := range [][]testEvent{{track(1), track(2)}, {track(3)}, {track(4), track(5)}} {
			file, jobIDs := writeBatch(t, batch...)
			out := upload(m, file, jobIDs)
			require.Len(t, out.ImportingJobIDs, len(batch))
			importID, _ := importIDOf(t, out)
			api.commit()
			require.False(t, poll(m, importID).HasFailed)
		}
		require.Equal(t, 1, api.opens)
		require.Zero(t, api.dropped, "no append may use a stale continuation token")
		require.Len(t, api.committedRows("TRACKS"), 5)
		require.Equal(t, 2, wh.columnReads, "the schema is read before and after creating the table, then cached")
	})

	t.Run("a new column is added before sending, without reopening the channel", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)

		file, jobIDs := writeBatch(t, track(1))
		upload(m, file, jobIDs)

		e := track(2)
		e.columns = maps.Clone(trackColumns)
		e.columns["PLAN"] = "string"
		e.data["PLAN"] = "pro"
		file, jobIDs = writeBatch(t, e)
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{2}, out.ImportingJobIDs)
		require.Equal(t, []string{"PLAN"}, wh.addedColumns)
		require.Equal(t, 1, api.opens)
		appends := api.appendsOf("TRACKS")
		require.Equal(t, "pro", appends[len(appends)-1].rows[0]["PLAN"])
	})

	t.Run("a column still missing after adding it stops the batch: nothing is sent", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, api, wh, statsStore, nil)
		wh.tables["TRACKS"] = whutils.ModelTableSchema{"ID": "string"}
		wh.loseColumns = true

		file, jobIDs := writeBatch(t, track(1), track(2))
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.FailedJobIDs)
		require.Empty(t, out.ImportingJobIDs)
		require.Zero(t, api.appends)
	})

	t.Run("failing to add columns aborts the batch", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		wh.tables["TRACKS"] = whutils.ModelTableSchema{"ID": "string"}
		wh.addColumnsErr = errors.New("insufficient privileges")

		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.AbortJobIDs)
		require.Zero(t, api.appends)
	})

	t.Run("values that don't match the column type go to the discards table", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		wh.tables["TRACKS"] = whutils.ModelTableSchema{"ID": "string", "EVENT": "string", "CONTEXT": "json", "TAGS": "string", "RECEIVED_AT": "datetime", "COUNT": "int"}

		e := track(7)
		e.columns = maps.Clone(trackColumns)
		e.columns["COUNT"] = "string"
		e.data["COUNT"] = "not a number"
		file, jobIDs := writeBatch(t, e)
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{7}, out.ImportingJobIDs)

		_, infos := importIDOf(t, out)
		require.Len(t, infos, 2)
		require.Equal(t, "RUDDER_DISCARDS", infos[1].Table)
		require.Equal(t, "1", infos[1].Offset, "discards use the discards channel's own offsets, not job IDs")
		discards := api.appendsOf("RUDDER_DISCARDS")
		require.Len(t, discards, 1)
		row := discards[0].rows[0]
		require.Equal(t, "COUNT", row["COLUMN_NAME"], "discard fields are provider-cased")
		require.Equal(t, "not a number", row["COLUMN_VALUE"])
		require.Nil(t, api.appendsOf("TRACKS")[0].rows[0]["COUNT"])
	})

	t.Run("a null value of a column of another type is sent as null, neither converted nor discarded", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		wh.tables["TRACKS"] = whutils.ModelTableSchema{"ID": "string", "EVENT": "string", "CONTEXT": "json", "TAGS": "string", "RECEIVED_AT": "datetime", "COUNT": "float", "NAME": "string"}

		e := track(7)
		e.columns = maps.Clone(trackColumns)
		e.columns["COUNT"], e.data["COUNT"] = "int", nil
		e.columns["NAME"], e.data["NAME"] = "int", nil
		file, jobIDs := writeBatch(t, e)
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{7}, out.ImportingJobIDs)
		require.Empty(t, api.appendsOf("RUDDER_DISCARDS"))
		row := api.appendsOf("TRACKS")[0].rows[0]
		require.Contains(t, row, "COUNT")
		require.Nil(t, row["COUNT"])
		require.Contains(t, row, "NAME")
		require.Nil(t, row["NAME"], "not the text of a null")
	})

	t.Run("a failed append reopens the channel: chunks not committed by then fail, so none can land twice", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withMaxChunkRawBytes(1)) // one row per chunk
		api.appendErr = func(_ restapi.ChannelRef, n int) error {
			if n == 2 {
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable, Code: "ERR_X", RequestID: "req-1", Message: "gave up on 'jane@example.com'"}
			}
			return nil
		}

		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		out := upload(m, file, jobIDs)
		require.Empty(t, out.ImportingJobIDs, "chunk 1 wasn't committed, so the reopen discarded it")
		require.Equal(t, []int64{1, 2, 3}, out.FailedJobIDs)
		require.Contains(t, out.FailedReason, "snowflake responded with status 503, code ERR_X, request id req-1")
		require.NotContains(t, out.FailedReason, "jane@example.com", "identifiers only: Snowflake's message can quote customer data")
		require.Empty(t, out.ImportingParameters)
		require.Equal(t, 2, api.opens)

		api.appendErr = nil
		file, jobIDs = writeBatch(t, track(1), track(2), track(3))
		out = upload(m, file, jobIDs)
		require.Equal(t, []int64{1, 2, 3}, out.ImportingJobIDs)
		require.Equal(t, 2, api.opens, "the reopened channel is reused")
		require.Zero(t, api.dropped)
		api.commit()
		require.Len(t, api.committedRows("TRACKS"), 3)
	})

	t.Run("a failed append keeps the chunks committed before it importing", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withMaxChunkRawBytes(1))
		api.appendErr = func(_ restapi.ChannelRef, n int) error {
			if n == 2 {
				for _, ch := range api.channels {
					api.commitN(ch, len(ch.pending)) // chunk 1 commits while chunk 2 fails
				}
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable, Message: "gave up"}
			}
			return nil
		}

		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{1}, out.ImportingJobIDs)
		require.Equal(t, []int64{2, 3}, out.FailedJobIDs)
		importID, infos := importIDOf(t, out)
		require.Equal(t, "1", infos[0].Offset)
		require.False(t, poll(m, importID).HasFailed, "already committed")
	})

	t.Run("a failed append whose channel can't be reopened keeps the chunks sent importing for poll", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withMaxChunkRawBytes(1)) // one row per chunk
		api.appendErr = func(_ restapi.ChannelRef, n int) error {
			if n == 2 {
				api.openErr = func(restapi.ChannelRef) error { // the reopen that follows fails too
					return &restapi.APIError{StatusCode: http.StatusServiceUnavailable}
				}
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable, Message: "gave up"}
			}
			return nil
		}

		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{1, 2}, out.ImportingJobIDs, "chunk 2 may still land: nothing discarded it")
		require.Equal(t, []int64{3}, out.FailedJobIDs, "chunk 3 was never sent")
		importID, infos := importIDOf(t, out)
		require.Equal(t, "2", infos[0].Offset)
		require.True(t, m.state.channels[tableKey("TRACKS")].isBroken, "the channel is reopened before its next append")

		api.openErr = nil
		require.True(t, poll(m, importID).InProgress, "chunk 1 isn't committed yet")
		opens := api.opens
		api.commit() // chunk 1 commits; chunk 2 never landed
		res := poll(m, importID)
		require.True(t, res.HasFailed)
		require.Equal(t, opens+1, api.opens, "the channel is reopened before job 2 fails")
		var polled []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &polled))
		require.Equal(t, &failedJobIds{Start: 2, End: 2}, polled[0].FailedJobIds, "job 1 committed")
	})

	t.Run("after a failed append, job IDs below the channel's earlier committed offset don't count as committed", func(t *testing.T) {
		// A batch can carry job IDs below what the channel already committed, if they became visible late. Snowflake
		// reports the end offset of the last committed append, so only an exact match says a chunk of this batch landed.
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withMaxChunkRawBytes(1)) // one row per chunk
		file, jobIDs := writeBatch(t, track(5000))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		require.False(t, poll(m, importID).HasFailed) // the channel's committed offset is now 5000

		failAt := api.appends + 2 // the second append of the next batch fails, after the retries
		api.appendErr = func(_ restapi.ChannelRef, n int) error {
			if n == failAt {
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable, Message: "gave up"}
			}
			return nil
		}
		file, jobIDs = writeBatch(t, track(1), track(2), track(3))
		out := upload(m, file, jobIDs)
		require.Empty(t, out.ImportingJobIDs, "nothing of this batch committed: the reopen discarded chunk 1, and chunks 2-3 never landed")
		require.Equal(t, []int64{1, 2, 3}, out.FailedJobIDs)
	})

	t.Run("after a failed append, a chunk counts as committed when the committed offset is its end offset", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withMaxChunkRawBytes(1))
		file, jobIDs := writeBatch(t, track(5000))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		require.False(t, poll(m, importID).HasFailed)

		failAt := api.appends + 2
		api.appendErr = func(_ restapi.ChannelRef, n int) error {
			if n == failAt {
				for _, ch := range api.channels {
					api.commitN(ch, len(ch.pending)) // chunk 1 (job 1) commits while chunk 2 fails
				}
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable, Message: "gave up"}
			}
			return nil
		}
		file, jobIDs = writeBatch(t, track(1), track(2), track(3))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{1}, out.ImportingJobIDs)
		require.Equal(t, []int64{2, 3}, out.FailedJobIDs)
	})

	t.Run("job IDs below the channel's committed offset: poll waits for their own commit", func(t *testing.T) {
		// A batch can carry job IDs below what the channel already committed, if they became visible late. Snowflake
		// reports the end offset of the last committed append, so an import is committed only when that is its own.
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(9000))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		require.False(t, poll(m, importID).HasFailed)

		file, jobIDs = writeBatch(t, track(301), track(302), track(303))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.ImportingJobIDs)
		importID, _ = importIDOf(t, out)
		require.True(t, poll(m, importID).InProgress, "the channel's offset 9000 says nothing about jobs 301-303")

		// After a restart, before they commit, they are lost (the reopen discards them), not committed.
		res := poll(newTestManagerV2(t, api, wh, stats.NOP, conf), importID)
		require.True(t, res.HasFailed)
		var infos []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &infos))
		require.Nil(t, infos[0].FailedJobIds, "none of the import's jobs landed")
		api.commit()
		require.Len(t, api.committedRows("TRACKS"), 1, "only job 9000: 301-303 were discarded and will be retried")
	})

	t.Run("job IDs below the channel's committed offset: committed once their own offset is", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, track(9000))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		require.False(t, poll(m, importID).HasFailed)

		file, jobIDs = writeBatch(t, track(301), track(302), track(303))
		importID, _ = importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		require.False(t, poll(m, importID).HasFailed)
		require.Len(t, api.committedRows("TRACKS"), 4)
	})

	t.Run("an append whose response was lost but which landed is not failed", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		api.appendErr = func(ref restapi.ChannelRef, n int) error {
			ch := api.channels[api.key(ref)]
			end := "2"
			ch.offset = &end // the rows land and commit, but the client never hears back
			ch.rowSeq++
			api.appendErr = nil
			return &restapi.APIError{StatusCode: http.StatusGatewayTimeout, Message: "timeout"}
		}
		file, jobIDs := writeBatch(t, track(1), track(2))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{1, 2}, out.ImportingJobIDs)
		require.Empty(t, out.FailedJobIDs)
	})

	t.Run("a row too large for a request is aborted alone", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		conf.Set("SnowpipeStreaming.maxBufferCapacity", 32*1024*1024)
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		big := track(2)
		big.data["EVENT"] = rand.String(7 * 1024 * 1024) // ~5.3 MiB compressed
		file, jobIDs := writeBatch(t, track(1), big, track(3))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{2}, out.AbortJobIDs)
		require.Equal(t, []int64{1, 3}, out.ImportingJobIDs)
		_, infos := importIDOf(t, out)
		require.Equal(t, "3", infos[0].Offset)
	})

	t.Run("rows skipped by Snowflake with no error offset in the import are counted, and don't fail it", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, api, wh, statsStore, nil)

		file, jobIDs := writeBatch(t, track(1), track(2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		for _, ch := range api.channels {
			ch.rowErrors = 2
		}
		require.False(t, poll(m, importID).HasFailed)
		tags := stats.Tags{"module": "batch_router", "workspaceId": "ws-1", "destType": "SNOWPIPE_STREAMING", "destinationId": "dest-1", "version": "2"}
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_row_errors", tags).LastValue())

		// The count is cumulative: only the delta is reported on the next poll.
		file, jobIDs = writeBatch(t, track(3))
		importID, _ = importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		for _, ch := range api.channels {
			ch.rowErrors = 3
		}
		require.False(t, poll(m, importID).HasFailed)
		require.EqualValues(t, 3, statsStore.Get("snowpipe_streaming_row_errors", tags).LastValue())
	})

	t.Run("rows Snowflake rejected within the import abort all its jobs, with identifiers only", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, api, wh, statsStore, nil)

		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		const secret = "jane@example.com"
		for _, ch := range api.channels {
			ch.rowErrors, ch.lastErrorOffset = 1, "3"
			ch.lastErrorMessage = "Value '" + secret + "' cannot be converted to NUMBER, column EVENT, rowIndex:2"
		}
		res := poll(m, importID)
		require.True(t, res.HasFailed, "reported, so that the batch router asks for the jobs' outcome")
		stats := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.ElementsMatch(t, jobIDs, stats.Metadata.AbortedKeys)
		require.Empty(t, stats.Metadata.FailedKeys, "not retried: a retry would duplicate the rows that landed")
		require.Empty(t, stats.Metadata.SucceededKeys)
		require.Equal(t, "Snowflake rejected 1 rows of the import into table TRACKS on channel dest-1-rudder-0, the last one at or below offset 3",
			stats.Metadata.AbortedReasons[1])
		require.NotContains(t, res.FailedJobParameters, secret, "Snowflake's message can quote customer data")
		require.Equal(t, 1, api.opens, "the channel isn't reopened: the import committed")
		require.EqualValues(t, 3, statsStore.Get("snowpipe_streaming_aborted_on_rejection", hpTestTags(nil)).LastValue())
	})

	t.Run("each importing job carries its table, which GetUploadStats reads from the job's status", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)

		page := track(2)
		page.table = "PAGES"
		file, jobIDs := writeBatch(t, track(1), page)
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		require.JSONEq(t, `{"table":"TRACKS"}`, string(out.JobImportingParameters[1]))
		require.JSONEq(t, `{"table":"PAGES"}`, string(out.JobImportingParameters[2]))

		importID, _ := importIDOf(t, out)
		api.commit()
		rejectRows(api, "1") // on the TRACKS channel only
		res := poll(m, importID)
		require.True(t, res.HasFailed)

		// As the batch router passes them: the table is in the importing status, not necessarily in the payload.
		jobs := lo.Map(jobIDs, func(jobID int64, _ int) *jobsdb.JobT {
			metadata, err := jsonrs.Marshal(map[string]json.RawMessage{"metadata": out.JobImportingParameters[jobID]})
			require.NoError(t, err)
			return &jobsdb.JobT{JobID: jobID, EventPayload: []byte(`{}`), LastJobStatus: jobsdb.JobStatusT{Parameters: metadata}}
		})
		stats := m.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: res.FailedJobParameters, ImportingList: jobs})
		require.Contains(t, stats.Metadata.AbortedKeys, int64(1), "TRACKS had the rejected row")
		require.NotContains(t, stats.Metadata.AbortedKeys, int64(2))
	})

	t.Run("failed jobs carry no table", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		api.appendErr = func(restapi.ChannelRef, int) error { return errors.New("append refused") }
		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.FailedJobIDs)
		require.Empty(t, out.JobImportingParameters)
	})

	t.Run("rejections seen while the import is still in progress abort it once it commits", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)

		file, jobIDs := writeBatch(t, track(1), track(2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		for _, ch := range api.channels {
			ch.rowErrors, ch.lastErrorOffset = 2, "2"
		}
		require.True(t, poll(m, importID).InProgress)
		api.commit()
		res := poll(m, importID)
		require.True(t, res.HasFailed)
		require.ElementsMatch(t, jobIDs, uploadStats(t, m, file, jobIDs, res.FailedJobParameters).Metadata.AbortedKeys)
	})

	t.Run("rejections from an earlier append don't abort the next import", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)

		file, jobIDs := writeBatch(t, track(10), track(11))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		rejectRows(api, "11")
		require.True(t, poll(m, importID).HasFailed, "this batch's rows were rejected")

		// The next batch: the channel's count of rejected rows hasn't changed since the last poll.
		file, jobIDs = writeBatch(t, track(12), track(13))
		importID, _ = importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		require.False(t, poll(m, importID).HasFailed)
	})

	t.Run("after a restart, uncommitted rows are lost: the import fails, and only the jobs above the committed offset", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf, withMaxChunkRawBytes(1)) // one row per chunk

		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commitTable("TRACKS", 1) // job 1 committed, 2 and 3 pending

		statsStore, err := memstats.New()
		require.NoError(t, err)
		restarted := newTestManagerV2(t, api, wh, statsStore, conf)
		res := poll(restarted, importID)
		require.True(t, res.HasFailed)
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_null_offset_recovery", hpTestTags(stats.Tags{"branch": "lost"})).LastValue())
		var infos []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &infos))
		require.Equal(t, &failedJobIds{Start: 2, End: 3}, infos[0].FailedJobIds)

		st := uploadStats(t, restarted, file, jobIDs, res.FailedJobParameters)
		require.Equal(t, []int64{1}, st.Metadata.SucceededKeys)
		require.ElementsMatch(t, []int64{2, 3}, st.Metadata.FailedKeys)

		// The failed channel was reopened at once, so the failed rows can never commit after being retried.
		api.commit()
		require.Len(t, api.committedRows("TRACKS"), 1)
	})

	t.Run("after a restart with nothing committed, all of the import's jobs fail", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(1), track(2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))

		statsStore, err := memstats.New()
		require.NoError(t, err)
		res := poll(newTestManagerV2(t, api, wh, statsStore, conf), importID)
		require.True(t, res.HasFailed)
		var infos []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &infos))
		require.Nil(t, infos[0].FailedJobIds, "never a range derived from an empty offset")
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_null_offset_recovery", hpTestTags(stats.Tags{"branch": "empty_offset"})).LastValue())
	})

	t.Run("an import committed just before its channel is reopened succeeds", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(1), track(2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))

		restarted := newTestManagerV2(t, api, wh, stats.NOP, conf)
		// The status says nothing is committed, then the commit lands before the reopen.
		api.statusErr = nil
		var once sync.Once
		api.openErr = func(restapi.ChannelRef) error {
			once.Do(func() {
				for _, ch := range api.channels {
					api.commitN(ch, len(ch.pending))
				}
			})
			return nil
		}
		res := poll(restarted, importID)
		require.False(t, res.HasFailed)
	})

	t.Run("a missing channel fails the import", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, track(1))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		clear(api.channels)
		require.True(t, poll(m, importID).HasFailed)
	})

	t.Run("status errors keep polling until the stuck threshold", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		now := time.Now()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withClock(func() time.Time { return now }))
		file, jobIDs := writeBatch(t, track(1))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))

		api.statusErr = errors.New("connection reset")
		require.True(t, poll(m, importID).InProgress)
		require.True(t, poll(m, importID).InProgress)
		now = now.Add(16 * time.Minute)
		res := poll(m, importID)
		require.False(t, res.InProgress)
		require.True(t, res.HasFailed)
	})

	t.Run("a missing table on channel open is recreated", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, track(1))
		upload(m, file, jobIDs)

		// The table is dropped externally while its schema is cached and its channel broken.
		delete(wh.tables, "TRACKS")
		m.state.channels[tableKey("TRACKS")].isBroken = true
		var dropped bool
		api.openErr = func(restapi.ChannelRef) error {
			if !dropped {
				dropped = true
				return &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodeTableDoesNotExist}
			}
			return nil
		}
		file, jobIDs = writeBatch(t, track(2))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{2}, out.ImportingJobIDs)
		require.Contains(t, wh.tables, "TRACKS")
	})

	t.Run("a manager rebuilt mid-import keeps polling the import instead of failing it", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(1), track(2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))

		// batchrouter rebuilds the manager when the destination's config changes; the process keeps running.
		rebuilt := newTestManagerV2(t, api, wh, stats.NOP, conf, withState(m.state))
		require.True(t, poll(rebuilt, importID).InProgress)
		require.Equal(t, 1, api.opens, "nothing reopened")
		api.commit()
		require.False(t, poll(rebuilt, importID).HasFailed)
		require.Len(t, api.committedRows("TRACKS"), 2)
	})

	t.Run("cached schemas expire, so a column dropped outside RudderStack is added back", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		now := time.Now()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withClock(func() time.Time { return now }))
		file, jobIDs := writeBatch(t, track(1))
		upload(m, file, jobIDs)

		delete(wh.tables["TRACKS"], "EVENT") // dropped by the customer: HP would silently drop the field
		file, jobIDs = writeBatch(t, track(2))
		upload(m, file, jobIDs)
		require.Empty(t, wh.addedColumns, "within the TTL the cache is trusted")

		now = now.Add(11*time.Hour + 59*time.Minute)
		file, jobIDs = writeBatch(t, track(3))
		upload(m, file, jobIDs)
		require.Empty(t, wh.addedColumns, "the cache is trusted for 12 hours, as the warehouse's schema cache is")

		now = now.Add(2 * time.Minute)
		file, jobIDs = writeBatch(t, track(4))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{4}, out.ImportingJobIDs)
		require.Equal(t, []string{"EVENT"}, wh.addedColumns)
	})

	t.Run("columns added by another pod at the same time don't fail the batch", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		wh.tables["TRACKS"] = maps.Clone(trackColumns)
		delete(wh.tables["TRACKS"], "TAGS")
		wh.addColumnsErr = errors.New("column already exists")
		session := &racingWarehouse{fakeWarehouse: wh, onAdd: func() { wh.tables["TRACKS"]["TAGS"] = "string" }}
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withWarehouseSession(func(*destConfig) warehouseSession { return session }))

		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{1}, out.ImportingJobIDs, out.AbortReason)
	})

	t.Run("a column of a type we can't map is kept, and its values go to discards", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		wh.tables["TRACKS"] = maps.Clone(trackColumns)
		wh.tables["TRACKS"]["LOCATION"] = unsupportedDataTypePrefix + `{"type":"GEOGRAPHY"}`
		e := track(1)
		e.columns = maps.Clone(trackColumns)
		e.columns["LOCATION"] = "string"
		e.data["LOCATION"] = "POINT(1 2)"
		file, jobIDs := writeBatch(t, e)
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{1}, out.ImportingJobIDs)
		require.Empty(t, wh.addedColumns, "an existing column is never added again")
		require.Equal(t, "LOCATION", api.appendsOf("RUDDER_DISCARDS")[0].rows[0]["COLUMN_NAME"])
	})

	t.Run("discards too large to send don't create an import for the discards channel", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		conf.Set("SnowpipeStreaming.maxBufferCapacity", 32*1024*1024)
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		wh.tables["TRACKS"] = maps.Clone(trackColumns)
		wh.tables["TRACKS"]["COUNT"] = "int"

		e := track(1)
		e.columns = maps.Clone(trackColumns)
		e.columns["COUNT"] = "string"
		e.data["COUNT"] = rand.String(7 * 1024 * 1024) // discarded from the row, but too large for the discards table
		file, jobIDs := writeBatch(t, e)
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{1}, out.ImportingJobIDs, "the row itself, without the value, is sent")

		_, infos := importIDOf(t, out)
		require.Len(t, infos, 1, "no import for discards that were never sent")
		require.Equal(t, "TRACKS", infos[0].Table)
		require.Empty(t, api.appendsOf("RUDDER_DISCARDS"))
	})

	t.Run("discards offsets are the discards channel's own sequence, so they grow even for a retried batch", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		wh.tables["TRACKS"] = maps.Clone(trackColumns)
		wh.tables["TRACKS"]["COUNT"] = "int"
		bad := func(jobID int64) testEvent {
			e := track(jobID)
			e.columns = maps.Clone(trackColumns)
			e.columns["COUNT"] = "string"
			e.data["COUNT"] = "many"
			return e
		}
		file, jobIDs := writeBatch(t, bad(100))
		upload(m, file, jobIDs)
		file, jobIDs = writeBatch(t, bad(50)) // e.g. a retry of jobs that failed earlier
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		require.Equal(t, "RUDDER_DISCARDS", infos[1].Table)
		require.Equal(t, "2", infos[1].Offset)
		require.Equal(t, "50", infos[0].Offset, "table channels keep job IDs as offsets")
	})

	t.Run("discards split across appends get one offset each, so Poll waits for the last", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withMaxChunkRawBytes(1)) // one row per append
		wh.tables["TRACKS"] = maps.Clone(trackColumns)
		wh.tables["TRACKS"]["COUNT"] = "int"
		var events []testEvent
		for jobID := int64(1); jobID <= 3; jobID++ {
			e := track(jobID)
			e.columns = maps.Clone(trackColumns)
			e.columns["COUNT"] = "string"
			e.data["COUNT"] = "many"
			events = append(events, e)
		}
		file, jobIDs := writeBatch(t, events...)
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		require.Equal(t, "RUDDER_DISCARDS", infos[1].Table)
		require.Equal(t, "3", infos[1].Offset)
		require.Equal(t, 3, infos[1].Count)

		appends := api.appendsOf("RUDDER_DISCARDS")
		require.Len(t, appends, 3)
		for i, a := range appends {
			require.Equal(t, strconv.Itoa(i+1), a.end, "each append has its own offset")
		}
	})

	t.Run("credentials or role refused on channel open abort the batch, as on the classic path", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		api.openErr = func(restapi.ChannelRef) error {
			return &restapi.APIError{StatusCode: http.StatusForbidden, Code: "ERR_ROLE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED"}
		}
		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.AbortJobIDs)
	})

	t.Run("transient errors on channel open fail the batch for a retry", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		api.openErr = func(restapi.ChannelRef) error {
			return &restapi.APIError{StatusCode: http.StatusServiceUnavailable}
		}
		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.FailedJobIDs)
	})

	t.Run("a table dropped or replaced mid-import fails the import at once instead of waiting for the stuck threshold", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, track(1))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))

		api.statusErr = &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodePipeDoesNotExist}
		res := poll(m, importID)
		require.False(t, res.InProgress)
		require.True(t, res.HasFailed)
	})

	t.Run("an invalid private key aborts the batch", func(t *testing.T) {
		m := newTestManagerV2(t, nil, newFakeWarehouse(), stats.NOP, nil) // the real REST client, given an invalid key
		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.AbortJobIDs)
		require.Contains(t, out.AbortReason, "creating snowflake client")
	})
}

// After a table is replaced or a column dropped outside RudderStack, a sign of it on the channel makes the next upload
// read the table's columns again, rather than trust the cached schema until it expires and lose the dropped fields.
func TestManagerV2ForgetsSchemaOfChangedTable(t *testing.T) {
	signals := map[string]func(api *fakeHP){
		"table gone": func(api *fakeHP) {
			api.statusErr = &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodeTableDoesNotExist}
		},
		"channel not found": func(api *fakeHP) { clear(api.channels) },
		"committed offset reset": func(api *fakeHP) {
			for _, ch := range api.channels {
				ch.offset, ch.pending, ch.committed = nil, nil, nil
			}
		},
	}
	for name, signal := range signals {
		t.Run(name, func(t *testing.T) {
			api, wh := newFakeHP(), newFakeWarehouse()
			m := newTestManagerV2(t, api, wh, stats.NOP, nil)
			file, jobIDs := writeBatch(t, track(1))
			importID, _ := importIDOf(t, upload(m, file, jobIDs))
			api.commit()
			require.False(t, poll(m, importID).HasFailed)

			file, jobIDs = writeBatch(t, track(2))
			importID, _ = importIDOf(t, upload(m, file, jobIDs))
			// CREATE OR REPLACE TABLE without one of the columns.
			delete(wh.tables["TRACKS"], "TAGS")
			signal(api)
			poll(m, importID)
			api.statusErr = nil

			reads := wh.columnReads
			file, jobIDs = writeBatch(t, track(3))
			out := upload(m, file, jobIDs)
			require.Equal(t, jobIDs, out.ImportingJobIDs)
			require.Greater(t, wh.columnReads, reads, "the table's columns are read again")
			require.Contains(t, wh.addedColumns, "TAGS")
			require.Contains(t, wh.tables["TRACKS"], "TAGS", "the dropped column is added back")
		})
	}

	t.Run("failed append", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, track(1))
		upload(m, file, jobIDs)

		delete(wh.tables["TRACKS"], "TAGS")
		api.appendErr = func(restapi.ChannelRef, int) error {
			return &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodeTableDoesNotExist}
		}
		file, jobIDs = writeBatch(t, track(2))
		require.Equal(t, jobIDs, upload(m, file, jobIDs).FailedJobIDs)
		api.appendErr = nil

		file, jobIDs = writeBatch(t, track(3))
		require.Equal(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Contains(t, wh.tables["TRACKS"], "TAGS", "the dropped column is added back")
	})
}

// When an append fails and its channel can't be reopened, it may still have landed, only its response lost. Its jobs
// then stay importing, the import ending at its end offset: if Snowflake commits it, the whole import landed.
func TestManagerV2UnconfirmedAppend(t *testing.T) {
	setup := func(t *testing.T) (m *ManagerV2, api *fakeHP, importID string) {
		t.Helper()
		api = newFakeHP()
		m = newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, config.New(), withMaxChunkRawBytes(1)) // one row per chunk
		api.appendErr = func(ref restapi.ChannelRef, n int) error {
			if n != 3 {
				return nil
			}
			// Chunk 2 (job 3) lands, but its response is lost, and the reopen that follows fails.
			ch := api.channels[api.key(ref)]
			ch.pending = append(ch.pending, fakeAppend{start: "3", end: "3"})
			ch.rowSeq++
			api.openErr = func(restapi.ChannelRef) error {
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable}
			}
			return &restapi.APIError{StatusCode: http.StatusGatewayTimeout, Message: "timeout"}
		}
		file, jobIDs := writeBatch(t, track(1), track(2), track(3), track(4))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{1, 2, 3}, out.ImportingJobIDs, "job 3 may have landed: it isn't failed until poll knows")
		require.Equal(t, []int64{4}, out.FailedJobIDs, "job 4 was never sent")
		importID, infos := importIDOf(t, out)
		require.Equal(t, "3", infos[0].Offset)
		require.True(t, m.state.channels[tableKey("TRACKS")].isBroken)

		api.appendErr, api.openErr = nil, nil
		api.commit() // the committed offset is now 3, chunk 2's end offset
		return m, api, importID
	}
	succeeded := func(t *testing.T, m *ManagerV2, res common.PollStatusResponse) {
		t.Helper()
		require.False(t, res.InProgress, "confirmed at once, not after the stuck threshold")
		require.True(t, res.Complete)
		require.False(t, res.HasFailed, "jobs 1 and 2 landed: retrying them would duplicate them")
		require.Empty(t, m.state.polled, "the batch settled")
	}

	t.Run("at the next poll", func(t *testing.T) {
		m, api, importID := setup(t)
		opens := api.opens
		succeeded(t, m, poll(m, importID))
		require.Equal(t, opens, api.opens, "nothing reopened")
	})

	t.Run("after a restart", func(t *testing.T) {
		_, api, importID := setup(t)
		restarted := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, config.New())
		succeeded(t, restarted, poll(restarted, importID))
	})
}

// An import aborted for rows Snowflake rejected stays aborted until its batch is settled and the next one uploaded,
// whatever happens to the manager or the channel in between.
func TestManagerV2RejectionsUntilTheBatchSettles(t *testing.T) {
	t.Run("a manager rebuilt mid-batch keeps the abort", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		page := track(2)
		page.table = "PAGES"
		file, jobIDs := writeBatch(t, track(1), page)
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commitTable("TRACKS", 1)
		rejectRows(api, "1")
		require.True(t, poll(m, importID).InProgress, "TRACKS is aborted, PAGES not committed yet")

		// batchrouter rebuilds the manager when the destination's config changes.
		rebuilt := newTestManagerV2(t, api, wh, stats.NOP, conf, withState(m.state))
		api.commit()
		res := poll(rebuilt, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, rebuilt, file, jobIDs, res.FailedJobParameters)
		require.Equal(t, []int64{1}, st.Metadata.AbortedKeys, "the rejected rows aren't silently lost")
		require.Equal(t, []int64{2}, st.Metadata.SucceededKeys)
	})

	t.Run("a poll repeated after the batch settled still aborts", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, track(1), track(2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		rejectRows(api, "2")
		require.True(t, poll(m, importID).HasFailed)

		// e.g. batchrouter failed to write the jobs' statuses, and polls the import again.
		res := poll(m, importID)
		require.True(t, res.HasFailed)
		require.ElementsMatch(t, jobIDs, uploadStats(t, m, file, jobIDs, res.FailedJobParameters).Metadata.AbortedKeys)

		// The next upload starts afresh: the earlier rejections don't concern its import.
		file, jobIDs = writeBatch(t, track(3))
		importID, _ = importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		require.False(t, poll(m, importID).HasFailed)
	})

	t.Run("an import found committed when poll reopens its channel is aborted for rows rejected before", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		now := time.Now()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withClock(func() time.Time { return now }))
		file, jobIDs := writeBatch(t, track(1), track(2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		rejectRows(api, "2")
		require.True(t, poll(m, importID).InProgress, "the rejection is recorded, the rows aren't committed yet")

		// Past the stuck threshold, the import fails and its channel is reopened; the rows commit just before.
		now = now.Add(16 * time.Minute)
		api.openErr = func(restapi.ChannelRef) error {
			for _, ch := range api.channels {
				api.commitN(ch, len(ch.pending))
			}
			return nil
		}
		res := poll(m, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.ElementsMatch(t, jobIDs, st.Metadata.AbortedKeys)
		require.Empty(t, st.Metadata.SucceededKeys)
		require.Empty(t, st.Metadata.FailedKeys, "not retried: a retry would duplicate the rows that landed")
	})

	t.Run("a manager rebuilt mid-batch doesn't restart the stuck pipeline timer", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		now := time.Now()
		clock := withClock(func() time.Time { return now })
		m := newTestManagerV2(t, api, wh, stats.NOP, conf, clock)
		file, jobIDs := writeBatch(t, track(1))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.statusErr = errors.New("connection reset")
		require.True(t, poll(m, importID).InProgress)

		now = now.Add(16 * time.Minute)
		rebuilt := newTestManagerV2(t, api, wh, stats.NOP, conf, withState(m.state), clock)
		res := poll(rebuilt, importID)
		require.False(t, res.InProgress, "stuck since before the rebuild")
		require.True(t, res.HasFailed)
	})
}

// Upload: the SQL session.

// countedSessions opens sessions on a fake warehouse, recording each with the config it was opened for.
type countedSessions struct {
	wh       *fakeWarehouse
	mu       sync.Mutex
	sessions []*countedSession
}

type countedSession struct {
	*fakeWarehouse
	conf   destConfig
	closed atomic.Int32
}

func (c *countedSessions) open(conf *destConfig) warehouseSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := &countedSession{fakeWarehouse: c.wh, conf: *conf}
	c.sessions = append(c.sessions, s)
	return s
}

func (s *countedSession) Close(context.Context) { s.closed.Add(1) }

func (c *countedSessions) opened() []*countedSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*countedSession(nil), c.sessions...)
}

// uploadTo uploads one track event to the destination, with a table never seen before, so that the upload uses its SQL
// session, and checks that it went through.
func uploadTo(t *testing.T, m *ManagerV2, destination *backendconfig.DestinationT, table string, jobID int64) {
	t.Helper()
	e := tableEvent(table, jobID)
	file, jobIDs := writeBatch(t, e)
	out := m.Upload(context.Background(), &common.AsyncUploadInput{ImportingJobIDs: jobIDs, FileName: file, Destination: destination})
	require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
}

func newSessionTestManager(t *testing.T, sessions *countedSessions, state *hpState, conf *config.Config) *ManagerV2 {
	t.Helper()
	return newTestManagerV2(t, newFakeHP(), sessions.wh, stats.NOP, conf, withWarehouseSession(sessions.open), withState(state))
}

func TestUploadSession(t *testing.T) {
	t.Run("each upload opens its own session and closes it once done", func(t *testing.T) {
		sessions := &countedSessions{wh: newFakeWarehouse()}
		m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil)
		uploadTo(t, m, testHPDestination, "TRACKS", 1)
		uploadTo(t, m, testHPDestination, "PAGES", 2)
		opened := sessions.opened()
		require.Len(t, opened, 2)
		require.EqualValues(t, 1, opened[0].closed.Load())
		require.EqualValues(t, 1, opened[1].closed.Load())
	})

	t.Run("is opened with the upload's credentials", func(t *testing.T) {
		sessions := &countedSessions{wh: newFakeWarehouse()}
		m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil)
		rotated := *testHPDestination
		rotated.Config = maps.Clone(testHPDestination.Config)
		rotated.Config["privateKey"] = "a rotated key"
		uploadTo(t, m, &rotated, "PAGES", 1)
		require.Equal(t, "a rotated key", sessions.opened()[0].conf.PrivateKey)
	})
}

// Upload: tables sent one at a time, whole, with their discards.

// inflightHP counts the appends in flight.
type inflightHP struct {
	*fakeHP
	inflight, max atomic.Int64
}

func (f *inflightHP) AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	n := f.inflight.Add(1)
	defer f.inflight.Add(-1)
	for m := f.max.Load(); n > m && !f.max.CompareAndSwap(m, n); m = f.max.Load() {
	}
	return f.fakeHP.AppendRows(ctx, ref, req)
}

func TestUploadSendsTablesOneAtATime(t *testing.T) {
	tables := []string{"TRACKS", "PAGES", "SCREENS", "IDENTIFIES"}
	batch := func() []testEvent {
		var events []testEvent
		for i, table := range tables {
			events = append(events, tableEvent(table, int64(i+1)), tableEvent(table, int64(i+11)))
		}
		return events
	}

	t.Run("tables are sent one at a time, each on its own channel, in the tables' order", func(t *testing.T) {
		api := &inflightHP{fakeHP: newFakeHP()}
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil)

		file, jobIDs := writeBatch(t, batch()...)
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		require.EqualValues(t, 1, api.max.Load())

		_, infos := importIDOf(t, out)
		require.Len(t, infos, len(tables))
		for i, table := range tables {
			appends := api.appendsOf(table)
			require.Len(t, appends, 1, table)
			require.Len(t, appends[0].rows, 2, table)
			require.Equal(t, table, infos[i].Table, "imports keep the tables' order")
			require.Equal(t, appends[0].end, infos[i].Offset, table)
		}
	})

	t.Run("a failed append fails only its table, and the reopened channel is kept for the next upload", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil)

		file, jobIDs := writeBatch(t, batch()...)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		before := m.state.channels[tableKey("PAGES")]
		require.NotNil(t, before)

		api.appendErr = func(ref restapi.ChannelRef, _ int) error {
			if strings.HasPrefix(ref.Pipe, "PAGES") {
				return errors.New("append refused")
			}
			return nil
		}
		var events []testEvent
		for i, table := range tables {
			events = append(events, tableEvent(table, int64(i+21)))
		}
		file, jobIDs = writeBatch(t, events...)
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{22}, out.FailedJobIDs, "only PAGES' job failed")
		require.ElementsMatch(t, []int64{21, 23, 24}, out.ImportingJobIDs)

		after := m.state.channels[tableKey("PAGES")]
		require.NotNil(t, after)
		require.NotSame(t, before, after, "the channel reopened while sending is recorded afterwards")
	})
}

func TestUploadSendsWholeTables(t *testing.T) {
	// Above the classic path's 24 MB per table and batch: HP sends it all, across as many appends as it needs.
	api := newFakeHP()
	m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil) // no line limit to raise: HP reads lines of any size
	var events []testEvent
	for jobID := int64(1); jobID <= 4; jobID++ { // 40 MB: above SnowpipeStreaming.HP.maxChunkRawBytesInMB too
		e := tableEvent("TRACKS", jobID)
		e.data["EVENT"] = strings.Repeat("x", 10*1024*1024)
		events = append(events, e)
	}
	file, jobIDs := writeBatch(t, events...)
	out := upload(m, file, jobIDs)
	require.Empty(t, out.FailedJobIDs, "nothing is left for the next batch: %s", out.FailedReason)
	require.Empty(t, out.AbortJobIDs, out.AbortReason)
	require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
	require.Greater(t, len(api.appendsOf("TRACKS")), 1, "split across appends")
}

func TestUploadAbortsOnlyEventsTooLargeForARequest(t *testing.T) {
	api := newFakeHP()
	m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil)
	big := tableEvent("TRACKS", 2)
	big.data["EVENT"] = hex.EncodeToString(randomBytes(6 * 1024 * 1024)) // 12 MB of hex: over 4 MB even compressed
	file, jobIDs := writeBatch(t, tableEvent("TRACKS", 1), big, tableEvent("PAGES", 3))
	out := upload(m, file, jobIDs)
	require.Equal(t, []int64{2}, out.AbortJobIDs, "the oversized event alone")
	require.ElementsMatch(t, []int64{1, 3}, out.ImportingJobIDs, "the rest of the batch goes through")
}

func TestUploadSendsAllDiscardsTogether(t *testing.T) {
	misfit := func(table string, jobID int64) testEvent {
		e := tableEvent(table, jobID)
		e.columns["COUNT"] = "string"
		e.data["COUNT"] = "many"
		return e
	}
	newWarehouse := func() *fakeWarehouse {
		wh := newFakeWarehouse()
		for _, table := range []string{"TRACKS", "PAGES"} {
			wh.tables[table] = maps.Clone(trackColumns)
			wh.tables[table]["COUNT"] = "int"
		}
		wh.tables["SCREENS"] = maps.Clone(trackColumns)
		return wh
	}

	t.Run("every table's discards go in one send, before any rows", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newWarehouse(), stats.NOP, nil)
		file, jobIDs := writeBatch(t, misfit("TRACKS", 1), misfit("PAGES", 2), tableEvent("SCREENS", 3))
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
		discards := api.appendsOf("RUDDER_DISCARDS")
		require.Len(t, discards, 1, "one append for both tables' discards")
		require.True(t, strings.HasPrefix(api.order[0], "RUDDER_DISCARDS"), "discards are appended before any rows: %v", api.order)
		require.Len(t, discards[0].rows, 2)
		_, infos := importIDOf(t, out)
		require.Equal(t, "RUDDER_DISCARDS", infos[len(infos)-1].Table, "one discards import")
		require.Equal(t, 2, infos[len(infos)-1].Count)
	})

	t.Run("if the discards can't be sent, only the tables with discards fail", func(t *testing.T) {
		api := newFakeHP()
		api.appendErr = func(ref restapi.ChannelRef, _ int) error {
			if strings.HasPrefix(ref.Pipe, "RUDDER_DISCARDS") {
				return errors.New("append refused")
			}
			return nil
		}
		m := newTestManagerV2(t, api, newWarehouse(), stats.NOP, nil)
		file, jobIDs := writeBatch(t, misfit("TRACKS", 1), misfit("PAGES", 2), tableEvent("SCREENS", 3))
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, []int64{1, 2}, out.FailedJobIDs)
		require.Equal(t, []int64{3}, out.ImportingJobIDs, "SCREENS had no discards")
		require.Empty(t, api.appendsOf("TRACKS"), "no rows sent for tables whose discards failed")
	})

	t.Run("an error the discards table would abort on fails the tables with discards instead", func(t *testing.T) {
		api := newFakeHP()
		api.openErr = func(ref restapi.ChannelRef) error {
			if strings.HasPrefix(ref.Pipe, "RUDDER_DISCARDS") {
				return &restapi.APIError{StatusCode: http.StatusForbidden, Code: "ERR_ROLE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED"}
			}
			return nil
		}
		m := newTestManagerV2(t, api, newWarehouse(), stats.NOP, nil)
		file, jobIDs := writeBatch(t, misfit("TRACKS", 1), misfit("PAGES", 2), tableEvent("SCREENS", 3))
		out := upload(m, file, jobIDs)
		require.Empty(t, out.AbortJobIDs)
		require.ElementsMatch(t, []int64{1, 2}, out.FailedJobIDs)
		require.Equal(t, []int64{3}, out.ImportingJobIDs, "SCREENS had no discards")
	})
}

// Upload: compression and chunking of a table's rows.

// TestManagerV2_newChunker_compressionLevel checks that SnowpipeStreaming.HP.compressionLevel picks the level chunks are
// compressed at, and that a value that names no level falls back to the default one.
func TestManagerV2_newChunker_compressionLevel(t *testing.T) {
	rows := make([][]byte, 200)
	for i := range rows {
		rows[i] = []byte(`{"ID":"id-` + strconv.Itoa(i) + `","EVENT":"clicked","CONTEXT":{"ip":"1.2.3.4","library":"rudder"}}`)
	}
	bodyAt := func(t *testing.T, c *restapi.Chunker) []byte {
		t.Helper()
		chunks, oversized := c.Chunk(rows)
		require.Empty(t, oversized)
		require.Len(t, chunks, 1)
		return chunks[0].Body
	}
	reference := func(t *testing.T, level zstd.EncoderLevel) []byte {
		t.Helper()
		return bodyAt(t, restapi.NewChunker(16<<20, restapi.WithCompressionLevel(level)))
	}
	for _, tc := range []struct {
		name, value string
		want        zstd.EncoderLevel
	}{
		{name: "unset", value: "", want: restapi.DefaultCompressionLevel},
		{name: "fastest", value: "fastest", want: zstd.SpeedFastest},
		{name: "default", value: "default", want: zstd.SpeedDefault},
		{name: "better", value: "better", want: zstd.SpeedBetterCompression},
		{name: "best", value: "best", want: zstd.SpeedBestCompression},
		{name: "invalid falls back to the default", value: "ultra", want: restapi.DefaultCompressionLevel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conf := config.New()
			if tc.value != "" {
				conf.Set("SnowpipeStreaming.HP.compressionLevel", tc.value)
			}
			m := newTestManagerV2(t, newFakeHP(), newFakeWarehouse(), stats.NOP, conf)
			require.Equal(t, reference(t, tc.want), bodyAt(t, m.newChunker(0)))
		})
	}
	require.NotEqual(t, reference(t, zstd.SpeedFastest), reference(t, zstd.SpeedBestCompression), "the levels are told apart")

	t.Run("an invalid level is warned about once per value, not once per table", func(t *testing.T) {
		conf := config.New()
		conf.Set("SnowpipeStreaming.HP.compressionLevel", "ultra")
		m := newTestManagerV2(t, newFakeHP(), newFakeWarehouse(), stats.NOP, conf)
		warnings := &warnCounter{Logger: logger.NOP}
		m.logger = warnings
		for range 3 {
			m.newChunker(0)
		}
		require.EqualValues(t, 1, warnings.n.Load())
		conf.Set("SnowpipeStreaming.HP.compressionLevel", "fastest")
		m.newChunker(0)
		conf.Set("SnowpipeStreaming.HP.compressionLevel", "turbo")
		m.newChunker(0)
		m.newChunker(0)
		require.EqualValues(t, 2, warnings.n.Load(), "a new invalid value is warned about")
	})
}

// TestAppendRows_chunkRatio checks that a channel keeps the compression ratio of the rows sent on it, for the next
// upload's chunks to be cut from it, and that a reopened channel takes it over.
func TestAppendRows_chunkRatio(t *testing.T) {
	m := newChunkTestManager(t, &discardingAPI{}, 0)
	ch := newTestChannel()
	sendTableRows(t, m, ch, realisticTableEvents(2000, 5, 1))
	require.InDelta(t, 0.15, ch.chunkRatio, 0.05, "about what realistic rows compress to")

	reopened, err := m.tableChannel(context.Background(), newFakeWarehouse(), &destConfig{Database: "OTHER", Namespace: "NS"}, "TRACKS", nil, ch)
	require.NoError(t, err)
	require.NotSame(t, ch, reopened)
	require.Equal(t, ch.chunkRatio, reopened.chunkRatio)
}

var updateGolden = flag.Bool("update-golden", false, "rewrite testdata/hp_appends_golden.json from the current implementation")

// realisticColumns are the columns of [realisticTableData], uuid_ts aside: its events hold their own.
var realisticColumns = map[string]string{
	"ID": "string", "ANONYMOUS_ID": "string", "USER_ID": "string", "EVENT": "string", "EVENT_TEXT": "string",
	"TIMESTAMP": "datetime", "ORIGINAL_TIMESTAMP": "datetime", "SENT_AT": "datetime", "RECEIVED_AT": "datetime",
	"CONTEXT_IP": "string", "CONTEXT_USER_AGENT": "string", "CONTEXT_LOCALE": "string", "CONTEXT_LIBRARY_NAME": "string",
	"CONTEXT_LIBRARY_VERSION": "string", "CONTEXT_PAGE_URL": "string", "CONTEXT_PAGE_TITLE": "string",
	"CONTEXT_PAGE_REFERRER": "string", "CONTEXT_SESSION_ID": "int", "CONTEXT_TRAITS": "json", "PROPERTIES": "json",
	"REVENUE": "float", "QUANTITY": "int", "IS_MOBILE": "boolean", "CHANNEL": "string", "COUPON": "string",
	"CONTEXT_CTX": "string",
}

// realisticTableEvents returns n track-like events of the TRACKS table of about 1 KB with varied fields: see
// [realisticTableData]. Job IDs start at firstJobID and increase by one.
func realisticTableEvents(n int, seed uint64, firstJobID int64) []*event {
	return testHPEvents("TRACKS", realisticColumns, firstJobID, realisticTableData(n, seed))
}

// realisticTableData returns the data of n track-like events of about 1 KB with varied fields: strings, numbers,
// booleans, nulls, native JSON in a json column and JSON text in another.
func realisticTableData(n int, seed uint64) []map[string]any {
	r := mrand.New(mrand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	names := []string{"Product Viewed", "Product Added", "Checkout Started", "Order Completed", "Signed Up", "Page Viewed", "Search Performed", "Cart Viewed", "Coupon Applied", "Product Removed", "Payment Info Entered", "Promotion Clicked"}
	agents := []string{
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36 Edg/125.0.0.0",
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1",
		"Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.6478.71 Mobile Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64; rv:127.0) Gecko/20100101 Firefox/127.0",
	}
	paths := []string{"products", "collections/summer", "cart", "checkout", "search", "account/orders", "blog/how-to-choose", "deals"}
	sources := []string{"google", "newsletter", "facebook", "direct", "bing", "partner"}
	plans := []string{"free", "pro", "team", "enterprise"}
	locales := []string{"en-US", "en-GB", "de-DE", "fr-FR", "es-ES", "pt-BR", "ja-JP"}
	base := time.Date(2026, 11, 3, 9, 0, 0, 0, time.UTC)
	hexOf := func(n int) string {
		b := make([]byte, n/2)
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		return hex.EncodeToString(b)
	}
	uuid := func() string {
		h := hexOf(32)
		return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
	}
	events := make([]map[string]any, n)
	for i := range events {
		ts := base.Add(time.Duration(i) * 37 * time.Millisecond)
		userID := "user-" + strconv.Itoa(r.IntN(n/4+1))
		data := map[string]any{
			"ID":                      uuid(),
			"ANONYMOUS_ID":            uuid(),
			"USER_ID":                 userID,
			"EVENT":                   names[r.IntN(len(names))],
			"EVENT_TEXT":              names[r.IntN(len(names))],
			"TIMESTAMP":               ts.Format(time.RFC3339Nano),
			"ORIGINAL_TIMESTAMP":      ts.Add(-time.Duration(r.IntN(2000)) * time.Millisecond).Format(time.RFC3339Nano),
			"SENT_AT":                 ts.Add(-time.Duration(r.IntN(500)) * time.Millisecond).Format(time.RFC3339Nano),
			"RECEIVED_AT":             ts.Add(time.Duration(r.IntN(900)) * time.Millisecond).Format(time.RFC3339Nano),
			"UUID_TS":                 ts.Add(2 * time.Second).Format(time.RFC3339Nano),
			"CONTEXT_IP":              fmt.Sprintf("%d.%d.%d.%d", r.IntN(223)+1, r.IntN(256), r.IntN(256), r.IntN(256)),
			"CONTEXT_USER_AGENT":      agents[r.IntN(len(agents))],
			"CONTEXT_LOCALE":          locales[r.IntN(len(locales))],
			"CONTEXT_LIBRARY_NAME":    "RudderLabs JavaScript SDK",
			"CONTEXT_LIBRARY_VERSION": "3.7." + strconv.Itoa(r.IntN(20)),
			"CONTEXT_PAGE_URL":        "https://www.example.com/" + paths[r.IntN(len(paths))] + "?utm_source=" + sources[r.IntN(len(sources))] + "&ref=" + hexOf(12),
			"CONTEXT_PAGE_TITLE":      "Example Store - " + names[r.IntN(len(names))],
			"CONTEXT_PAGE_REFERRER":   "https://www." + sources[r.IntN(len(sources))] + ".com/",
			"CONTEXT_SESSION_ID":      float64(1730620800000 + r.IntN(1_000_000)),
			"CONTEXT_TRAITS": map[string]any{
				"email": userID + "@example.com",
				"plan":  plans[r.IntN(len(plans))],
				"age":   float64(18 + r.IntN(60)),
			},
			"PROPERTIES":  fmt.Sprintf(`{"sku":"SKU-%s","price":%.2f,"currency":"USD","quantity":%d,"category":%q}`, hexOf(8), r.Float64()*200, 1+r.IntN(5), paths[r.IntN(len(paths))]),
			"REVENUE":     math.Round(r.Float64()*20000) / 100,
			"QUANTITY":    float64(1 + r.IntN(9)),
			"IS_MOBILE":   r.IntN(2) == 0,
			"CHANNEL":     "web",
			"COUPON":      nil,
			"CONTEXT_CTX": `{"campaign":{"name":"` + sources[r.IntN(len(sources))] + `-q4","medium":"cpc"}}`,
		}
		if r.IntN(3) == 0 {
			data["COUPON"] = "SAVE" + strconv.Itoa(5*(1+r.IntN(6)))
		}
		events[i] = data
	}
	return events
}

// incompressibleTableEvents returns n events whose payload is size random base64 characters: zstd shrinks them by about
// a quarter only, so a full chunk of them compresses above the 4 MB request limit.
func incompressibleTableEvents(n, size int, seed uint64, firstJobID int64) []*event {
	return testHPEvents("TRACKS", map[string]string{"ID": "string", "PAYLOAD": "string"}, firstJobID, incompressibleTableData(n, size, seed))
}

func incompressibleTableData(n, size int, seed uint64) []map[string]any {
	r := mrand.New(mrand.NewPCG(seed, ^seed))
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	events := make([]map[string]any, n)
	for i := range events {
		b := make([]byte, size)
		for j := range b {
			b[j] = alphabet[r.IntN(len(alphabet))]
		}
		events[i] = map[string]any{"ID": "id-" + strconv.Itoa(i), "PAYLOAD": string(b)}
	}
	return events
}

// testHPEvents returns events of the table of the given columns, with the given data, as reading their batch file
// returns them, uuid_ts set to testUUIDTS. Job IDs start at firstJobID and increase by one.
func testHPEvents(table string, columns map[string]string, firstJobID int64, data []map[string]any) []*event {
	events := make([]*event, len(data))
	for i, d := range data {
		raw, err := jsonrs.Marshal(d)
		if err != nil {
			panic(err)
		}
		e := &event{}
		e.Message.Metadata.Table, e.Message.Metadata.Columns, e.Metadata.JobID = table, columns, firstJobID+int64(i)
		e.Message.Data, e.dataErr = decodeData(raw)
		e.setUUIDTimestamp(testUUIDTS)
		events[i] = e
	}
	return events
}

// testUUIDTS is the time the batches of the tests that send tables without an upload were read.
const testUUIDTS = "2026-11-03T09:00:05.000Z"

// preparedInfo returns the table of the events, prepared as Upload prepares it against the schema of the events'
// columns.
func preparedInfo(tb testing.TB, m *ManagerV2, events []*event) *uploadInfo {
	tb.Helper()
	info := &uploadInfo{tableName: "TRACKS", events: events, jobIDs: jobIDsOf(events)}
	m.prepareEvents(info, schemaFromEvents(events))
	return info
}

// recordedAppend is an append as Snowflake receives it: its offsets, and its rows after decompression.
type recordedAppend struct {
	Start, End string
	Rows       [][]byte // without their newline
}

// recordingAPI records the appends it accepts. The failAt-th append fails; the channel reopened after it reports the
// given committed offset, or fails to open when reopenErr is set.
type recordingAPI struct {
	t         testing.TB
	mu        sync.Mutex
	dec       *zstd.Decoder
	appends   []recordedAppend
	maxBody   int
	failAt    int
	calls     int
	committed *string
	reopenErr error
}

func newRecordingAPI(t testing.TB) *recordingAPI {
	dec, err := zstd.NewReader(nil)
	require.NoError(t, err)
	t.Cleanup(dec.Close)
	return &recordingAPI{t: t, dec: dec}
}

func (a *recordingAPI) OpenChannel(_ context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	if a.reopenErr != nil {
		return nil, a.reopenErr
	}
	return &restapi.OpenChannelResponse{
		NextContinuationToken: "reopened",
		ChannelStatus:         restapi.ChannelStatus{ChannelName: ref.Channel, ChannelStatusCode: restapi.ChannelStatusSuccess, LastCommittedOffsetToken: a.committed},
	}, nil
}

func (a *recordingAPI) AppendRows(_ context.Context, _ restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.calls == a.failAt {
		return nil, errors.New("append failed")
	}
	a.maxBody = max(a.maxBody, len(req.Body))
	raw, err := a.dec.DecodeAll(req.Body, nil)
	if err != nil {
		return nil, err
	}
	rows := bytes.Split(raw, []byte("\n"))
	require.Empty(a.t, rows[len(rows)-1], "every row ends with a newline")
	a.appends = append(a.appends, recordedAppend{Start: req.StartOffsetToken, End: req.EndOffsetToken, Rows: rows[:len(rows)-1]})
	return &restapi.AppendRowsResponse{NextContinuationToken: "t" + strconv.Itoa(a.calls)}, nil
}

func (*recordingAPI) BulkChannelStatus(context.Context, restapi.PipeRef, []string) (map[string]restapi.ChannelStatus, error) {
	return map[string]restapi.ChannelStatus{}, nil
}

// goldenOutcome is what Snowflake receives for one table, whatever the chunks the rows were sent in, and what the
// upload reports for its jobs. Job IDs are listed as ranges, e.g. "1-99,101".
type goldenOutcome struct {
	RowsSent     int    `json:"rowsSent"`
	RowsSHA256   string `json:"rowsSha256"` // of every row sent, in order, each followed by a newline
	SentJobIDs   string `json:"sentJobIds"` // of every row sent, in order
	FirstRow     string `json:"firstRow"`   // the first row sent, in full
	Importing    string `json:"importing"`
	Failed       string `json:"failed"`
	FailedReason string `json:"failedReason"`
	Aborted      string `json:"aborted"`
	AbortReason  string `json:"abortReason"`
	ImportOffset string `json:"importOffset,omitempty"`
	ImportCount  int    `json:"importCount,omitempty"`
	Reopened     bool   `json:"reopened"`
}

// jobRanges lists job IDs as ranges of consecutive IDs, in their order.
func jobRanges(ids []int64) string {
	var b strings.Builder
	for i := 0; i < len(ids); {
		j := i
		for j+1 < len(ids) && ids[j+1] == ids[j]+1 {
			j++
		}
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(ids[i], 10))
		if j > i {
			b.WriteString("-" + strconv.FormatInt(ids[j], 10))
		}
		i = j + 1
	}
	return b.String()
}

type chunkScenario struct {
	name        string
	maxChunkRaw int
	events      func() []*event
	failAt      int // the append that fails, from 1; 0 for none
	committed   func(appends []recordedAppend) *string
	reopenErr   error
}

func chunkScenarios() []chunkScenario {
	withUnmarshalable := func() []*event {
		data := realisticTableData(3000, 7)
		for _, i := range []int{0, 17, 1500, 2999} {
			data[i]["REVENUE"] = json.RawMessage(`1e400`) // valid JSON, but no float64: can't be decoded
		}
		return testHPEvents("TRACKS", realisticColumns, 1000, data)
	}
	withOversized := func() []*event {
		data := realisticTableData(400, 11)
		big := incompressibleTableData(2, 6_000_000, 13) // over 4 MB even compressed
		data[150]["PAYLOAD"] = big[0]["PAYLOAD"]
		data[390]["PAYLOAD"] = big[1]["PAYLOAD"]
		return testHPEvents("TRACKS", realisticColumns, 5000, data)
	}
	committedEndOf := func(i int) func([]recordedAppend) *string {
		return func(appends []recordedAppend) *string { return &appends[i].End }
	}
	return []chunkScenario{
		{name: "realistic, several chunks", maxChunkRaw: 1 << 20, events: func() []*event { return realisticTableEvents(20_000, 1, 1) }},
		{name: "realistic, default chunk size", maxChunkRaw: 0, events: func() []*event { return realisticTableEvents(20_000, 2, 1) }},
		{name: "unmarshalable events are aborted", maxChunkRaw: 256 << 10, events: withUnmarshalable},
		{name: "unmarshalable events are aborted after a failed append", maxChunkRaw: 256 << 10, events: withUnmarshalable, failAt: 2},
		{name: "oversized events are aborted", maxChunkRaw: 64 << 10, events: withOversized},
		{name: "oversized events after a failed append are still aborted", maxChunkRaw: 64 << 10, events: withOversized, failAt: 3},
		{
			name: "failed append, chunks before it landed", maxChunkRaw: 128 << 10,
			events: func() []*event { return realisticTableEvents(2000, 3, 100) }, failAt: 4, committed: committedEndOf(1),
		},
		{
			name: "failed append, nothing landed", maxChunkRaw: 128 << 10,
			events: func() []*event { return realisticTableEvents(2000, 3, 100) }, failAt: 4,
		},
		{
			name: "failed append, channel can't be reopened", maxChunkRaw: 128 << 10,
			events: func() []*event { return realisticTableEvents(2000, 3, 100) }, failAt: 4, reopenErr: errors.New("reopen failed"),
		},
		{
			name: "failed first append", maxChunkRaw: 128 << 10,
			events: func() []*event { return realisticTableEvents(500, 4, 100) }, failAt: 1,
		},
		{name: "incompressible rows, chunks split to fit", maxChunkRaw: 0, events: func() []*event { return incompressibleTableEvents(12_000, 1000, 5, 1) }},
	}
}

// sendTable sends a copy of one table's events on a fresh channel, as Upload does once the table is prepared.
func sendTable(t testing.TB, m *ManagerV2, events []*event) sentRows {
	t.Helper()
	res := sendTableRows(t, m, newTestChannel(), slices.Clone(events))
	return res
}

// newTestChannel returns an open channel of the TRACKS table that nothing was committed on.
func newTestChannel() *hpChannel {
	return &hpChannel{ref: restapi.ChannelRef{PipeRef: restapi.DefaultPipe("DB", "NS", "TRACKS"), Channel: "c"}, continuationToken: "t0"}
}

// sendTableRows does the TRACKS table's share of Upload: preparing it, duplicate detection and sending its rows on ch.
// It returns the outcome.
func sendTableRows(tb testing.TB, m *ManagerV2, ch *hpChannel, events []*event) sentRows {
	info := preparedInfo(tb, m, events)
	return m.sendRows(context.Background(), []*preparedTable{{info: info, ch: ch, log: m.tableLogger(info)}})[0]
}

// newChunkTestManager returns a manager that sends to api, compressing at most maxChunkRaw bytes per chunk attempt, or
// the configured default if maxChunkRaw is 0. Its client is api already, for tables to be sent without an upload.
func newChunkTestManager(t testing.TB, api hpAPI, maxChunkRaw int) *ManagerV2 {
	var opts []hpOpt
	if maxChunkRaw > 0 {
		opts = append(opts, withMaxChunkRawBytes(maxChunkRaw))
	}
	m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, opts...)
	m.api = api
	return m
}

func runChunkScenario(t *testing.T, sc chunkScenario) goldenOutcome {
	t.Helper()
	// A first pass with no failure tells which offsets the scenario's reopened channel reports.
	var committed *string
	if sc.committed != nil {
		probe := newRecordingAPI(t)
		sendTable(t, newChunkTestManager(t, probe, sc.maxChunkRaw), sc.events())
		committed = sc.committed(probe.appends)
	}
	api := newRecordingAPI(t)
	api.failAt, api.committed, api.reopenErr = sc.failAt, committed, sc.reopenErr
	sent := sendTable(t, newChunkTestManager(t, api, sc.maxChunkRaw), sc.events())

	// The chunks' invariants, whatever their boundaries: no body above the request limit, nothing appended after a
	// failed append, and the rows in job ID order, each chunk's offsets being the job IDs of its first and last row.
	// Each row is, byte for byte, what jsonrs.Marshal returns for its event.
	require.LessOrEqual(t, api.maxBody, 4_000_000, "no request body above Snowflake's limit")
	if sc.failAt > 0 {
		require.Equal(t, sc.failAt, api.calls, "nothing is appended after a failed append")
	}
	aborted := make(map[int64]bool, len(sent.abortedJobs))
	for _, id := range sent.abortedJobs {
		aborted[id] = true
	}
	var toSend []*event // the events whose rows are sent, in order, unless an append fails
	for _, e := range sc.events() {
		if !aborted[e.Metadata.JobID] {
			toSend = append(toSend, e)
		}
	}
	var (
		sentIDs []int64
		rows    = sha256.New()
		schema  = schemaFromEvents(toSend)
	)
	for i, a := range api.appends {
		require.NotEmpty(t, a.Rows)
		require.LessOrEqual(t, len(sentIDs)+len(a.Rows), len(toSend), "append %d holds rows that aren't to be sent", i)
		chunkEvents := toSend[len(sentIDs) : len(sentIDs)+len(a.Rows)]
		require.Equal(t, strconv.FormatInt(chunkEvents[0].Metadata.JobID, 10), a.Start, "append %d starts at its first row's job ID", i)
		require.Equal(t, strconv.FormatInt(chunkEvents[len(chunkEvents)-1].Metadata.JobID, 10), a.End, "append %d ends at its last row's job ID", i)
		for j, e := range chunkEvents {
			want := refRowOf(t, e, schema)
			require.Equal(t, string(want), string(a.Rows[j]), "row of job %d", e.Metadata.JobID)
			rows.Write(a.Rows[j])
			rows.Write([]byte("\n"))
			sentIDs = append(sentIDs, e.Metadata.JobID)
		}
	}
	if sc.failAt == 0 {
		require.Len(t, sentIDs, len(toSend), "every row is sent")
	}

	out := goldenOutcome{
		RowsSent: len(sentIDs), RowsSHA256: hex.EncodeToString(rows.Sum(nil)), SentJobIDs: jobRanges(sentIDs),
		Importing: jobRanges(sent.importingJobs), Failed: jobRanges(sent.failedJobs), FailedReason: sent.failedReason,
		Aborted: jobRanges(sent.abortedJobs), AbortReason: sent.abortReason, Reopened: sent.reopened != nil,
	}
	if len(api.appends) > 0 {
		out.FirstRow = string(api.appends[0].Rows[0])
	}
	if sent.imported != nil {
		out.ImportOffset, out.ImportCount = sent.imported.Offset, sent.imported.Count
	}
	return out
}

// TestSendRowsMatchesGolden pins what Snowflake receives for a table, and what the upload reports for its jobs, to the
// output of the implementation that marshalled and chunked every row of a table before its first append: the rows,
// their bytes and order, their job IDs, and the jobs' outcomes. Chunk boundaries aren't pinned, as chunks are cut by
// the compression ratio measured on the rows; their invariants are checked instead (see runChunkScenario). Where an
// append fails, which jobs stay importing depends on the boundaries, which the small chunk sizes of those scenarios fix.
func TestSendRowsMatchesGolden(t *testing.T) {
	path := filepath.Join("testdata", "hp_appends_golden.json")
	got := map[string]goldenOutcome{}
	for _, sc := range chunkScenarios() {
		got[sc.name] = runChunkScenario(t, sc)
	}
	if *updateGolden {
		b, err := jsonrs.MarshalIndent(got, "", "  ") // indented, so that a change shows in a diff
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, append(b, '\n'), 0o600))
		return
	}
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	var want map[string]goldenOutcome
	require.NoError(t, jsonrs.Unmarshal(b, &want))

	for _, sc := range chunkScenarios() {
		t.Run(sc.name, func(t *testing.T) {
			w, ok := want[sc.name]
			require.True(t, ok, "golden output for the scenario")
			require.Equal(t, w, got[sc.name])
		})
	}
}

// Upload benchmarks.

// BenchmarkReadEvents measures reading a batch file of 50,000 events of about 1 KB, as the high-performance path does.
func BenchmarkReadEvents(b *testing.B) {
	data := realisticTableData(50_000, 1)
	path, _ := writeBatch(b, lo.Map(data, func(d map[string]any, i int) testEvent {
		return testEvent{table: "TRACKS", jobID: int64(i + 1), columns: map[string]string{"ID": "string"}, data: d}
	})...)
	m := newChunkTestManager(b, &discardingAPI{}, 0)
	b.ReportAllocs()
	for b.Loop() {
		read, err := m.readBatch(path, len(data)) // as Upload reads its batch
		if err != nil || len(read) != len(data) {
			b.Fatal(err, len(read))
		}
	}
}

// realisticBatchColumns are the columns of the tables of [writeRealisticBatch], with their type in each table's schema.
var realisticBatchColumns = map[string]string{
	"ID": "string", "ANONYMOUS_ID": "string", "USER_ID": "string", "EVENT": "string", "EVENT_TEXT": "string",
	"CHANNEL": "string", "TIMESTAMP": "datetime", "ORIGINAL_TIMESTAMP": "datetime", "SENT_AT": "datetime",
	"RECEIVED_AT": "datetime", "UUID_TS": "datetime", "CONTEXT_IP": "string", "CONTEXT_REQUEST_IP": "string",
	"CONTEXT_USER_AGENT": "string", "CONTEXT_LOCALE": "string", "CONTEXT_TIMEZONE": "string",
	"CONTEXT_LIBRARY_NAME": "string", "CONTEXT_LIBRARY_VERSION": "string", "CONTEXT_PAGE_URL": "string",
	"CONTEXT_PAGE_PATH": "string", "CONTEXT_PAGE_TITLE": "string", "CONTEXT_PAGE_REFERRER": "string",
	"CONTEXT_PAGE_SEARCH": "string", "CONTEXT_SCREEN_WIDTH": "int", "CONTEXT_SCREEN_HEIGHT": "int",
	"CONTEXT_SCREEN_DENSITY": "float", "CONTEXT_SESSION_ID": "int", "CONTEXT_SESSION_START": "boolean",
	"CONTEXT_CAMPAIGN_NAME": "string", "CONTEXT_SOURCE_ID": "string", "CONTEXT_SOURCE_TYPE": "string",
	"CONTEXT_DESTINATION_ID": "string", "CONTEXT_TRAITS": "json", "PROPERTIES": "json", "PRODUCTS": "json",
	"TAGS": "string", "DESCRIPTION": "string", "REVENUE": "float", "QUANTITY": "int", "IS_MOBILE": "boolean",
	"COUPON": "string",
}

// writeRealisticBatch writes a batch file of n events of about 10 KB, of the given number of tables, as the processor
// writes them: canonical JSON, keys sorted. Each table has about 40 of [realisticBatchColumns], of mixed types: strings,
// with and without escapes, numbers, booleans, nulls, objects and arrays in json and other columns, JSON text in a json
// column, and uuid_ts left for the upload to fill. One event in a hundred has a float in an int column, which converts,
// and one in two hundred a string in an int column, which is discarded. It returns the file and each table's schema.
func writeRealisticBatch(tb testing.TB, n, tables int, seed uint64) (string, map[string]whutils.ModelTableSchema) {
	tb.Helper()
	r := mrand.New(mrand.NewPCG(seed, seed^0x51ed270b))
	hexOf := func(n int) string {
		b := make([]byte, n/2)
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		return hex.EncodeToString(b)
	}
	uuid := func() string {
		h := hexOf(32)
		return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
	}
	words := strings.Fields("lorem ipsum dolor sit amet consectetur adipiscing élit sed do eiusmod tempor incididunt ut labore et dolore magna aliqua <b>bold</b> \"quoted\" a&b 日本語 tab\there line\nbreak")
	text := func(size int) string {
		var sb strings.Builder
		for sb.Len() < size {
			sb.WriteString(words[r.IntN(len(words))])
			sb.WriteByte(' ')
		}
		return sb.String()
	}
	base := time.Date(2026, 11, 3, 9, 0, 0, 0, time.UTC)
	schemas := make(map[string]whutils.ModelTableSchema, tables)
	tableColumns := make([]map[string]string, tables)
	for k := range tables {
		columns := maps.Clone(realisticBatchColumns)
		// Tables differ a little: some lack a few of the columns.
		for i, col := range []string{"CONTEXT_CAMPAIGN_NAME", "CONTEXT_PAGE_SEARCH", "COUPON", "PRODUCTS", "CONTEXT_TIMEZONE"} {
			if k%(i+2) == 0 {
				delete(columns, col)
			}
		}
		table := fmt.Sprintf("TABLE_%03d", k)
		schemas[table] = whutils.ModelTableSchema(columns)
		tableColumns[k] = columns
	}
	var sb strings.Builder
	for i := range n {
		k := r.IntN(tables)
		columns := tableColumns[k]
		ts := base.Add(time.Duration(i) * 37 * time.Millisecond)
		userID := "user-" + strconv.Itoa(r.IntN(n/4+1))
		products := make([]any, 1+r.IntN(4))
		for p := range products {
			products[p] = map[string]any{"sku": "SKU-" + hexOf(8), "price": math.Round(r.Float64()*20000) / 100, "quantity": float64(1 + r.IntN(5)), "name": text(40)}
		}
		data := map[string]any{
			"ID": uuid(), "ANONYMOUS_ID": uuid(), "USER_ID": userID, "EVENT": text(12), "EVENT_TEXT": text(20), "CHANNEL": "web",
			"TIMESTAMP":               ts.Format(time.RFC3339Nano),
			"ORIGINAL_TIMESTAMP":      ts.Add(-time.Duration(r.IntN(2000)) * time.Millisecond).Format(time.RFC3339Nano),
			"SENT_AT":                 ts.Add(-time.Duration(r.IntN(500)) * time.Millisecond).Format(time.RFC3339Nano),
			"RECEIVED_AT":             ts.Add(time.Duration(r.IntN(900)) * time.Millisecond).Format(time.RFC3339Nano),
			"CONTEXT_IP":              fmt.Sprintf("%d.%d.%d.%d", r.IntN(223)+1, r.IntN(256), r.IntN(256), r.IntN(256)),
			"CONTEXT_REQUEST_IP":      fmt.Sprintf("10.%d.%d.%d", r.IntN(256), r.IntN(256), r.IntN(256)),
			"CONTEXT_USER_AGENT":      "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36 " + hexOf(16),
			"CONTEXT_LOCALE":          "en-US",
			"CONTEXT_TIMEZONE":        "Europe/Berlin",
			"CONTEXT_LIBRARY_NAME":    "RudderLabs JavaScript SDK",
			"CONTEXT_LIBRARY_VERSION": "3.7." + strconv.Itoa(r.IntN(20)),
			"CONTEXT_PAGE_URL":        "https://www.example.com/products/" + hexOf(12) + "?utm_source=google&utm_medium=cpc&ref=" + hexOf(24),
			"CONTEXT_PAGE_PATH":       "/products/" + hexOf(12),
			"CONTEXT_PAGE_TITLE":      "Example Store - " + text(30),
			"CONTEXT_PAGE_REFERRER":   "https://www.google.com/search?q=" + hexOf(20),
			"CONTEXT_PAGE_SEARCH":     "?utm_source=google&utm_medium=cpc",
			"CONTEXT_SCREEN_WIDTH":    float64(320 + r.IntN(3000)),
			"CONTEXT_SCREEN_HEIGHT":   float64(480 + r.IntN(2000)),
			"CONTEXT_SCREEN_DENSITY":  float64(1+r.IntN(3)) / 2,
			"CONTEXT_SESSION_ID":      float64(1730620800000 + r.IntN(1_000_000)),
			"CONTEXT_SESSION_START":   r.IntN(10) == 0,
			"CONTEXT_CAMPAIGN_NAME":   "partner-q4",
			"CONTEXT_SOURCE_ID":       hexOf(26),
			"CONTEXT_SOURCE_TYPE":     "Javascript",
			"CONTEXT_DESTINATION_ID":  hexOf(26),
			"CONTEXT_TRAITS": map[string]any{
				"email": userID + "@example.com", "plan": "pro", "age": float64(18 + r.IntN(60)), "name": text(30),
				"address": map[string]any{"city": "Berlin", "street": text(30), "zip": strconv.Itoa(10000 + r.IntN(89999))},
				"tags":    []any{"a", "b", float64(r.IntN(100))},
			},
			"PROPERTIES":  fmt.Sprintf(`{"sku":"SKU-%s","price":%.2f,"currency":"USD","description":%q,"items":[1,2,3]}`, hexOf(8), r.Float64()*200, text(2500)),
			"PRODUCTS":    products,
			"TAGS":        []any{text(10), text(10), float64(r.IntN(1000))},
			"DESCRIPTION": text(3000),
			"REVENUE":     math.Round(r.Float64()*20000) / 100,
			"QUANTITY":    float64(1 + r.IntN(9)),
			"IS_MOBILE":   r.IntN(2) == 0,
			"COUPON":      nil,
		}
		if r.IntN(3) == 0 {
			data["COUPON"] = "SAVE" + strconv.Itoa(5*(1+r.IntN(6)))
		}
		eventColumns := columns
		switch r.IntN(200) {
		case 0, 1: // a float in an int column: converted
			eventColumns = maps.Clone(columns)
			eventColumns["QUANTITY"] = "float"
			data["QUANTITY"] = 2.5
		case 2: // a string in an int column: discarded
			eventColumns = maps.Clone(columns)
			eventColumns["CONTEXT_SCREEN_WIDTH"] = "string"
			data["CONTEXT_SCREEN_WIDTH"] = "wide"
		}
		for col := range data {
			if _, ok := columns[col]; !ok {
				delete(data, col)
			}
		}
		line, err := jsonrs.Marshal(map[string]any{
			"message":  map[string]any{"metadata": map[string]any{"table": fmt.Sprintf("TABLE_%03d", k), "columns": eventColumns}, "data": data},
			"metadata": map[string]any{"job_id": int64(i + 1)},
		})
		require.NoError(tb, err)
		sb.Write(line)
		sb.WriteByte('\n')
	}
	path := filepath.Join(tb.TempDir(), "batch.txt")
	require.NoError(tb, os.WriteFile(path, []byte(sb.String()), 0o600))
	return path, schemas
}

// batchRows reads the batch file, groups its events by table and marshals every table's rows against its schema, as
// Upload does but for sending them. It returns how many rows it marshalled.
func batchRows(tb testing.TB, m *ManagerV2, path string, n int, schemas map[string]whutils.ModelTableSchema) int {
	events, err := m.readBatch(path, n)
	if err != nil {
		tb.Fatal(err)
	}
	infos := tablesToSend(events)
	events = nil
	var rows int
	for _, info := range infos {
		m.prepareEvents(info, schemas[info.tableName])
		for _, e := range info.events {
			if _, err = jsonrs.Marshal(e.Message.Data); err != nil {
				tb.Fatal(err)
			}
			rows++
		}
	}
	runtime.KeepAlive(events)
	return rows
}

// BenchmarkBatchRows measures turning a realistic batch file into rows: 50,000 events of about 10 KB, of 300 tables of
// about 40 columns, read, grouped by table, prepared against each table's schema and built into rows.
func BenchmarkBatchRows(b *testing.B) {
	const n = 50_000
	path, schemas := writeRealisticBatch(b, n, 300, 1)
	m := newChunkTestManager(b, &discardingAPI{}, 0)
	info, err := os.Stat(path)
	require.NoError(b, err)
	b.SetBytes(info.Size())
	b.ReportAllocs()
	for b.Loop() {
		if rows := batchRows(b, m, path, n, schemas); rows != n {
			b.Fatal(rows)
		}
	}
}

// BenchmarkBatchRowsPeakHeap measures how much the heap grows, at most, while [BenchmarkBatchRows] turns its batch into
// rows, the GC running at GOGC=10 as in [BenchmarkSendTablePeakHeap].
func BenchmarkBatchRowsPeakHeap(b *testing.B) {
	const n = 50_000
	path, schemas := writeRealisticBatch(b, n, 300, 1)
	m := newChunkTestManager(b, &discardingAPI{}, 0)
	batchRows(b, m, path, n, schemas)
	defer debug.SetGCPercent(debug.SetGCPercent(10))
	var peak uint64
	for b.Loop() {
		b.StopTimer()
		runtime.GC()
		runtime.GC()
		sampler := startHeapSampler()
		b.StartTimer()
		batchRows(b, m, path, n, schemas)
		b.StopTimer()
		peak = max(peak, sampler.stop())
		b.StartTimer()
	}
	b.ReportMetric(float64(peak)/(1<<20), "peak-heap-MB")
}

// discardingAPI accepts every append and keeps nothing, so that only the sender's work is measured.
type discardingAPI struct {
	appends, bodyBytes atomic.Int64
}

func (*discardingAPI) OpenChannel(_ context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	return &restapi.OpenChannelResponse{NextContinuationToken: "t", ChannelStatus: restapi.ChannelStatus{ChannelName: ref.Channel, ChannelStatusCode: restapi.ChannelStatusSuccess}}, nil
}

func (a *discardingAPI) AppendRows(_ context.Context, _ restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	a.appends.Add(1)
	a.bodyBytes.Add(int64(len(req.Body)))
	return &restapi.AppendRowsResponse{NextContinuationToken: "t"}, nil
}

func (*discardingAPI) BulkChannelStatus(context.Context, restapi.PipeRef, []string) (map[string]restapi.ChannelStatus, error) {
	return map[string]restapi.ChannelStatus{}, nil
}

type benchTable struct {
	name   string
	events func() []*event // a fresh copy of the table's events
}

func benchTables() []benchTable {
	return []benchTable{
		{name: "realistic_50k_rows", events: func() []*event { return realisticTableEvents(50_000, 1, 1) }},
		{name: "incompressible_50k_rows", events: func() []*event { return incompressibleTableEvents(50_000, 1000, 2, 1) }},
	}
}

// benchChannels are the states of a table's channel that a send starts from: opened for this upload, or kept from the
// previous one, as in steady state.
var benchChannels = []struct {
	name string
	warm bool
}{{"new_channel", false}, {"warm_channel", true}}

func benchChannel() *hpChannel {
	ch := newTestChannel()
	ch.committedOffset = "0"
	return ch
}

// benchSendTable sends the table's events on ch: see [sendTableRows].
func benchSendTable(b *testing.B, m *ManagerV2, ch *hpChannel, events []*event) {
	sendTableRows(b, m, ch, events)
}

// take returns *events and clears it, so that the caller no longer references the events it hands over.
func take(events *[]*event) []*event {
	e := *events
	*events = nil
	return e
}

// BenchmarkSendTable measures building, chunking, compressing and appending the rows of one large table, at the default
// chunk size.
func BenchmarkSendTable(b *testing.B) {
	for _, tc := range benchTables() {
		events := tc.events()
		for _, chState := range benchChannels {
			b.Run(tc.name+"/"+chState.name, func(b *testing.B) {
				api := &discardingAPI{}
				m := newChunkTestManager(b, api, 0) // the default SnowpipeStreaming.HP.maxChunkRawBytesInMB
				ch := benchChannel()
				if chState.warm {
					benchSendTable(b, m, ch, slices.Clone(events))
					api.appends.Store(0)
					api.bodyBytes.Store(0)
				}
				b.ReportAllocs()
				for b.Loop() {
					if !chState.warm {
						ch = benchChannel()
					}
					benchSendTable(b, m, ch, slices.Clone(events))
				}
				b.ReportMetric(float64(api.bodyBytes.Load())/float64(b.N)/(1<<20), "sent-MB/op")
				b.ReportMetric(float64(api.appends.Load())/float64(b.N), "appends/op")
			})
		}
	}
}

// BenchmarkSendTablePeakHeap measures how much the heap grows, at most, while one large table is sent: what a table
// costs a pod on top of its decoded events. The method:
//   - The GC runs at GOGC=10, so that the heap stays close to what is live, and a sampler reads the heap's objects every
//     200µs, recording the most they grew above where they were when the send started.
//   - One table is sent before measuring, so that what a first send leaves allocated for good, chiefly the shared zstd
//     encoders' state, is part of the base rather than of the peak. BenchmarkEncoderRetained, in restapi, measures it.
//   - Before each sample the table's events are generated afresh and the GC runs twice: sync.Pool keeps what was put
//     in it across one GC, in its victim cache, so a single GC would leave the previous send's buffers in the base, to
//     be reused for free. The pools are empty after two GCs, as they often are in production, so the buffers a send
//     allocates are measured.
//   - The send is handed the only reference to the events and releases each as it is sent, as Upload does: no copy of
//     the fixture stays alive through the measured section, so the memory of the events sent can be reused.
func BenchmarkSendTablePeakHeap(b *testing.B) {
	for _, tc := range benchTables() {
		for _, chState := range benchChannels {
			b.Run(tc.name+"/"+chState.name, func(b *testing.B) {
				m := newChunkTestManager(b, &discardingAPI{}, 0)
				ch := benchChannel()
				benchSendTable(b, m, ch, tc.events())
				defer debug.SetGCPercent(debug.SetGCPercent(10))
				var peak uint64
				for b.Loop() {
					b.StopTimer()
					if !chState.warm {
						ch = benchChannel()
					}
					events := tc.events()
					runtime.GC()
					runtime.GC()
					sampler := startHeapSampler()
					b.StartTimer()
					benchSendTable(b, m, ch, take(&events))
					b.StopTimer()
					peak = max(peak, sampler.stop())
					b.StartTimer()
				}
				b.ReportMetric(float64(peak)/(1<<20), "peak-heap-MB")
			})
		}
	}
}

// heapSampler records the most the heap's objects grew above where they were when it started.
type heapSampler struct {
	done chan struct{}
	wg   sync.WaitGroup
	peak uint64
}

const heapObjectsMetric = "/memory/classes/heap/objects:bytes"

func heapObjects() uint64 {
	s := []metrics.Sample{{Name: heapObjectsMetric}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func startHeapSampler() *heapSampler {
	s := &heapSampler{done: make(chan struct{})}
	base := heapObjects()
	s.wg.Go(func() {
		ticker := time.NewTicker(200 * time.Microsecond)
		defer ticker.Stop()
		for {
			if v := heapObjects(); v > base {
				s.peak = max(s.peak, v-base)
			}
			select {
			case <-s.done:
				return
			case <-ticker.C:
			}
		}
	})
	return s
}

func (s *heapSampler) stop() uint64 {
	close(s.done)
	s.wg.Wait()
	return s.peak
}

// BenchmarkZstdLevel compares the encoder levels on one full chunk (16 MB) of realistic rows: time, and the compressed
// size as a ratio of the raw size.
func BenchmarkZstdLevel(b *testing.B) {
	var raw bytes.Buffer
	for _, e := range realisticTableEvents(14_000, 9, 1) {
		raw.Write(refRowOf(b, e, realisticColumns))
		raw.WriteByte('\n')
	}
	for _, level := range []zstd.EncoderLevel{zstd.SpeedFastest, zstd.SpeedDefault, zstd.SpeedBetterCompression} {
		b.Run(level.String(), func(b *testing.B) {
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1))
			if err != nil {
				b.Fatal(err)
			}
			var dst []byte
			b.SetBytes(int64(raw.Len()))
			b.ReportAllocs()
			for b.Loop() {
				dst = enc.EncodeAll(raw.Bytes(), dst[:0])
			}
			b.ReportMetric(float64(len(dst))/float64(raw.Len()), "ratio")
		})
	}
}

// Poll: resolving imports, and recovering failed ones.

func TestResolveImport(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		committed, appended, expected string
		state                         importState
		failed                        *failedJobIds
	}{
		{name: "fresh channel, rows pending", committed: "", appended: "10", expected: "10", state: importInProgress},
		{name: "empty offset, rows not pending", committed: "", appended: "", expected: "10", state: importFailed},
		{name: "committed equals expected", committed: "10", appended: "", expected: "10", state: importCommitted},
		{name: "committed above the import is not its own", committed: "12", appended: "", expected: "10", state: importFailed},
		{name: "rows lost", committed: "4", appended: "", expected: "10", state: importFailed, failed: &failedJobIds{Start: 5, End: 10}},
		{name: "flushing", committed: "4", appended: "10", expected: "10", state: importInProgress},
		{name: "negative job ids", committed: "-5", appended: "", expected: "-2", state: importFailed, failed: &failedJobIds{Start: -4, End: -2}},
		{name: "earlier higher offset, rows pending", committed: "9000", appended: "303", expected: "303", state: importInProgress},
		{name: "earlier higher offset, rows not pending", committed: "9000", appended: "", expected: "303", state: importFailed},
		{name: "committed below the import", committed: "100", appended: "", expected: "303", state: importFailed, failed: &failedJobIds{Start: 101, End: 303}},
		// The import's last append failed with an unknown outcome, and its channel couldn't be reopened: the rows
		// appended before it, up to offset 7, are pending until they commit.
		{name: "last append unknown, earlier rows pending", committed: "4", appended: "7", expected: "10", state: importInProgress},
		{name: "last append unknown, nothing committed yet", committed: "", appended: "7", expected: "10", state: importInProgress},
		{name: "last append unknown, earlier rows committed", committed: "7", appended: "7", expected: "10", state: importFailed, failed: &failedJobIds{Start: 8, End: 10}},
		{name: "last append unknown, landed", committed: "10", appended: "7", expected: "10", state: importCommitted},
		{name: "last append unknown, after a restart", committed: "7", appended: "", expected: "10", state: importFailed, failed: &failedJobIds{Start: 8, End: 10}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, failed, _ := resolveImport(tc.committed, tc.appended, tc.expected)
			require.Equal(t, tc.state, state)
			require.Equal(t, tc.failed, failed)
		})
	}
	_, _, err := resolveImport("", "", "not a number")
	require.Error(t, err)
}

// reopenRecordingAPI wraps fakeHP to record the channels opened, and to hold each open until limit of them are in
// flight at once, or until a timeout.
type reopenRecordingAPI struct {
	*fakeHP
	limit   int
	timeout time.Duration
	// beforeOpen, if set, runs before each open, outside of the fake's lock.
	beforeOpen func(ref restapi.ChannelRef)

	mu          sync.Mutex
	opens       map[string]int // by pipe
	inFlight    int
	maxInFlight int
	full        chan struct{} // closed once limit opens are in flight
	isFull      bool
}

func newReopenRecordingAPI(api *fakeHP, limit int) *reopenRecordingAPI {
	return &reopenRecordingAPI{fakeHP: api, limit: limit, timeout: 5 * time.Second, opens: map[string]int{}, full: make(chan struct{})}
}

func (a *reopenRecordingAPI) OpenChannel(ctx context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	a.mu.Lock()
	a.opens[ref.Pipe]++
	a.inFlight++
	a.maxInFlight = max(a.maxInFlight, a.inFlight)
	if a.inFlight == a.limit && !a.isFull {
		a.isFull = true
		close(a.full)
	}
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.inFlight--
		a.mu.Unlock()
	}()

	select {
	case <-a.full:
	case <-time.After(a.timeout):
	}
	if a.beforeOpen != nil {
		a.beforeOpen(ref)
	}
	return a.fakeHP.OpenChannel(ctx, ref)
}

func TestManagerV2_recoverFailedImports(t *testing.T) {
	const (
		tables      = 12
		concurrency = 1
	)
	api, wh := newFakeHP(), newFakeWarehouse()
	conf := config.New()
	var events []testEvent
	for i := range tables {
		events = append(events, tableEvent(fmt.Sprintf("T%02d", i), int64(i+1)))
	}
	file, jobIDs := writeBatch(t, events...)
	importID, infos := importIDOf(t, upload(newTestManagerV2(t, api, wh, stats.NOP, conf), file, jobIDs))
	require.Len(t, infos, tables)
	// The same import listed twice: its channel is still reopened once.
	var raw []map[string]any
	require.NoError(t, jsonrs.Unmarshal([]byte(importID), &raw))
	dup, err := jsonrs.Marshal(append(raw, raw[len(raw)-1]))
	require.NoError(t, err)

	// After a restart, with nothing committed, every import fails and its channel is reopened. Of the 12 tables:
	// T00-T03 can't be reopened; T04-T07 commit just before their reopen; T08-T11 have nothing committed.
	table := func(ref restapi.ChannelRef) string { return strings.TrimSuffix(ref.Pipe, "-STREAMING") }
	group := func(name string) int {
		var n int
		_, _ = fmt.Sscanf(name, "T%02d", &n)
		return n / 4
	}
	rec := newReopenRecordingAPI(api, concurrency)
	rec.beforeOpen = func(ref restapi.ChannelRef) {
		if group(table(ref)) == 1 {
			api.commitTable(table(ref), 1)
		}
	}
	api.openErr = func(ref restapi.ChannelRef) error {
		if group(table(ref)) == 0 {
			return errors.New("connection reset")
		}
		return nil
	}
	restarted := newTestManagerV2(t, rec, wh, stats.NOP, conf)

	res := poll(restarted, string(dup))
	require.True(t, res.InProgress, "the imports of the channels that couldn't be reopened may still commit")

	t.Run("each channel is reopened once, one at a time", func(t *testing.T) {
		require.Len(t, rec.opens, tables)
		for pipe, n := range rec.opens {
			require.Equal(t, 1, n, pipe)
		}
		require.Equal(t, concurrency, rec.maxInFlight, "one reopen at a time")
	})

	t.Run("channels reopened are kept; those that couldn't be are forgotten", func(t *testing.T) {
		kept := lo.Map(lo.Keys(restarted.state.channels), func(key channelKey, _ int) string { return key.table })
		require.ElementsMatch(t, []string{"T04", "T05", "T06", "T07", "T08", "T09", "T10", "T11"}, kept)
		for key, ch := range restarted.state.channels {
			require.Equal(t, tableKey(key.table), key)
			require.Equal(t, key.table+"-STREAMING", ch.ref.Pipe)
		}
	})

	t.Run("imports of channels that couldn't be reopened aren't failed", func(t *testing.T) {
		settled := lo.Map(lo.Keys(restarted.state.polled), func(key channelKey, _ int) string { return key.table })
		require.ElementsMatch(t, []string{"T04", "T05", "T06", "T07", "T08", "T09", "T10", "T11"}, settled)
	})

	// The next poll reopens the channels that couldn't be, and settles the batch.
	api.openErr = nil
	res = poll(restarted, string(dup))
	require.True(t, res.HasFailed)

	t.Run("the remaining channels are reopened by the next poll", func(t *testing.T) {
		for pipe, n := range rec.opens {
			want := 1
			if group(table(restapi.ChannelRef{Pipe: pipe})) == 0 {
				want = 2
			}
			require.Equal(t, want, n, pipe)
		}
	})

	t.Run("each import is settled from its own channel's reopen", func(t *testing.T) {
		var polled []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &polled))
		require.Len(t, polled, tables+1)
		failed := lo.Filter(polled, func(info *importInfo, _ int) bool { return info.Failed })
		failedTables := lo.Uniq(lo.Map(failed, func(info *importInfo, _ int) string { return info.Table }))
		require.ElementsMatch(t, []string{"T00", "T01", "T02", "T03", "T08", "T09", "T10", "T11"}, failedTables,
			"imports committed before their reopen succeed")
		for _, info := range failed {
			require.Nil(t, info.FailedJobIds, "%s: nothing of it committed", info.Table)
		}
	})
}

// TestManagerV2_Poll_unreadableStatuses checks that imports whose channels' status can't be read fail only once their
// channels were reopened, which discards their uncommitted rows: otherwise the retried jobs could be committed twice.
func TestManagerV2_Poll_unreadableStatuses(t *testing.T) {
	setup := func(t *testing.T) (*fakeHP, *fakeWarehouse, *ManagerV2, string) {
		t.Helper()
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, track(1))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		return api, wh, m, importID
	}
	failingClient := withAPIFactory(func(hpCredentials) (hpAPI, error) { return nil, errors.New("invalid key") })

	t.Run("with no client at all, the imports fail once the stuck threshold passed twice", func(t *testing.T) {
		// After a restart, no client can be built: nothing can discard the rows, which may still commit for a while.
		api, wh, _, importID := setup(t)
		var opens int
		api.openErr = func(restapi.ChannelRef) error { opens++; return nil }
		now := time.Now()
		restarted := newTestManagerV2(t, api, wh, stats.NOP, nil, failingClient, withClock(func() time.Time { return now }))
		require.True(t, poll(restarted, importID).InProgress, "its rows may still commit")
		now = now.Add(16 * time.Minute)
		require.True(t, poll(restarted, importID).InProgress, "past the stuck threshold, still waiting")
		now = now.Add(15 * time.Minute)
		res := poll(restarted, importID)
		require.False(t, res.InProgress, "past twice the stuck threshold")
		require.True(t, res.Complete)
		require.True(t, res.HasFailed)
		require.Zero(t, opens, "there is no client to reopen with")
		require.Empty(t, restarted.state.polled, "the batch settled")
		var polled []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &polled))
		require.Len(t, polled, 1)
		require.Contains(t, polled[0].Reason, "creating snowflake client")
	})

	t.Run("a channel whose reopen Snowflake refuses fails its import once the stuck threshold passed twice", func(t *testing.T) {
		for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden} {
			api, wh := newFakeHP(), newFakeWarehouse()
			now := time.Now()
			m := newTestManagerV2(t, api, wh, stats.NOP, nil, withClock(func() time.Time { return now }))
			file, jobIDs := writeBatch(t, track(1))
			importID, _ := importIDOf(t, upload(m, file, jobIDs))
			// The rows are lost (e.g. the table was replaced), and the key was rotated out before the reopen.
			api.mu.Lock()
			for _, ch := range api.channels {
				ch.pending = nil
			}
			api.mu.Unlock()
			m.state.channels[tableKey("TRACKS")].appendedOffset = ""
			api.openErr = func(restapi.ChannelRef) error {
				return &restapi.APIError{StatusCode: status, Code: "390144", Message: "JWT token is invalid: 'secret'"}
			}
			require.True(t, poll(m, importID).InProgress, "status %d: rows accepted before may still commit", status)
			now = now.Add(16 * time.Minute)
			require.True(t, poll(m, importID).InProgress, "status %d", status)
			now = now.Add(15 * time.Minute)
			res := poll(m, importID)
			require.False(t, res.InProgress, "status %d", status)
			require.True(t, res.HasFailed, "status %d", status)
			var polled []*importInfo
			require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &polled))
			require.Contains(t, polled[0].Reason, fmt.Sprintf("snowflake responded with status %d", status))
			require.NotContains(t, polled[0].Reason, "secret", "identifiers only")
		}
	})

	t.Run("a channel that keeps failing to reopen fails its import once the stuck threshold passed twice", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		now := time.Now()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withClock(func() time.Time { return now }))
		file, jobIDs := writeBatch(t, track(1))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		// The rows are lost, and the reopen keeps failing with a transient error.
		api.mu.Lock()
		for _, ch := range api.channels {
			ch.pending = nil
		}
		api.mu.Unlock()
		m.state.channels[tableKey("TRACKS")].appendedOffset = ""
		api.openErr = func(restapi.ChannelRef) error { return &restapi.APIError{StatusCode: http.StatusServiceUnavailable} }

		require.True(t, poll(m, importID).InProgress, "its rows may still commit")
		now = now.Add(16 * time.Minute)
		require.True(t, poll(m, importID).InProgress, "past the stuck threshold, still waiting for a reopen")
		now = now.Add(15 * time.Minute)
		res := poll(m, importID)
		require.False(t, res.InProgress, "past twice the stuck threshold")
		require.True(t, res.HasFailed)
		require.Empty(t, m.state.polled, "the batch settled")
	})

	t.Run("with the client in use, the channels are reopened before the imports fail", func(t *testing.T) {
		api, _, m, importID := setup(t)
		var opens int
		api.openErr = func(restapi.ChannelRef) error { opens++; return nil }
		require.True(t, poll(m, importID).InProgress, "the rows aren't committed yet")
		// The destination's credentials change to ones no client can be built for.
		m.apiCreds.privateKey = "changed"
		failingClient(m)
		res := poll(m, importID)
		require.True(t, res.HasFailed)
		require.Equal(t, 1, opens)
	})

	t.Run("a channel that can't be reopened leaves its import in progress until a poll reopens it", func(t *testing.T) {
		api, _, m, importID := setup(t)
		api.openErr = func(restapi.ChannelRef) error { return errors.New("connection reset") }
		require.True(t, poll(m, importID).InProgress, "the rows aren't committed yet")
		m.apiCreds.privateKey = "changed"
		failingClient(m)
		require.True(t, poll(m, importID).InProgress, "the rows may still commit")

		api.openErr = nil
		res := poll(m, importID)
		require.True(t, res.HasFailed)
	})
}

// TestManagerV2_recoverFailedImports_inheritsRejections checks that a channel reopened along with others still
// carries the rejections recorded on the channel it replaces, and aborts the import they belong to.
func TestManagerV2_recoverFailedImports_inheritsRejections(t *testing.T) {
	api, wh := newFakeHP(), newFakeWarehouse()
	m := newTestManagerV2(t, api, wh, stats.NOP, nil)
	file, jobIDs := writeBatch(t, tableEvent("A", 1), tableEvent("B", 2))
	_, infos := importIDOf(t, upload(m, file, jobIDs))
	require.Len(t, infos, 2)

	// A's rows were rejected: recorded on its channel before the reopen. Both imports failed.
	m.state.channels[tableKey("A")].rejectedRows, m.state.channels[tableKey("A")].lastRejectedOffset = 1, "1"
	api.commit()
	for _, info := range infos {
		info.Failed = true
		info.Database, info.Schema = "DB", "RUDDER" // as Poll fills them, from the destination's config
	}
	m.state.mu.Lock()
	m.recoverFailedImports(context.Background(), "DB", infos)
	m.state.mu.Unlock()

	byTable := lo.KeyBy(infos, func(info *importInfo) string { return info.Table })
	require.True(t, byTable["A"].Aborted, "committed, but with rejected rows")
	require.False(t, byTable["B"].Failed, "committed before the reopen")
	require.EqualValues(t, 1, m.state.channels[tableKey("A")].rejectedRows, "the reopened channel inherits the rejections")
}

// TestManagerV2_Poll_staleBatchState checks that the polling state of a batch whose poll ended early never makes an
// import of the next batch look settled.
func TestManagerV2_Poll_staleBatchState(t *testing.T) {
	setup := func(t *testing.T) *ManagerV2 {
		t.Helper()
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, tableEvent("A", 1), tableEvent("B", 2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commitTable("A", 1)
		require.True(t, poll(m, importID).InProgress, "A committed, B not yet")
		require.Contains(t, m.state.polled, tableKey("A"), "A is settled for this batch")
		return m
	}

	t.Run("a poll that can't read the import ID forgets the batch's polling state", func(t *testing.T) {
		m := setup(t)
		res := poll(m, "not json")
		require.True(t, res.Complete)
		require.True(t, res.HasFailed)
		require.Empty(t, m.state.polled)
		require.True(t, m.state.pollingStartTime.IsZero())
	})

	t.Run("the next batch's import of the same table isn't taken as committed", func(t *testing.T) {
		m := setup(t)
		poll(m, "not json") // the batch ends there

		file, jobIDs := writeBatch(t, tableEvent("A", 3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		res := poll(m, importID)
		require.True(t, res.InProgress, "A's new rows aren't committed yet")
		require.False(t, res.Complete)
	})

	t.Run("an upload starts with no polling state, however the previous batch's polls ended", func(t *testing.T) {
		m := setup(t)
		file, jobIDs := writeBatch(t, tableEvent("A", 3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		require.Empty(t, m.state.polled)
		require.True(t, m.state.pollingStartTime.IsZero())
		require.True(t, poll(m, importID).InProgress, "A's new rows aren't committed yet")
	})
}

// Dispatcher.

type recordingManager struct {
	name  string
	calls *[]string
}

func (r recordingManager) Transform(*jobsdb.JobT) (string, error) { return "", nil }

func (r recordingManager) Upload(context.Context, *common.AsyncUploadInput) common.AsyncUploadOutput {
	*r.calls = append(*r.calls, r.name+".Upload")
	return common.AsyncUploadOutput{}
}

func (r recordingManager) Poll(context.Context, common.AsyncPoll) common.PollStatusResponse {
	*r.calls = append(*r.calls, r.name+".Poll")
	return common.PollStatusResponse{}
}

func (r recordingManager) GetUploadStats(common.GetUploadStatsInput) common.GetUploadStatsResponse {
	*r.calls = append(*r.calls, r.name+".GetUploadStats")
	return common.GetUploadStatsResponse{}
}

func TestDispatcher(t *testing.T) {
	var calls []string
	conf := config.New()
	d, ok := NewManager(conf, logger.NOP, stats.NOP, testHPDestination).(*Dispatcher)
	require.True(t, ok)
	d.v1 = recordingManager{name: "v1", calls: &calls}
	d.v2 = recordingManager{name: "v2", calls: &calls}

	ctx := context.Background()
	d.Upload(ctx, &common.AsyncUploadInput{})
	conf.Set("SnowpipeStreaming.dest-1.highPerformance.enabled", true)
	d.Upload(ctx, &common.AsyncUploadInput{})
	conf.Set("SnowpipeStreaming.dest-1.highPerformance.enabled", false)
	conf.Set("SnowpipeStreaming.highPerformance.enabled", true)
	d.Upload(ctx, &common.AsyncUploadInput{})
	require.Equal(t, []string{"v1.Upload", "v2.Upload", "v1.Upload"}, calls, "the destination setting wins over the global one")

	// The workspace setting wins over the global one, and the destination setting over both.
	calls = nil
	wsConf := config.New()
	wd, ok := NewManager(wsConf, logger.NOP, stats.NOP, testHPDestination).(*Dispatcher)
	require.True(t, ok)
	wd.v1 = recordingManager{name: "v1", calls: &calls}
	wd.v2 = recordingManager{name: "v2", calls: &calls}
	wsConf.Set("SnowpipeStreaming.highPerformance.enabled", true)
	wsConf.Set("SnowpipeStreaming.ws-1.highPerformance.enabled", false)
	wd.Upload(ctx, &common.AsyncUploadInput{})
	wsConf.Set("SnowpipeStreaming.highPerformance.enabled", false)
	wsConf.Set("SnowpipeStreaming.ws-1.highPerformance.enabled", true)
	wd.Upload(ctx, &common.AsyncUploadInput{})
	wsConf.Set("SnowpipeStreaming.dest-1.highPerformance.enabled", false)
	wd.Upload(ctx, &common.AsyncUploadInput{})
	require.Equal(t, []string{"v1.Upload", "v2.Upload", "v1.Upload"}, calls, "the workspace setting wins over the global one, the destination one over both")

	// Polls follow the imports' version, not the flag.
	calls = nil
	d.Poll(ctx, common.AsyncPoll{ImportId: `[{"channelId":"c","offset":"1","table":"T"}]`})
	d.Poll(ctx, common.AsyncPoll{ImportId: `[{"channelId":"c","offset":"1","table":"T","version":2}]`})
	d.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: `[{"table":"T","version":2}]`})
	d.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: `[{"table":"T"}]`})
	require.Equal(t, []string{"v1.Poll", "v2.Poll", "v2.GetUploadStats", "v1.GetUploadStats"}, calls)

	calls = nil
	res := d.Poll(ctx, common.AsyncPoll{ImportId: `[{"table":"T"},{"table":"U","version":2}]`})
	require.Empty(t, calls)
	require.True(t, res.HasFailed)
	require.Equal(t, http.StatusBadRequest, res.StatusCode)
}

// Iceberg tables load on the high-performance path too (see TestManagerV2IcebergIntegration), so Iceberg destinations
// follow the flag like any other.
func TestDispatcherIcebergFollowsTheFlag(t *testing.T) {
	destination := *testHPDestination
	destination.Config = maps.Clone(testHPDestination.Config)
	destination.Config["enableIceberg"] = true
	destination.Config["externalVolume"] = "VOLUME"

	var calls []string
	conf := config.New()
	d, ok := NewManager(conf, logger.NOP, stats.NOP, &destination).(*Dispatcher)
	require.True(t, ok)
	d.v1 = recordingManager{name: "v1", calls: &calls}
	d.v2 = recordingManager{name: "v2", calls: &calls}

	ctx := context.Background()
	d.Upload(ctx, &common.AsyncUploadInput{})
	conf.Set("SnowpipeStreaming.dest-1.highPerformance.enabled", true)
	d.Upload(ctx, &common.AsyncUploadInput{})
	require.Equal(t, []string{"v1.Upload", "v2.Upload"}, calls)
}

// Schemas and the SQL session.

func TestNamespaceSchemaRead(t *testing.T) {
	// existing returns a warehouse that already has the batch's tables, as on a pod that restarts.
	existing := func() *fakeWarehouse {
		wh := newFakeWarehouse()
		for _, table := range []string{"TRACKS", "PAGES", "SCREENS"} {
			wh.tables[table] = maps.Clone(trackColumns)
		}
		return wh
	}
	batch := func(t *testing.T, first int64) (string, []int64) {
		return writeBatch(t, tableEvent("TRACKS", first), tableEvent("PAGES", first+1), tableEvent("SCREENS", first+2))
	}

	t.Run("a cold pod reads the whole namespace once, and no table on its own", func(t *testing.T) {
		wh := existing()
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil)
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Equal(t, 1, wh.namespaceReads)
		require.Zero(t, wh.columnReads, "every table came from the namespace read")
	})

	t.Run("SHOW COLUMNS at its row limit is replaced by reading the batch's tables", func(t *testing.T) {
		wh := existing()
		wh.truncateNamespace = true
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, newFakeHP(), wh, statsStore, nil)
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Equal(t, 4, wh.columnReads, "the batch's three tables and the discards table, each once")
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_schema_cache_refresh", hpTestTags(stats.Tags{"trigger": "namespace_per_table"})).LastValue())

		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 4, wh.columnReads, "cached until the TTL")
		require.Equal(t, 1, wh.namespaceReads)
	})

	t.Run("if the namespace can't be read, tables are read one at a time and the batch is still sent", func(t *testing.T) {
		wh := existing()
		wh.namespaceErr = errors.New("connection reset")
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil)
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Equal(t, 3, wh.columnReads)

		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 1, wh.namespaceReads, "the namespace isn't read again before the TTL, even after a failure")
	})

	t.Run("the namespace is read again only once the TTL expires", func(t *testing.T) {
		wh := existing()
		now := time.Now()
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil, withClock(func() time.Time { return now }))
		file, jobIDs := batch(t, 1)
		upload(m, file, jobIDs)

		now = now.Add(11 * time.Hour)
		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 1, wh.namespaceReads)

		now = now.Add(2 * time.Hour)
		file, jobIDs = batch(t, 20)
		upload(m, file, jobIDs)
		require.Equal(t, 2, wh.namespaceReads)
		require.Zero(t, wh.columnReads)
	})

	t.Run("a table the namespace read didn't have is created and read on its own", func(t *testing.T) {
		wh := existing()
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, tableEvent("TRACKS", 1), tableEvent("SIGNUPS", 2))
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Contains(t, wh.tables, "SIGNUPS")
		require.Equal(t, 2, wh.columnReads, "SIGNUPS: not found, then read after creating it")
	})
}

// showRows is a SHOW COLUMNS result.
type showRows struct {
	cols []string
	rows [][]string
	i    int
}

func (r *showRows) Columns() ([]string, error) { return r.cols, nil }

func (r *showRows) Next() bool { r.i++; return r.i <= len(r.rows) }

func (r *showRows) Err() error { return nil }

func (r *showRows) Scan(dest ...any) error {
	for i, v := range r.rows[r.i-1] {
		*dest[i].(*sql.NullString) = sql.NullString{String: v, Valid: true}
	}
	return nil
}

func TestScanShowColumnsByTable(t *testing.T) {
	rows := &showRows{
		cols: []string{"table_name", "schema_name", "column_name", "data_type"},
		rows: [][]string{
			{"TRACKS", "S", "ID", `{"type":"TEXT","length":16777216}`},
			{"TRACKS", "S", "N", `{"type":"FIXED","precision":38,"scale":0}`},
			{"PAGES", "S", "URL", `{"type":"TEXT","length":16777216}`},
		},
	}
	tables, count, err := scanShowColumnsByTable(rows)
	require.NoError(t, err)
	require.Equal(t, 3, count)
	require.Equal(t, map[string]whutils.ModelTableSchema{
		"TRACKS": {"ID": "string", "N": "int"},
		"PAGES":  {"URL": "string"},
	}, tables)
}

func TestNormaliseShowColumnsType(t *testing.T) {
	for in, want := range map[string]string{
		`{"type":"FIXED","precision":38,"scale":0,"nullable":true}`: "int",
		`{"type":"FIXED","precision":38,"scale":2,"nullable":true}`: "float",
		`{"type":"TEXT","length":16777216,"nullable":true}`:         "string",
		`{"type":"REAL","nullable":true}`:                           "float",
		`{"type":"BOOLEAN","nullable":true}`:                        "boolean",
		`{"type":"VARIANT","nullable":true}`:                        "json",
		`{"type":"OBJECT","nullable":true}`:                         "json",
		`{"type":"ARRAY","nullable":true}`:                          "json",
		`{"type":"TIMESTAMP_TZ","precision":0,"scale":9}`:           "datetime",
		`{"type":"TIMESTAMP_NTZ","precision":0,"scale":9}`:          "datetime",
		`{"type":"TIMESTAMP_LTZ","precision":0,"scale":9}`:          "datetime",
		`{"type":"DATE","nullable":true}`:                           "datetime",
		// The types the Iceberg table manager creates: number(10,0), number(19,0), double precision, unbounded
		// varchar (used for json too) and timestamp_ntz(6).
		`{"type":"FIXED","precision":10,"scale":0,"nullable":true}`: "int",
		`{"type":"FIXED","precision":19,"scale":0,"nullable":true}`: "int",
		`{"type":"TEXT","length":134217728,"nullable":true}`:        "string",
		`{"type":"TIMESTAMP_NTZ","precision":0,"scale":6}`:          "datetime",
	} {
		got, ok := normaliseShowColumnsType(in)
		require.True(t, ok, in)
		require.Equal(t, want, got, in)
	}
	_, ok := normaliseShowColumnsType(`{"type":"GEOGRAPHY"}`)
	require.False(t, ok)
	_, ok = normaliseShowColumnsType(`not json`)
	require.False(t, ok)
}

// racingWarehouse simulates another pod adding the same columns: AddColumns fails, but the columns exist afterwards.
type racingWarehouse struct {
	*fakeWarehouse
	onAdd func()
}

func (w *racingWarehouse) AddColumns(context.Context, string, []whutils.ColumnInfo) error {
	w.onAdd()
	return w.addColumnsErr
}

func TestIsObjectNotFound(t *testing.T) {
	notFound := &gosnowflake.SnowflakeError{Number: 2003, Message: "Table does not exist or not authorized."}
	require.True(t, isObjectNotFound(fmt.Errorf("showing columns: %w", notFound)))
	require.False(t, isObjectNotFound(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrObjectNotExistOrAuthorized}), "390201 is an authentication error")
	require.False(t, isObjectNotFound(errors.New("002003 does not exist or not authorized")), "only the typed error counts")
}

// TestSQLWarehouseSession_qualifiedNames checks that SHOW COLUMNS names the namespace only, as the classic path does:
// the connection selects the database, which a quoted name would make case-sensitive.
func TestSQLWarehouseSession_qualifiedNames(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	session := &sqlWarehouseSession{
		namespace: "NS",
		connect: func(context.Context) (*snowflake.Snowflake, error) {
			return &snowflake.Snowflake{DB: sqlmw.New(db)}, nil
		},
	}
	columns := []string{"table_name", "column_name", "data_type"}
	mock.ExpectQuery(`SHOW COLUMNS IN TABLE "NS"."T"`).
		WillReturnRows(sqlmock.NewRows(columns).AddRow("T", "ID", `{"type":"TEXT"}`))
	mock.ExpectQuery(`SHOW COLUMNS IN SCHEMA "NS"`).
		WillReturnRows(sqlmock.NewRows(columns).AddRow("T", "ID", `{"type":"TEXT"}`))

	schema, err := session.Columns(context.Background(), "T")
	require.NoError(t, err)
	require.Equal(t, whutils.ModelTableSchema{"ID": "string"}, schema)
	tables, _, err := session.NamespaceColumns(context.Background())
	require.NoError(t, err)
	require.Equal(t, map[string]whutils.ModelTableSchema{"T": {"ID": "string"}}, tables)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestIsConnectionRejected(t *testing.T) {
	rejected := map[string]error{
		"role doesn't exist":    &gosnowflake.SnowflakeError{Number: gosnowflake.ErrRoleNotExist, SQLState: gosnowflake.SQLStateConnectionRejected},
		"database or warehouse": &gosnowflake.SnowflakeError{Number: gosnowflake.ErrObjectNotExistOrAuthorized},
		"login refused":         &gosnowflake.SnowflakeError{Number: gosnowflake.ErrCodeFailedToConnect, SQLState: gosnowflake.SQLStateConnectionRejected},
		// Authentication failures: Snowflake answers the login with HTTP 200 and success false.
		"bad key":       &gosnowflake.SnowflakeError{Number: 390144, SQLState: gosnowflake.SQLStateConnectionRejected},
		"unknown user":  &gosnowflake.SnowflakeError{Number: 390100, SQLState: gosnowflake.SQLStateConnectionRejected},
		"locked user":   &gosnowflake.SnowflakeError{Number: 390101, SQLState: gosnowflake.SQLStateConnectionRejected},
		"disabled user": &gosnowflake.SnowflakeError{Number: 390102, SQLState: gosnowflake.SQLStateConnectionRejected},
	}
	for name, err := range rejected {
		require.True(t, isConnectionRejected(fmt.Errorf("SF: snowflake alter session error : (%w)", err)), name)
	}
	// gosnowflake sets 08004 on every failed login, e.g. HTTP 429 or 500: the SQL state alone isn't a refusal.
	require.False(t, isConnectionRejected(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrFailedToAuth, SQLState: gosnowflake.SQLStateConnectionRejected}), "a login failed on HTTP 429 or 500 is retried")
	require.False(t, isConnectionRejected(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrCodeServiceUnavailable, SQLState: gosnowflake.SQLStateConnectionRejected}), "a login failed on HTTP 502, 503 or 504 is retried")
	require.False(t, isConnectionRejected(&gosnowflake.SnowflakeError{Number: 390420, SQLState: gosnowflake.SQLStateConnectionRejected}), "an unknown login error is retried")
	require.False(t, isConnectionRejected(&gosnowflake.SnowflakeError{Number: 2003, SQLState: "42S02"}), "a missing table is not a rejected connection")
	require.False(t, isConnectionRejected(errors.New("dial tcp: i/o timeout")), "network errors are retried")

	// Through a session: a bad key aborts the batch, a login failed on HTTP 429 or 5xx fails it, to be retried.
	sessionErr := func(loginErr error) error {
		session := &sqlWarehouseSession{namespace: "NS", connect: func(context.Context) (*snowflake.Snowflake, error) {
			return nil, fmt.Errorf("setting up snowflake: %w", loginErr)
		}}
		_, err := session.Columns(context.Background(), "T")
		return err
	}
	require.ErrorIs(t, sessionErr(&gosnowflake.SnowflakeError{Number: 390144, SQLState: gosnowflake.SQLStateConnectionRejected}), errAbort)
	require.NotErrorIs(t, sessionErr(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrFailedToAuth, SQLState: gosnowflake.SQLStateConnectionRejected}), errAbort)
}

// Values and discard rows.

func TestHPRowsPrepareValues(t *testing.T) {
	m := newReadManager()
	rowOf := func(t *testing.T, columns map[string]string, schema whutils.ModelTableSchema, data map[string]any) string {
		t.Helper()
		events := testHPEvents("T", columns, 1, []map[string]any{data})
		info := &uploadInfo{tableName: "T", events: events}
		require.Empty(t, m.prepareEvents(info, schema))
		row, err := jsonrs.Marshal(events[0].Message.Data)
		require.NoError(t, err)
		return string(row)
	}
	schema := whutils.ModelTableSchema{"J": "json", "S": "string", "N": "int", "J2": "json"}
	require.Equal(t, `{"J":{"a":[1,2]},"J2":"plain","N":1,"S":"[\"x\"]"}`,
		rowOf(t, schema, schema, map[string]any{"J": `{"a":[1,2]}`, "S": []any{"x"}, "N": 1, "J2": "plain"}),
		"JSON strings in json columns are sent as JSON, arrays in other columns as their JSON text, scalar strings stay strings")

	// Iceberg tables store json values in varchar columns, read back as string: objects and arrays are sent as JSON
	// text, and are not discarded.
	require.Equal(t, `{"A":"[1]","ID":"id-1","P":"{\"k\":\"v\"}","RECEIVED_AT":"2026-11-30T00:00:00Z"}`,
		rowOf(t,
			map[string]string{"P": "json", "A": "json"},
			whutils.ModelTableSchema{"P": "string", "A": "string", "ID": "string", "RECEIVED_AT": "datetime"},
			map[string]any{"P": map[string]any{"k": "v"}, "A": []any{1}, "ID": "id-1", "RECEIVED_AT": "2026-11-30T00:00:00Z"},
		))

	// The classic path is unchanged: slices are still marshalled by discard detection.
	var classic event
	classic.Message.Metadata.Columns = map[string]string{"J": "json"}
	classic.Message.Data = map[string]any{"J": []any{1}}
	getDiscardedRecordsFromEvent(logger.NOP, &classic, whutils.ModelTableSchema{"J": "json"}, "T", "")
	require.Equal(t, "[1]", classic.Message.Data["J"])
}

// The reference the high-performance path's rows are checked against: how it detects discards, prepares values and
// marshals rows of decoded events. Test code only.

// refPrepareValuesHP is how the high-performance path prepared a decoded event's values, after discards were detected.
func refPrepareValuesHP(e *event, schema whutils.ModelTableSchema) {
	for column, value := range e.Message.Data {
		switch v := value.(type) {
		case []any, map[string]any:
			if schema[column] == jsonDataType {
				continue
			}
			marshalled, err := jsonrs.Marshal(v)
			if err != nil {
				e.Message.Data[column] = nil
				continue
			}
			e.Message.Data[column] = string(marshalled)
		case string:
			if schema[column] != jsonDataType {
				continue
			}
			if raw, ok := rawJSONContainer(v); ok {
				e.Message.Data[column] = raw
			}
		}
	}
}

// refPrepare detects the discards of a table's decoded events and prepares their values, as the high-performance path
// did, and returns their rows, nil for those that couldn't be marshalled, and their discards.
func refPrepare(events []*event, schema whutils.ModelTableSchema, table, formattedTS string) ([][]byte, []discardInfo) {
	var (
		rows     [][]byte
		discards []discardInfo
	)
	for _, e := range events {
		discards = append(discards, discardRecordsFromEvent(logger.NOP, e, schema, table, formattedTS, false)...)
		refPrepareValuesHP(e, schema)
		row, err := jsonrs.Marshal(e.Message.Data)
		if err != nil {
			row = nil
		}
		rows = append(rows, row)
	}
	return rows, discards
}

// refRowOf returns the row of the event as the high-performance path marshals it from its decoded event. It prepares
// the event: it takes an event not prepared yet.
func refRowOf(tb testing.TB, e *event, schema whutils.ModelTableSchema) []byte {
	tb.Helper()
	rows, _ := refPrepare([]*event{e}, schema, e.Message.Metadata.Table, "")
	require.NotNil(tb, rows[0], "the event marshals")
	return rows[0]
}

// hpLine is a line of a batch file. columns and data are JSON, as written; empty to leave them out.
func hpLine(table, columns, data string, jobID int64) string {
	var message []string
	metadata := []string{`"table":` + strconv.Quote(table)}
	if columns != "" {
		metadata = append(metadata, `"columns":`+columns)
	}
	message = append(message, `"metadata":{`+strings.Join(metadata, ",")+`}`)
	if data != "" {
		message = append(message, `"data":`+data)
	}
	return `{"message":{` + strings.Join(message, ",") + `},"metadata":{"job_id":` + strconv.FormatInt(jobID, 10) + `}}`
}

// readTime is when the batches of [newReadManager] are read and their tables prepared.
var readTime = time.Date(2026, 12, 10, 10, 0, 0, 123_000_000, time.UTC)

// newReadManager returns a manager that only reads batches and builds rows, at readTime.
func newReadManager() *ManagerV2 {
	clock := func() time.Time { return readTime }
	return &ManagerV2{base: &Manager{now: clock, logger: logger.NOP}, logger: logger.NOP, now: clock}
}

func TestReadBatch(t *testing.T) {
	m := newReadManager()
	read := func(t *testing.T, content string) ([]*event, error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "batch.txt")
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		events, err := m.readBatch(path, 0)
		return events, err
	}
	t.Run("lines as a scanner splits them", func(t *testing.T) {
		events, err := read(t, hpLine("T", `{"A":"int"}`, `{"A":1}`, 1)+"\r\n"+hpLine("U", "", `{"B":2}`, 2)+"\n"+hpLine("T", `{"A":"int"}`, "", 3))
		require.NoError(t, err)
		require.Len(t, events, 3)
		require.Equal(t, []int64{1, 2, 3}, jobIDsOf(events))
		require.Equal(t, []string{"T", "U", "T"}, lo.Map(events, func(e *event, _ int) string { return e.Message.Metadata.Table }))
		require.Equal(t, map[string]any{"A": 1.0}, events[0].Message.Data)
		require.Equal(t, map[string]string{"A": "int"}, events[2].Message.Metadata.Columns)
		require.Nil(t, events[1].Message.Metadata.Columns)
		require.Nil(t, events[2].Message.Data)
	})
	t.Run("lines longer than a block, in many blocks", func(t *testing.T) {
		big := strings.Repeat("x", readBlockBytes+1000)
		var lines []string
		for i := range 2000 {
			s := "small"
			if i%1000 == 7 {
				s = big
			}
			lines = append(lines, hpLine("T", `{"S":"string"}`, `{"S":"`+s+`"}`, int64(i)))
		}
		events, err := read(t, strings.Join(lines, "\n")+"\n")
		require.NoError(t, err)
		require.Len(t, events, len(lines))
		for i, e := range events {
			require.Equal(t, int64(i), e.Metadata.JobID)
		}
		require.Equal(t, big, events[7].Message.Data["S"])
	})
	t.Run("an empty file has no events", func(t *testing.T) {
		events, err := read(t, "")
		require.NoError(t, err)
		require.Empty(t, events)
	})
	t.Run("uuid_ts is set to the time the batch was read", func(t *testing.T) {
		events, err := read(t, hpLine("T", `{"UUID_TS":"datetime"}`, `{"UUID_TS":"x"}`, 1)+"\n"+hpLine("T", `{"UUID_TS":"datetime"}`, "", 2))
		require.NoError(t, err)
		ts := readTime.Format(misc.RFC3339Milli)
		require.Equal(t, map[string]any{"UUID_TS": ts}, events[0].Message.Data)
		require.Equal(t, map[string]any{"UUID_TS": ts}, events[1].Message.Data)
	})
	t.Run("a value that can't be decoded fails its event alone", func(t *testing.T) {
		events, err := read(t, hpLine("T", `{"A":"float"}`, `{"A":1e400,"B":1}`, 1)+"\n"+hpLine("T", `{"A":"float"}`, `{"A":1}`, 2))
		require.NoError(t, err)
		require.Len(t, events, 2)
		require.ErrorContains(t, events[0].dataErr, "encoding the value of A: decoding: ")
		require.NoError(t, events[1].dataErr)
	})
	for _, c := range []struct{ name, content string }{
		{name: "invalid JSON", content: `{"message":` + "\n"},
		{name: "an empty line", content: hpLine("T", "", `{}`, 1) + "\n\n" + hpLine("T", "", `{}`, 2) + "\n"},
		{name: "data that isn't an object", content: hpLine("T", "", `[1]`, 1) + "\n"},
		{name: "a string as data", content: hpLine("T", "", `"x"`, 1) + "\n"},
		{name: "columns that aren't strings", content: hpLine("T", `{"A":1}`, `{}`, 1) + "\n"},
		{name: "a job ID that isn't an integer", content: `{"metadata":{"job_id":1.5}}` + "\n"},
		{name: "a table that isn't a string", content: `{"message":{"metadata":{"table":1}}}` + "\n"},
	} {
		t.Run("fails on "+c.name+" as the classic path does", func(t *testing.T) {
			_, err := read(t, c.content)
			require.Error(t, err)
			for line := range strings.SplitSeq(strings.TrimSuffix(c.content, "\n"), "\n") {
				if jsonrs.Unmarshal([]byte(line), &event{}) != nil {
					return
				}
			}
			t.Fatal("the classic path reads the batch")
		})
	}
	t.Run("a missing file", func(t *testing.T) {
		_, err := m.readBatch(filepath.Join(t.TempDir(), "none"), 0)
		require.Error(t, err)
	})
}

func TestRawJSONContainer(t *testing.T) {
	for _, c := range []struct {
		name, in, want string
		ok             bool
	}{
		{name: "object", in: `{"a":{"b":[1,"x",null]}}`, want: `{"a":{"b":[1,"x",null]}}`, ok: true},
		{name: "array", in: `[1,{"k":"v"}]`, want: `[1,{"k":"v"}]`, ok: true},
		{name: "surrounding whitespace is trimmed", in: " \n{\"a\":1} \t", want: `{"a":1}`, ok: true},
		{name: "empty object", in: `{}`, want: `{}`, ok: true},
		{name: "invalid JSON stays a string", in: `{"a":`, ok: false},
		{name: "trailing data stays a string", in: `{"a":1} x`, ok: false},
		{name: "scalar number stays a string", in: `123`, ok: false},
		{name: "scalar string stays a string", in: `"x"`, ok: false},
		{name: "empty", in: `   `, ok: false},
	} {
		t.Run(c.name, func(t *testing.T) {
			raw, ok := rawJSONContainer(c.in)
			require.Equal(t, c.ok, ok)
			if ok {
				require.Equal(t, c.want, string(raw))
			}
		})
	}
}

// TestRawJSONContainerMarshalsAsJSON checks that every jsonrs library, which config selects, writes raw JSON as a JSON
// value equal to what decoding and re-encoding the string produced before, rather than as a string.
func TestRawJSONContainerMarshalsAsJSON(t *testing.T) {
	const in = `{"eventProperties":{"amount":12.5,"items":[{"sku":"a","qty":2}],"nested":{"ok":true,"none":null},"text":"q\"uote é"}}`
	raw, ok := rawJSONContainer(in)
	require.True(t, ok)
	var decoded any
	require.NoError(t, jsonrs.Unmarshal([]byte(in), &decoded))

	for _, lib := range []string{jsonrs.SonnetLib, jsonrs.JsoniterLib, jsonrs.StdLib} {
		t.Run(lib, func(t *testing.T) {
			j := jsonrs.NewWithLibrary(lib)
			viaRaw, err := j.Marshal(map[string]any{"EVENT_PROPERTIES": raw, "ID": "id-1"})
			require.NoError(t, err)
			viaDecoded, err := j.Marshal(map[string]any{"EVENT_PROPERTIES": decoded, "ID": "id-1"})
			require.NoError(t, err)
			require.JSONEq(t, string(viaDecoded), string(viaRaw))

			var row map[string]any
			require.NoError(t, json.Unmarshal(viaRaw, &row)) //nolint:forbidigo // decode with the standard library, independently of jsonrs
			require.IsType(t, map[string]any{}, row["EVENT_PROPERTIES"], "sent as a JSON object, not a string")
		})
	}
}

// sampleDiscards returns n discards with values of every kind an event holds.
func sampleDiscards(n int) []discardInfo {
	values := []any{"text", 12.5, true, nil, map[string]any{"a": []any{1.0, "b"}}, []any{"x", 2.0}, `<tag> & "quoted"`}
	discards := make([]discardInfo, n)
	for i := range discards {
		discards[i] = discardInfo{
			tableName:   "TRACKS",
			columnName:  "COLUMN_" + strconv.Itoa(i%7),
			columnValue: values[i%len(values)],
			reason:      `incompatible schema conversion from <string> to "int" & more`,
			uuidTS:      "2026-12-10T10:00:00.000Z",
			rowID:       "row-" + strconv.Itoa(i),
			receivedAt:  "2026-12-10T09:59:59.123Z",
		}
	}
	// ids and timestamps are whatever the event held
	discards[1].rowID, discards[1].receivedAt = 42.0, nil
	discards[2].rowID, discards[2].receivedAt = true, map[string]any{"z": 1.0, "a": "<b>"}
	return discards
}

// mapDiscardRows is how discard rows were built before [discardRowHP]: one map from [convertDiscardedInfosToRows], then
// another with provider-cased keys.
func mapDiscardRows(discardInfos []discardInfo) []model.Row {
	rows := convertDiscardedInfosToRows(discardInfos)
	for i, row := range rows {
		cased := make(model.Row, len(row))
		for k, v := range row {
			cased[whutils.ToProviderCase(whutils.SnowpipeStreaming, k)] = v
		}
		rows[i] = cased
	}
	return rows
}

func TestDiscardRowHPOf(t *testing.T) {
	discards := sampleDiscards(21)
	want := mapDiscardRows(discards)
	for _, lib := range []string{jsonrs.StdLib, jsonrs.SonnetLib, jsonrs.JsoniterLib} { // sonnet is the default
		t.Run(lib, func(t *testing.T) {
			json := jsonrs.NewWithLibrary(lib)
			for i, discard := range discards {
				wantRow, err := json.Marshal(want[i])
				require.NoError(t, err)
				row, err := json.Marshal(discardRowHPOf(discard))
				require.NoError(t, err)
				require.Equal(t, string(wantRow), string(row), "byte for byte, key order included")
			}
		})
	}
}

func BenchmarkDiscardRows(b *testing.B) {
	discards := sampleDiscards(1000)
	b.ReportAllocs()
	for b.Loop() {
		for _, discard := range discards {
			if _, err := jsonrs.Marshal(discardRowHPOf(discard)); err != nil {
				b.Fatal(err)
			}
		}
	}
}

// Stats.

// recordUploadStats records the stats of an upload of tables tables of chunks appends each, as Upload does.
func recordUploadStats(s *hpStats, tables, chunks int) {
	for range tables {
		for range chunks {
			s.apiTimer("append_rows")()
		}
	}
}

func TestHPStats_byTagValue(t *testing.T) {
	store, err := memstats.New()
	require.NoError(t, err)
	s := newHPStats(store, testHPDestination)
	tags := func(tag, value string) stats.Tags {
		return stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "ws-1",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "dest-1",
			"version":       "2",
			tag:             value,
		}
	}

	const goroutines, tables = 8, 5
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() { recordUploadStats(&s, tables, 3) }) // managers of several destinations record at once
	}
	wg.Wait()
	s.schemaCacheRefresh("cold").Increment()
	s.schemaCacheRefresh("cold").Increment()
	s.nullOffsetRecovery("lost").Increment()

	for name, want := range map[string]struct {
		tag, value string
		count      int
	}{
		"snowpipe_streaming_api_response_time": {tag: "api", value: "append_rows", count: goroutines * tables * 3},
	} {
		m := store.Get(name, tags(want.tag, want.value))
		require.NotNil(t, m, name)
		require.Len(t, m.Durations(), want.count, name)
	}
	require.EqualValues(t, 2, store.Get("snowpipe_streaming_schema_cache_refresh", tags("trigger", "cold")).LastValue())
	require.EqualValues(t, 1, store.Get("snowpipe_streaming_null_offset_recovery", tags("branch", "lost")).LastValue())
	require.Len(t, s.byTag.byKey, 1+1+1, "one metric per name and tag value")
	require.Same(t, s.schemaCacheRefresh("cold"), s.schemaCacheRefresh("cold"), "a metric is created once")
	require.NotSame(t, s.schemaCacheRefresh("lost"), s.nullOffsetRecovery("lost"), "metrics of other names don't collide")
}

// BenchmarkHPStats records the stats of an upload of 100 tables of 10 appends each: 1,000 per-call stats.
func BenchmarkHPStats(b *testing.B) {
	factories := map[string]func(b *testing.B) stats.Stats{
		"nop": func(*testing.B) stats.Stats { return stats.NOP },
		"memstats": func(b *testing.B) stats.Stats {
			s, err := memstats.New()
			if err != nil {
				b.Fatal(err)
			}
			return s
		},
	}
	for name, factory := range factories {
		b.Run(name, func(b *testing.B) {
			s := newHPStats(factory(b), testHPDestination)
			b.ReportAllocs()
			for b.Loop() {
				recordUploadStats(&s, 100, 10)
			}
		})
	}
}
