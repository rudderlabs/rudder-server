package snowpipestreaming

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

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
	mu          sync.Mutex // tables are prepared in parallel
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
func newTestManagerV2(t *testing.T, api *fakeHP, wh *fakeWarehouse, statsFactory stats.Stats, conf *config.Config, opts ...hpOpt) *ManagerV2 {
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

func writeBatch(t *testing.T, events ...testEvent) (string, []int64) {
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

func upload(m *ManagerV2, file string, jobIDs []int64) common.AsyncUploadOutput {
	return m.Upload(context.Background(), &common.AsyncDestinationStruct{
		ImportingJobIDs: jobIDs,
		FileName:        file,
		Count:           len(jobIDs),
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

// hpTestTags are the tags of testHPDestination's metrics, with extra ones.
func hpTestTags(extra stats.Tags) stats.Tags {
	return lo.Assign(stats.Tags{"module": "batch_router", "workspaceId": "ws-1", "destType": "SNOWPIPE_STREAMING", "destinationId": "dest-1", "version": "2"}, extra)
}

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
		require.Equal(t, importInfo{ChannelID: "dest-1-rudder-0", Offset: "1003", FirstOffset: "1001", Table: "TRACKS", Count: 3, Version: versionHP, Schema: "RUDDER", Database: "DB", Account: "XY12345"}, *infos[0])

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
		require.Positive(t, statsStore.Get("snowpipe_streaming_schema_cache_miss_on_send", stats.Tags{
			"module": "batch_router", "workspaceId": "ws-1", "destType": "SNOWPIPE_STREAMING", "destinationId": "dest-1", "version": "2",
		}).LastValue())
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

	t.Run("a failed append whose channel can't be reopened keeps the accepted chunks importing for poll", func(t *testing.T) {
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
		require.Equal(t, []int64{1}, out.ImportingJobIDs, "chunk 1 was accepted: poll confirms it")
		require.Equal(t, []int64{2, 3}, out.FailedJobIDs)
		_, infos := importIDOf(t, out)
		require.Equal(t, "1", infos[0].Offset)
		require.True(t, m.state.channels["TRACKS"].isBroken, "the channel is reopened before its next append")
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
		for _, ch := range api.channels {
			ch.rowErrors, ch.lastErrorOffset = 1, "1"
		}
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
		for _, ch := range api.channels {
			ch.rowErrors, ch.lastErrorOffset = 1, "5" // below this import's offsets
		}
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
		m.state.channels["TRACKS"].isBroken = true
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
		require.Equal(t, "1", infos[1].FirstOffset)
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

// An import written to an account that is no longer the destination's fails, without reopening any channel: the
// current account's channel of the same name is another one.
func TestManagerV2AccountChangedMidImport(t *testing.T) {
	otherAccount := func(m *ManagerV2) {
		destination := *testHPDestination
		destination.Config = maps.Clone(testHPDestination.Config)
		destination.Config["account"] = "ab67890"
		m.destination = &destination
	}

	t.Run("the import fails without touching the new account", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(1))
		importID, infos := importIDOf(t, upload(m, file, jobIDs))
		require.Equal(t, "XY12345", infos[0].Account, "normalised: account identifiers are case-insensitive")

		rebuilt := newTestManagerV2(t, api, wh, stats.NOP, conf, withState(m.state))
		otherAccount(rebuilt)
		api.statusErr = errors.New("the channel's status must not be read") // it would keep the import in progress
		opens := api.opens
		res := poll(rebuilt, importID)
		require.True(t, res.HasFailed)
		require.Equal(t, opens, api.opens, "nothing reopened")
		var failed []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &failed))
		require.Nil(t, failed[0].FailedJobIds, "all of the import's jobs are retried")
		require.False(t, failed[0].Aborted)
	})

	t.Run("imports without an account are polled as before", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(1))
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		infos[0].Account = ""
		raw, err := jsonrs.Marshal(infos)
		require.NoError(t, err)

		rebuilt := newTestManagerV2(t, api, wh, stats.NOP, conf, withState(m.state))
		otherAccount(rebuilt)
		api.statusErr = errors.New("connection reset")
		require.True(t, poll(rebuilt, string(raw)).InProgress, "the channel's status is read, as before")
	})

	t.Run("the same account with another casing is the same account", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(1))
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		infos[0].Account = "xy12345" // as recorded before accounts were normalised
		raw, err := jsonrs.Marshal(infos)
		require.NoError(t, err)

		rebuilt := newTestManagerV2(t, api, wh, stats.NOP, conf, withState(m.state))
		destination := *testHPDestination
		destination.Config = maps.Clone(testHPDestination.Config)
		destination.Config["account"] = " Xy12345 "
		rebuilt.destination = &destination
		api.commit()
		opens := api.opens
		res := poll(rebuilt, string(raw))
		require.True(t, res.Complete)
		require.False(t, res.HasFailed, "the import is checked on its channel, and found committed")
		require.Equal(t, opens, api.opens, "nothing reopened")
		require.Contains(t, rebuilt.state.channels, "TRACKS", "the account's channels are kept")
	})
}

// When an append fails and its channel can't be reopened, it may still have landed, only its response lost. Its end
// offset is then recorded on the import: if Snowflake commits it, the chunks accepted before it landed too.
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
		require.Equal(t, []int64{1, 2}, out.ImportingJobIDs)
		require.Equal(t, []int64{3, 4}, out.FailedJobIDs, "job 3 is retried: at worst duplicated, never lost")
		importID, infos := importIDOf(t, out)
		require.Equal(t, "2", infos[0].Offset)
		require.Equal(t, "3", infos[0].UnconfirmedOffset)
		require.True(t, m.state.channels["TRACKS"].isBroken)

		api.appendErr, api.openErr = nil, nil
		api.commit() // the committed offset is now 3, chunk 2's end offset, not the import's own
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

// rejectRows makes Snowflake report one more rejected row on the table's channel, in the append ending at offset.
func rejectRows(api *fakeHP, table, offset string) {
	api.mu.Lock()
	defer api.mu.Unlock()
	for k, ch := range api.channels {
		if strings.HasPrefix(k, table+"-STREAMING/") {
			ch.rowErrors++
			ch.lastErrorOffset = offset
		}
	}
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
		rejectRows(api, "TRACKS", "1")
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
		rejectRows(api, "TRACKS", "2")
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
		rejectRows(api, "TRACKS", "2")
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

func TestResolveImport(t *testing.T) {
	for _, tc := range []struct {
		name                                              string
		committed, appended, first, expected, unconfirmed string
		state                                             importState
		failed                                            *failedJobIds
	}{
		{name: "fresh channel, rows pending", committed: "", appended: "10", first: "1", expected: "10", state: importInProgress},
		{name: "empty offset, rows not pending", committed: "", appended: "", first: "1", expected: "10", state: importFailed},
		{name: "empty offset, older rows pending", committed: "", appended: "5", first: "1", expected: "10", state: importFailed},
		{name: "committed equals expected", committed: "10", appended: "", first: "1", expected: "10", state: importCommitted},
		{name: "committed above the import is not its own", committed: "12", appended: "", first: "1", expected: "10", state: importFailed},
		{name: "rows lost", committed: "4", appended: "", first: "1", expected: "10", state: importFailed, failed: &failedJobIds{Start: 5, End: 10}},
		{name: "flushing", committed: "4", appended: "10", first: "1", expected: "10", state: importInProgress},
		{name: "negative job ids", committed: "-5", appended: "", first: "-6", expected: "-2", state: importFailed, failed: &failedJobIds{Start: -4, End: -2}},
		{name: "earlier higher offset, rows pending", committed: "9000", appended: "303", first: "301", expected: "303", state: importInProgress},
		{name: "earlier higher offset, rows not pending", committed: "9000", appended: "", first: "301", expected: "303", state: importFailed},
		{name: "committed below the import", committed: "100", appended: "", first: "301", expected: "303", state: importFailed},
		{name: "no first offset", committed: "4", appended: "", first: "", expected: "10", state: importFailed, failed: &failedJobIds{Start: 5, End: 10}},
		{name: "unconfirmed append landed, rows appended here", committed: "12", appended: "10", first: "1", expected: "10", unconfirmed: "12", state: importCommitted},
		{name: "unconfirmed append landed, after a restart", committed: "12", appended: "", first: "1", expected: "10", unconfirmed: "12", state: importCommitted},
		{name: "unconfirmed append not committed yet", committed: "4", appended: "10", first: "1", expected: "10", unconfirmed: "12", state: importInProgress},
		{name: "unconfirmed append lost", committed: "4", appended: "", first: "1", expected: "10", unconfirmed: "12", state: importFailed, failed: &failedJobIds{Start: 5, End: 10}},
		{name: "only the unconfirmed offset itself covers the import", committed: "13", appended: "", first: "1", expected: "10", unconfirmed: "12", state: importFailed},
		{name: "nothing committed with an unconfirmed offset", committed: "", appended: "", first: "1", expected: "10", unconfirmed: "12", state: importFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, failed, _ := resolveImport(tc.committed, tc.appended, tc.first, tc.expected, tc.unconfirmed)
			require.Equal(t, tc.state, state)
			require.Equal(t, tc.failed, failed)
		})
	}
	_, _, err := resolveImport("", "", "", "not a number", "")
	require.Error(t, err)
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

func TestPrepareValuesHP(t *testing.T) {
	schema := whutils.ModelTableSchema{"J": "json", "S": "string", "N": "int"}
	var e event
	e.Message.Data = map[string]any{
		"J":  `{"a":[1,2]}`,
		"S":  []any{"x"},
		"N":  1,
		"J2": "plain",
	}
	schema["J2"] = "json"
	prepareValuesHP(&e, schema)
	require.IsType(t, json.RawMessage{}, e.Message.Data["J"], "JSON strings in json columns are kept as raw JSON, not decoded")
	require.JSONEq(t, `{"a":[1,2]}`, string(e.Message.Data["J"].(json.RawMessage)))
	row, err := jsonrs.Marshal(e.Message.Data)
	require.NoError(t, err)
	require.JSONEq(t, `{"J":{"a":[1,2]},"S":"[\"x\"]","N":1,"J2":"plain"}`, string(row), "raw JSON is sent as a JSON value, not a string")
	require.Equal(t, `["x"]`, e.Message.Data["S"])
	require.Equal(t, 1, e.Message.Data["N"])
	require.Equal(t, "plain", e.Message.Data["J2"], "scalar strings stay strings")

	// Iceberg tables store json values in varchar columns, read back as string: objects and arrays are sent as JSON
	// text, and are not discarded.
	var iceberg event
	iceberg.Message.Metadata.Columns = map[string]string{"P": "json", "A": "json"}
	iceberg.Message.Data = map[string]any{
		"P":           map[string]any{"k": "v"},
		"A":           []any{1},
		"ID":          "id-1",
		"RECEIVED_AT": "2026-11-30T00:00:00Z",
	}
	icebergSchema := whutils.ModelTableSchema{"P": "string", "A": "string", "ID": "string", "RECEIVED_AT": "datetime"}
	m := &ManagerV2{logger: logger.NOP, now: time.Now}
	discards := m.prepareEvents(&uploadInfo{tableName: "T", events: []*event{&iceberg}}, icebergSchema)
	require.Empty(t, discards)
	require.JSONEq(t, `{"k":"v"}`, iceberg.Message.Data["P"].(string))
	require.Equal(t, `[1]`, iceberg.Message.Data["A"])

	// The classic path is unchanged: slices are still marshalled by discard detection.
	var classic event
	classic.Message.Metadata.Columns = map[string]string{"J": "json"}
	classic.Message.Data = map[string]any{"J": []any{1}}
	getDiscardedRecordsFromEvent(logger.NOP, &classic, whutils.ModelTableSchema{"J": "json"}, "T", "")
	require.Equal(t, "[1]", classic.Message.Data["J"])
}

type recordingManager struct {
	name  string
	calls *[]string
}

func (r recordingManager) Transform(*jobsdb.JobT) (string, error) { return "", nil }
func (r recordingManager) Upload(context.Context, *common.AsyncDestinationStruct) common.AsyncUploadOutput {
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
	conf.Set("BatchRouter.SNOWPIPE_STREAMING.asyncWorker.enabled", true)
	d, ok := NewManager(conf, logger.NOP, stats.NOP, testHPDestination).(*Dispatcher)
	require.True(t, ok)
	d.v1 = recordingManager{name: "v1", calls: &calls}
	d.v2 = recordingManager{name: "v2", calls: &calls}

	ctx := context.Background()
	d.Upload(ctx, &common.AsyncDestinationStruct{})
	conf.Set("SnowpipeStreaming.dest-1.highPerformance.enabled", true)
	d.Upload(ctx, &common.AsyncDestinationStruct{})
	conf.Set("SnowpipeStreaming.dest-1.highPerformance.enabled", false)
	conf.Set("SnowpipeStreaming.highPerformance.enabled", true)
	d.Upload(ctx, &common.AsyncDestinationStruct{})
	require.Equal(t, []string{"v1.Upload", "v2.Upload", "v1.Upload"}, calls, "the destination setting wins over the global one")

	// The workspace setting wins over the global one, and the destination setting over both.
	calls = nil
	wsConf := config.New()
	wsConf.Set("BatchRouter.SNOWPIPE_STREAMING.asyncWorker.enabled", true)
	wd, ok := NewManager(wsConf, logger.NOP, stats.NOP, testHPDestination).(*Dispatcher)
	require.True(t, ok)
	wd.v1 = recordingManager{name: "v1", calls: &calls}
	wd.v2 = recordingManager{name: "v2", calls: &calls}
	wsConf.Set("SnowpipeStreaming.highPerformance.enabled", true)
	wsConf.Set("SnowpipeStreaming.ws-1.highPerformance.enabled", false)
	wd.Upload(ctx, &common.AsyncDestinationStruct{})
	wsConf.Set("SnowpipeStreaming.highPerformance.enabled", false)
	wsConf.Set("SnowpipeStreaming.ws-1.highPerformance.enabled", true)
	wd.Upload(ctx, &common.AsyncDestinationStruct{})
	wsConf.Set("SnowpipeStreaming.dest-1.highPerformance.enabled", false)
	wd.Upload(ctx, &common.AsyncDestinationStruct{})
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
	conf.Set("BatchRouter.SNOWPIPE_STREAMING.asyncWorker.enabled", true)
	d, ok := NewManager(conf, logger.NOP, stats.NOP, &destination).(*Dispatcher)
	require.True(t, ok)
	d.v1 = recordingManager{name: "v1", calls: &calls}
	d.v2 = recordingManager{name: "v2", calls: &calls}

	ctx := context.Background()
	d.Upload(ctx, &common.AsyncDestinationStruct{})
	conf.Set("SnowpipeStreaming.dest-1.highPerformance.enabled", true)
	d.Upload(ctx, &common.AsyncDestinationStruct{})
	require.Equal(t, []string{"v1.Upload", "v2.Upload"}, calls)
}

// The high-performance path needs the async worker: without it, uploads stay on the classic path, while imports
// already started on the high-performance path still finish there.
func TestDispatcherNeedsAsyncWorker(t *testing.T) {
	var calls []string
	conf := config.New()
	conf.Set("SnowpipeStreaming.highPerformance.enabled", true)
	d, ok := NewManager(conf, logger.NOP, stats.NOP, testHPDestination).(*Dispatcher)
	require.True(t, ok)
	d.v1 = recordingManager{name: "v1", calls: &calls}
	d.v2 = recordingManager{name: "v2", calls: &calls}
	warnings := &warnCounter{Logger: logger.NOP}
	d.logger = warnings

	ctx := context.Background()
	d.Upload(ctx, &common.AsyncDestinationStruct{})
	d.Poll(ctx, common.AsyncPoll{ImportId: `[{"channelId":"c","offset":"1","table":"T","version":2}]`})
	d.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: `[{"table":"T","version":2}]`})
	d.Upload(ctx, &common.AsyncDestinationStruct{})
	d.Upload(ctx, &common.AsyncDestinationStruct{})
	require.Equal(t, []string{"v1.Upload", "v2.Poll", "v2.GetUploadStats", "v1.Upload", "v1.Upload"}, calls)
	require.EqualValues(t, 1, warnings.n.Load(), "warned once, not on every upload")
}

// warnCounter counts the warnings logged.
type warnCounter struct {
	logger.Logger
	n atomic.Int32
}

func (w *warnCounter) Warnn(string, ...logger.Field) { w.n.Add(1) }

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

func TestIsConnectionRejected(t *testing.T) {
	rejected := map[string]error{
		"role doesn't exist":    &gosnowflake.SnowflakeError{Number: gosnowflake.ErrRoleNotExist, SQLState: gosnowflake.SQLStateConnectionRejected},
		"database or warehouse": &gosnowflake.SnowflakeError{Number: gosnowflake.ErrObjectNotExistOrAuthorized},
		"any rejected login":    &gosnowflake.SnowflakeError{Number: 390420, SQLState: gosnowflake.SQLStateConnectionRejected},
	}
	for name, err := range rejected {
		require.True(t, isConnectionRejected(fmt.Errorf("SF: snowflake alter session error : (%w)", err)), name)
	}
	require.False(t, isConnectionRejected(&gosnowflake.SnowflakeError{Number: 2003, SQLState: "42S02"}), "a missing table is not a rejected connection")
	require.False(t, isConnectionRejected(errors.New("dial tcp: i/o timeout")), "network errors are retried")
}
