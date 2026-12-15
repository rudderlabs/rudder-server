package snowpipestreaming

import (
	"bytes"
	"cmp"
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
	"testing/synctest"
	"time"
	"unsafe"
	"weak"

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
	// onStatus runs on every status read, before it is answered, with the number of reads so far (from 1), e.g. to
	// commit pending appends while the manager waits for them.
	onStatus    func(f *fakeHP, n int)
	statusReads int
	dropped     int      // appends made with a stale token
	order       []string // pipes of the accepted appends, in order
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
	f.statusReads++
	if f.onStatus != nil {
		f.onStatus(f, f.statusReads)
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

	// Namespace reads from INFORMATION_SCHEMA, once SHOW COLUMNS IN SCHEMA is truncated.
	informationSchemaReads int
	informationSchemaErr   error

	addedColumns  []string
	loseColumns   bool // AddColumns succeeds without adding anything
	addColumnsErr error
	// createSchemaErr and createTableErr fail CREATE SCHEMA and CREATE TABLE.
	createSchemaErr, createTableErr error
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

func (w *fakeWarehouse) InformationSchemaColumns(context.Context) (map[string]whutils.ModelTableSchema, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.informationSchemaReads++
	if w.informationSchemaErr != nil {
		return nil, w.informationSchemaErr
	}
	return w.allTables(), nil
}

func (w *fakeWarehouse) CreateSchema(context.Context) error { return w.createSchemaErr }

func (w *fakeWarehouse) CreateTable(_ context.Context, table string, schema whutils.ModelTableSchema) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.createTableErr != nil {
		return w.createTableErr
	}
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

// Withn keeps counting the warnings of the loggers derived from it.
func (w *warnCounter) Withn(...logger.Field) logger.Logger { return w }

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
	if !conf.IsSet("SnowpipeStreaming.HP.pendingCommitWait") {
		conf.Set("SnowpipeStreaming.HP.pendingCommitWait", "0s") // tests that wait for pending commits set it
	}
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

// firstLane is the key of the pod's channel for the first lane of the table: its only channel unless
// SnowpipeStreaming.HP.channelsPerTable is above 1.
func firstLane(table string) channelKey {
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
		require.Equal(t, importInfo{
			ChannelID: "dest-1-rudder-0", Offset: "1003", FirstOffset: "1001", Table: "TRACKS", Count: 3, Version: versionHP, Schema: "RUDDER", Database: "DB", Account: "XY12345",
			ChunkEnds: []int64{1003}, ChunkRows: []int{3}, RowsErrorBaseline: lo.ToPtr(int64(0)),
		}, *infos[0])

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

	t.Run("a permanent error adding columns aborts the batch", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		wh.tables["TRACKS"] = whutils.ModelTableSchema{"ID": "string"}
		wh.addColumnsErr = &gosnowflake.SnowflakeError{Number: 3001, SQLState: "42501", Message: "insufficient privileges"}

		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.AbortJobIDs)
		require.Zero(t, api.appends)
	})

	t.Run("a transient error adding columns fails the batch for a retry", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		wh.tables["TRACKS"] = whutils.ModelTableSchema{"ID": "string"}
		wh.addColumnsErr = &gosnowflake.SnowflakeError{Number: 604, SQLState: "57014", Message: "statement cancelled"}

		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.FailedJobIDs)
		require.Empty(t, out.AbortJobIDs)
		require.Zero(t, api.appends)
	})

	t.Run("creating the table: a timeout fails the batch, a missing privilege aborts it", func(t *testing.T) {
		for name, tc := range map[string]struct {
			err   error
			abort bool
		}{
			"timeout":           {err: context.DeadlineExceeded},
			"connection reset":  {err: errors.New("read tcp: connection reset by peer")},
			"missing privilege": {err: &gosnowflake.SnowflakeError{Number: 3001, SQLState: "42501"}, abort: true},
			"invalid type":      {err: &gosnowflake.SnowflakeError{Number: 2040, SQLState: "0A000"}, abort: true},
		} {
			t.Run(name, func(t *testing.T) {
				api, wh := newFakeHP(), newFakeWarehouse()
				m := newTestManagerV2(t, api, wh, stats.NOP, nil)
				wh.createTableErr = tc.err
				file, jobIDs := writeBatch(t, track(1))
				out := upload(m, file, jobIDs)
				if tc.abort {
					require.Equal(t, jobIDs, out.AbortJobIDs)
					require.Empty(t, out.FailedJobIDs)
				} else {
					require.Equal(t, jobIDs, out.FailedJobIDs)
					require.Empty(t, out.AbortJobIDs)
				}
				require.Zero(t, api.appends)
			})
		}
	})

	t.Run("creating the schema: a transient error fails the batch", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		wh.createTableErr = &gosnowflake.SnowflakeError{Number: 2003, SQLState: "02000"} // schema missing: create it first
		wh.createSchemaErr = errors.New("i/o timeout")
		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.FailedJobIDs)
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
		require.True(t, m.state.channels[firstLane("TRACKS")].isBroken, "the channel is reopened before its next append")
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
		m.state.channels[firstLane("TRACKS")].isBroken = true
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

	t.Run("a 400 on channel open fails the batch for a retry", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		api.openErr = func(restapi.ChannelRef) error {
			return &restapi.APIError{StatusCode: http.StatusBadRequest, Code: "ERR_SOMETHING_TRANSIENT"}
		}
		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.FailedJobIDs)
		require.Empty(t, out.AbortJobIDs)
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
		require.Contains(t, rebuilt.state.channels, firstLane("TRACKS"), "the account's channels are kept")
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
		require.True(t, m.state.channels[firstLane("TRACKS")].isBroken)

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

// TestManagerV2ChunkEnds checks that imports are resolved, and rejections narrowed, by the end offsets of their chunks.
func TestManagerV2ChunkEnds(t *testing.T) {
	onePerChunk := withMaxChunkRawBytes(1) // one row per chunk, so each job ends its own append

	t.Run("the import records each chunk's end", func(t *testing.T) {
		m := newTestManagerV2(t, newFakeHP(), newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		require.Len(t, infos, 1)
		require.Equal(t, []int64{1, 2, 3}, infos[0].ChunkEnds)
		require.Equal(t, []int{1, 1, 1}, infos[0].ChunkRows)
		require.NotNil(t, infos[0].RowsErrorBaseline)
	})

	t.Run("only the rejected chunk's jobs are aborted", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		rejectRows(api, "TRACKS", "2")
		res := poll(m, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.Equal(t, []int64{2}, st.Metadata.AbortedKeys)
		require.ElementsMatch(t, []int64{1, 3}, st.Metadata.SucceededKeys, "the rows of the other chunks landed")
		require.Empty(t, st.Metadata.FailedKeys, "nothing retried: that would duplicate the rows that landed")
	})

	t.Run("after a restart, a rejection is still narrowed to its chunk", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		rejectRows(api, "TRACKS", "3")

		restarted := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		res := poll(restarted, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, restarted, file, jobIDs, res.FailedJobParameters)
		require.Equal(t, []int64{3}, st.Metadata.AbortedKeys)
		require.ElementsMatch(t, []int64{1, 2}, st.Metadata.SucceededKeys)
	})

	t.Run("an earlier batch's offset within the import's range doesn't mark its jobs succeeded", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		file, jobIDs := writeBatch(t, track(1001), track(1042), track(2500), track(3000))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		// The appends are lost, and the channel's committed offset is one an earlier batch left: 2000, within 1001–3000.
		api.mu.Lock()
		for _, ch := range api.channels {
			earlier := "2000"
			ch.pending, ch.offset = nil, &earlier
		}
		api.mu.Unlock()

		restarted := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		res := poll(restarted, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, restarted, file, jobIDs, res.FailedJobParameters)
		require.ElementsMatch(t, jobIDs, st.Metadata.FailedKeys, "none of the import landed: all of it is retried")
		require.Empty(t, st.Metadata.SucceededKeys)
	})

	t.Run("a partial commit marks only the committed chunks succeeded", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		file, jobIDs := writeBatch(t, track(1001), track(1042), track(2500), track(3000))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commitTable("TRACKS", 2) // up to 1042; the other appends are then lost
		api.mu.Lock()
		for _, ch := range api.channels {
			ch.pending = nil
		}
		api.mu.Unlock()

		restarted := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		res := poll(restarted, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, restarted, file, jobIDs, res.FailedJobParameters)
		require.ElementsMatch(t, []int64{1001, 1042}, st.Metadata.SucceededKeys)
		require.ElementsMatch(t, []int64{2500, 3000}, st.Metadata.FailedKeys)
	})
}

// TestManagerV2AwaitsPendingCommits checks that a channel isn't reopened while rows it accepted may still commit: the
// reopen would discard them, only for them to be resent.
func TestManagerV2AwaitsPendingCommits(t *testing.T) {
	waiting := func(wait string) *config.Config {
		conf := config.New()
		conf.Set("SnowpipeStreaming.HP.pendingCommitWait", wait)
		conf.Set("SnowpipeStreaming.HP.pendingCommitPollInterval", "10ms")
		return conf
	}
	commitAll := func(f *fakeHP) {
		for _, ch := range f.channels {
			f.commitN(ch, len(ch.pending))
		}
	}

	t.Run("after a failed append, the accepted chunks commit before the reopen", func(t *testing.T) {
		for wait, importing := range map[string][]int64{"5s": {1}, "0s": nil} {
			t.Run("wait "+wait, func(t *testing.T) {
				api := newFakeHP()
				api.appendErr = func(_ restapi.ChannelRef, n int) error {
					if n == 2 {
						return &restapi.APIError{StatusCode: http.StatusServiceUnavailable}
					}
					return nil
				}
				api.onStatus = func(f *fakeHP, _ int) { commitAll(f) } // Snowflake commits while the manager waits
				m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, waiting(wait), withMaxChunkRawBytes(1))
				file, jobIDs := writeBatch(t, track(1), track(2), track(3))
				out := upload(m, file, jobIDs)
				require.Equal(t, importing, out.ImportingJobIDs, "without the wait, the reopen discards the accepted chunk")
				require.ElementsMatch(t, lo.Without(jobIDs, importing...), out.FailedJobIDs)
			})
		}
	})

	t.Run("after a restart, rows still committing aren't discarded by recovery", func(t *testing.T) {
		for wait, failed := range map[string]bool{"5s": false, "0s": true} {
			t.Run("wait "+wait, func(t *testing.T) {
				api := newFakeHP()
				m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, waiting(wait))
				file, jobIDs := writeBatch(t, track(1), track(2))
				importID, _ := importIDOf(t, upload(m, file, jobIDs))

				// The restarted process doesn't know it appended the rows: the first read finds them not committed, and
				// they commit while recovery waits.
				api.onStatus = func(f *fakeHP, n int) {
					if n >= 2 {
						commitAll(f)
					}
				}
				restarted := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, waiting(wait))
				res := poll(restarted, importID)
				require.Equal(t, failed, res.HasFailed)
				if !failed {
					require.Len(t, api.committedRows("TRACKS"), 2, "landed once")
				}
			})
		}
	})
}

func TestManagerV2StepStats(t *testing.T) {
	api, wh := newFakeHP(), newFakeWarehouse()
	statsStore, err := memstats.New()
	require.NoError(t, err)
	m := newTestManagerV2(t, api, wh, statsStore, nil)

	timed := func(name string, extra stats.Tags) {
		t.Helper()
		measurement := statsStore.Get(name, hpTestTags(extra))
		require.NotNil(t, measurement, "%s %v not recorded", name, extra)
		require.NotEmpty(t, measurement.Durations(), "%s %v not recorded", name, extra)
	}
	observed := func(name string) []float64 {
		t.Helper()
		measurement := statsStore.Get(name, hpTestTags(nil))
		require.NotNil(t, measurement, "%s not recorded", name)
		return measurement.Values()
	}

	file, jobIDs := writeBatch(t, track(1001), track(1002), track(1003))
	out := upload(m, file, jobIDs)
	require.Empty(t, out.FailedJobIDs)
	importID, _ := importIDOf(t, out)

	for _, step := range []string{"read_events", "group_tables", "read_namespace", "prepare_tables", "send_discards", "send_rows", "total"} {
		timed("snowpipe_streaming_upload_step_duration", stats.Tags{"step": step})
	}
	for _, step := range []string{"ensure_schema", "prepare_events", "channel", "marshal", "chunk", "append"} {
		timed("snowpipe_streaming_table_step_duration", stats.Tags{"step": step})
	}
	timed("snowpipe_streaming_upload_slowest_table_duration", nil)
	require.Equal(t, []float64{1}, observed("snowpipe_streaming_upload_tables"))
	require.Equal(t, []float64{1}, observed("snowpipe_streaming_table_chunks"))
	require.Equal(t, []float64{3}, observed("snowpipe_streaming_upload_slowest_table_rows"))

	require.True(t, poll(m, importID).InProgress)
	require.Empty(t, statsStore.Get("snowpipe_streaming_commit_latency", hpTestTags(nil)).Durations(), "nothing committed yet")

	api.commit()
	res := poll(m, importID)
	require.True(t, res.Complete)
	require.False(t, res.HasFailed)

	for _, step := range []string{"fetch_statuses", "resolve", "recover_failed", "total"} {
		timed("snowpipe_streaming_poll_step_duration", stats.Tags{"step": step})
	}
	timed("snowpipe_streaming_commit_latency", nil)
	require.Len(t, statsStore.Get("snowpipe_streaming_commit_latency", hpTestTags(nil)).Durations(), 1, "timed once, when the import commits")
	require.Equal(t, []float64{1, 1}, observed("snowpipe_streaming_poll_imports"), "each poll checks the one pending import")
}

// The destination's state: the shared SQL session.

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

func TestSharedSession(t *testing.T) {
	t.Run("is reused across uploads", func(t *testing.T) {
		sessions := &countedSessions{wh: newFakeWarehouse()}
		m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil)
		uploadTo(t, m, testHPDestination, "TRACKS", 1)
		uploadTo(t, m, testHPDestination, "PAGES", 2)
		opened := sessions.opened()
		require.Len(t, opened, 1, "one session for both uploads")
		require.Zero(t, opened[0].closed.Load())
	})

	t.Run("is closed once idle, and opened again by the next upload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const idle = 5 * time.Minute
			sessions := &countedSessions{wh: newFakeWarehouse()}
			m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil)
			uploadTo(t, m, testHPDestination, "TRACKS", 1)

			time.Sleep(idle - time.Second)
			uploadTo(t, m, testHPDestination, "PAGES", 2) // a use restarts the idle time
			time.Sleep(idle - time.Second)
			synctest.Wait()
			require.Zero(t, sessions.opened()[0].closed.Load(), "not idle for long enough since its last use")

			time.Sleep(2 * time.Second)
			synctest.Wait()
			require.EqualValues(t, 1, sessions.opened()[0].closed.Load(), "closed once idle")
			m.state.mu.Lock()
			require.Nil(t, m.state.session)
			m.state.mu.Unlock()

			uploadTo(t, m, testHPDestination, "SCREENS", 3)
			require.Len(t, sessions.opened(), 2, "a new session once the idle one is closed")
		})
	})

	t.Run("is replaced once older than its max age, however busy", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sessions := &countedSessions{wh: newFakeWarehouse()}
			m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil) // 1h by default
			uploadTo(t, m, testHPDestination, "TRACKS", 1)

			// Uploads every 4 minutes never let the session go idle for 5.
			jobID := int64(2)
			for elapsed := 4 * time.Minute; elapsed < time.Hour; elapsed += 4 * time.Minute {
				time.Sleep(4 * time.Minute)
				uploadTo(t, m, testHPDestination, "T"+strconv.FormatInt(jobID, 10), jobID)
				jobID++
			}
			require.Len(t, sessions.opened(), 1, "reused while younger than an hour")

			time.Sleep(4 * time.Minute) // an hour and 4 minutes since it was opened
			uploadTo(t, m, testHPDestination, "PAGES", jobID)
			opened := sessions.opened()
			require.Len(t, opened, 2, "replaced at the first upload past its max age")
			require.EqualValues(t, 1, opened[0].closed.Load(), "the old session is closed")
			require.Zero(t, opened[1].closed.Load())
		})
	})

	t.Run("has no max age when it is zero", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			conf := config.New()
			conf.Set("SnowpipeStreaming.HP.sessionMaxAge", "0s")
			conf.Set("SnowpipeStreaming.HP.sessionIdleTimeout", "24h")
			sessions := &countedSessions{wh: newFakeWarehouse()}
			m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), conf)
			uploadTo(t, m, testHPDestination, "TRACKS", 1)
			time.Sleep(3 * time.Hour)
			uploadTo(t, m, testHPDestination, "PAGES", 2)
			require.Len(t, sessions.opened(), 1)
		})
	})

	t.Run("is closed after every upload when the idle timeout is zero", func(t *testing.T) {
		conf := config.New()
		conf.Set("SnowpipeStreaming.HP.sessionIdleTimeout", "0s")
		sessions := &countedSessions{wh: newFakeWarehouse()}
		m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), conf)
		uploadTo(t, m, testHPDestination, "TRACKS", 1)
		uploadTo(t, m, testHPDestination, "PAGES", 2)
		opened := sessions.opened()
		require.Len(t, opened, 2)
		require.EqualValues(t, 1, opened[0].closed.Load())
		require.EqualValues(t, 1, opened[1].closed.Load())
	})

	t.Run("isn't reused once the credentials change", func(t *testing.T) {
		sessions := &countedSessions{wh: newFakeWarehouse()}
		m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil)
		uploadTo(t, m, testHPDestination, "TRACKS", 1)

		rotated := *testHPDestination
		rotated.Config = maps.Clone(testHPDestination.Config)
		rotated.Config["privateKey"] = "a rotated key"
		uploadTo(t, m, &rotated, "PAGES", 2)

		opened := sessions.opened()
		require.Len(t, opened, 2, "a new session for the new credentials")
		require.EqualValues(t, 1, opened[0].closed.Load(), "the session with the old credentials is closed")
		require.Equal(t, "a rotated key", opened[1].conf.PrivateKey)
		require.Zero(t, opened[1].closed.Load())
	})

	t.Run("isn't reused by the manager batchrouter builds for a new config", func(t *testing.T) {
		sessions := &countedSessions{wh: newFakeWarehouse()}
		state := newHPStates().get(testHPDestination.ID)
		old := newSessionTestManager(t, sessions, state, nil)
		uploadTo(t, old, testHPDestination, "TRACKS", 1)

		rebuilt := newSessionTestManager(t, sessions, state, nil)
		uploadTo(t, rebuilt, testHPDestination, "PAGES", 2)

		opened := sessions.opened()
		require.Len(t, opened, 2, "the new manager opens its own session")
		require.EqualValues(t, 1, opened[0].closed.Load(), "the old manager's session is closed")
		require.Zero(t, opened[1].closed.Load())
	})
}

// Upload: tables sent in parallel, whole, with their discards.

// inflightHP counts the appends in flight. With a gate, each append waits until want appends are in flight at once,
// which only happens if tables are sent in parallel.
type inflightHP struct {
	*fakeHP
	inflight, max atomic.Int64
	want          int64
	gate          chan struct{}
	open          sync.Once
}

func (f *inflightHP) AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	n := f.inflight.Add(1)
	defer f.inflight.Add(-1)
	for m := f.max.Load(); n > m && !f.max.CompareAndSwap(m, n); m = f.max.Load() {
	}
	if f.gate != nil {
		if n >= f.want {
			f.open.Do(func() { close(f.gate) })
		}
		select {
		case <-f.gate:
		case <-time.After(5 * time.Second): // not parallel: let the test fail on max rather than hang
		}
	}
	return f.fakeHP.AppendRows(ctx, ref, req)
}

func newParallelManager(t *testing.T, api hpAPI, wh *fakeWarehouse, concurrency int) *ManagerV2 {
	conf := config.New()
	conf.Set("SnowpipeStreaming.HP.uploadConcurrency", concurrency)
	return newTestManagerV2(t, api, wh, stats.NOP, conf)
}

func TestUploadSendsTablesInParallel(t *testing.T) {
	tables := []string{"TRACKS", "PAGES", "SCREENS", "IDENTIFIES"}
	batch := func() []testEvent {
		var events []testEvent
		for i, table := range tables {
			events = append(events, tableEvent(table, int64(i+1)), tableEvent(table, int64(i+11)))
		}
		return events
	}

	t.Run("up to uploadConcurrency tables append at the same time, each on its own channel", func(t *testing.T) {
		api := &inflightHP{fakeHP: newFakeHP(), want: int64(len(tables)), gate: make(chan struct{})}
		m := newParallelManager(t, api, newFakeWarehouse(), len(tables))

		file, jobIDs := writeBatch(t, batch()...)
		out := upload(m, file, jobIDs)
		require.Empty(t, out.FailedJobIDs, out.FailedReason)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		require.EqualValues(t, len(tables), api.max.Load(), "every table's first append was in flight at once")

		_, infos := importIDOf(t, out)
		require.Len(t, infos, len(tables))
		for i, table := range tables {
			appends := api.appendsOf(table)
			require.Len(t, appends, 1, table)
			require.Len(t, appends[0].rows, 2, table)
			info := infos[i]
			require.Equal(t, table, info.Table, "imports keep the tables' order")
			require.Equal(t, appends[0].end, info.Offset, table)
		}
	})

	t.Run("with uploadConcurrency 1, tables are sent one at a time, as before", func(t *testing.T) {
		api := &inflightHP{fakeHP: newFakeHP()}
		m := newParallelManager(t, api, newFakeWarehouse(), 1)

		file, jobIDs := writeBatch(t, batch()...)
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		require.EqualValues(t, 1, api.max.Load())
	})

	t.Run("a failed append fails only its table, and the reopened channel is kept for the next upload", func(t *testing.T) {
		api := newFakeHP()
		m := newParallelManager(t, api, newFakeWarehouse(), len(tables))

		file, jobIDs := writeBatch(t, batch()...)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		before := m.state.channels[firstLane("PAGES")]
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

		after := m.state.channels[firstLane("PAGES")]
		require.NotNil(t, after)
		require.NotSame(t, before, after, "the channel reopened during the parallel step is recorded afterwards")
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

// gatedWarehouse holds each CREATE TABLE until want of them are running at once.
type gatedWarehouse struct {
	*fakeWarehouse
	inflight, max atomic.Int64
	want          int64
	gate          chan struct{}
	open          sync.Once
}

func (w *gatedWarehouse) CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error {
	n := w.inflight.Add(1)
	defer w.inflight.Add(-1)
	for m := w.max.Load(); n > m && !w.max.CompareAndSwap(m, n); m = w.max.Load() {
	}
	if n >= w.want {
		w.open.Do(func() { close(w.gate) })
	}
	select {
	case <-w.gate:
	case <-time.After(5 * time.Second): // not parallel: let the test fail on max rather than hang
	}
	return w.fakeWarehouse.CreateTable(ctx, table, schema)
}

func TestUploadPreparesTablesInParallel(t *testing.T) {
	tables := []string{"TRACKS", "PAGES", "SCREENS", "IDENTIFIES"}
	wh := &gatedWarehouse{fakeWarehouse: newFakeWarehouse(), want: int64(len(tables)), gate: make(chan struct{})}
	api := newFakeHP()
	m := newTestManagerV2(t, api, wh.fakeWarehouse, stats.NOP, nil, withWarehouseSession(func(*destConfig) warehouseSession { return wh }))

	var events []testEvent
	for i, table := range tables {
		events = append(events, tableEvent(table, int64(i+1)))
	}
	file, jobIDs := writeBatch(t, events...)
	out := upload(m, file, jobIDs)
	require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
	require.EqualValues(t, len(tables), wh.max.Load(), "every new table was created at the same time")
	for _, table := range tables {
		require.NotNil(t, m.state.channels[firstLane(table)], "channels opened in parallel are recorded")
	}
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
}

// Upload: memory, compression and chunking of a table's rows.

// bodyTrackingAPI accepts every append, and keeps a weak pointer to each body: none to the body itself.
type bodyTrackingAPI struct {
	discardingAPI
	mu     sync.Mutex
	bodies []weak.Pointer[byte]
}

func (a *bodyTrackingAPI) AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	a.mu.Lock()
	a.bodies = append(a.bodies, weak.Make(&req.Body[0]))
	a.mu.Unlock()
	return a.discardingAPI.AppendRows(ctx, ref, req)
}

// requireCollected fails unless nothing references the values anymore, within a few seconds. Pooled buffers survive one
// GC, in the pool's victim cache, so the GC runs twice per check; checks are repeated rather than relying on a single
// collection to clear everything. beforeGC runs before each check, e.g. to drop references held outside the code
// under test.
func requireCollected[T any](t *testing.T, pointers []weak.Pointer[T], beforeGC func(), msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		beforeGC()
		runtime.GC()
		runtime.GC()
		for _, p := range pointers {
			if p.Value() != nil {
				return false
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond, msg)
}

// cycleEncoders compresses other rows on every slot of the shared zstd encoder. Each slot keeps a reference to the
// last body it compressed into (klauspost/compress's blockEnc.wr.out) until it compresses the next: at most one body
// per slot, GOMAXPROCS of them, which nothing of the manager holds. Should encoders stop being shared, this is no
// longer needed, and harmless.
func cycleEncoders() {
	rows := make([][]byte, 50)
	for i := range rows {
		rows[i] = []byte(`{"ID":"cycle","EVENT":"clicked","CONTEXT":{"ip":"1.2.3.4"}}`)
	}
	for range 4 * runtime.GOMAXPROCS(0) {
		_, _ = restapi.NewChunker(1 << 20).Chunk(rows)
	}
}

func TestManagerV2_Upload_releasesMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("depends on the garbage collector")
	}
	t.Run("the request bodies aren't retained once Upload returns", func(t *testing.T) {
		api := &bodyTrackingAPI{}
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, withMaxChunkRawBytes(4<<10))
		var events []testEvent
		for i := range 500 {
			events = append(events, track(int64(i+1)))
		}
		file, jobIDs := writeBatch(t, events...)
		out := upload(m, file, jobIDs)
		require.Len(t, out.ImportingJobIDs, len(jobIDs))
		require.Greater(t, len(api.bodies), 1, "the table is sent in several chunks")
		requireCollected(t, api.bodies, cycleEncoders, "a request body is still referenced, e.g. by the manager's state")
		require.Contains(t, m.state.channels, firstLane("TRACKS"), "the state is still alive")
	})

	t.Run("the events aren't retained once their table is sent", func(t *testing.T) {
		m := newChunkTestManager(t, &discardingAPI{}, 4<<10)
		events := realisticTableEvents(500, 1, 1)
		pointers := make([]weak.Pointer[hpEvent], len(events))
		for i, e := range events {
			pointers[i] = weak.Make(e)
		}
		res, info := sendTableRows(t, m, newTestChannel(), events)
		require.Len(t, res.importingJobs, len(pointers))
		require.Nil(t, info.hpEvents)
		requireCollected(t, pointers, func() {}, "an event is still referenced once its rows were sent")
		runtime.KeepAlive(info)
		runtime.KeepAlive(res)
	})
}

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
func realisticTableEvents(n int, seed uint64, firstJobID int64) []*hpEvent {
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
func incompressibleTableEvents(n, size int, seed uint64, firstJobID int64) []*hpEvent {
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
// returns them. Job IDs start at firstJobID and increase by one.
func testHPEvents(table string, columns map[string]string, firstJobID int64, data []map[string]any) []*hpEvent {
	shared := testColumns(columns)
	events := make([]*hpEvent, len(data))
	for i, d := range data {
		raw, err := jsonrs.Marshal(d)
		if err != nil {
			panic(err)
		}
		events[i] = &hpEvent{data: raw, columns: shared, table: table, jobID: firstJobID + int64(i), lineBytes: len(raw) + 200}
	}
	return events
}

// testColumns returns the given columns as reading a batch file returns them.
func testColumns(columns map[string]string) *hpColumns {
	c := &hpColumns{}
	for _, name := range slices.Sorted(maps.Keys(columns)) {
		c.columns = append(c.columns, columnType{name: name, typ: columns[name]})
	}
	return c
}

// columnsMap returns the columns by name, as decoding them into a map returns them.
func columnsMap(c *hpColumns) map[string]string {
	m := make(map[string]string, len(c.columns))
	for _, column := range c.columns {
		m[column.name] = column.typ
	}
	return m
}

// newTestDataEvent returns an event of the TRACKS table with the given data and no columns.
func newTestDataEvent(jobID int64, data map[string]any) *hpEvent {
	e := testHPEvents("TRACKS", nil, jobID, []map[string]any{data})[0]
	e.columns = nil
	return e
}

// testUUIDTS is the time the batches of the tests that send tables without an upload were read.
const testUUIDTS = "2026-11-03T09:00:05.000Z"

// preparedInfo returns the table of the events, prepared as Upload prepares it against the schema of the events'
// columns.
func preparedInfo(tb testing.TB, m *ManagerV2, events []*hpEvent) *uploadInfo {
	tb.Helper()
	info := &uploadInfo{tableName: "TRACKS", hpEvents: events, jobIDs: hpJobIDsOf(events), uuidTS: testUUIDTS}
	m.prepareEvents(info, schemaOfColumns(events))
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
	RowsSent          int    `json:"rowsSent"`
	RowsSHA256        string `json:"rowsSha256"` // of every row sent, in order, each followed by a newline
	SentJobIDs        string `json:"sentJobIds"` // of every row sent, in order
	FirstRow          string `json:"firstRow"`   // the first row sent, in full
	Importing         string `json:"importing"`
	Failed            string `json:"failed"`
	FailedReason      string `json:"failedReason"`
	Aborted           string `json:"aborted"`
	AbortReason       string `json:"abortReason"`
	ImportOffset      string `json:"importOffset,omitempty"`
	ImportFirstOffset string `json:"importFirstOffset,omitempty"`
	ImportCount       int    `json:"importCount,omitempty"`
	Unconfirmed       string `json:"unconfirmed,omitempty"`
	Reopened          bool   `json:"reopened"`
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
	events      func() []*hpEvent
	failAt      int // the append that fails, from 1; 0 for none
	committed   func(appends []recordedAppend) *string
	reopenErr   error
}

func chunkScenarios() []chunkScenario {
	withUnmarshalable := func() []*hpEvent {
		data := realisticTableData(3000, 7)
		for _, i := range []int{0, 17, 1500, 2999} {
			data[i]["REVENUE"] = json.RawMessage(`1e400`) // valid JSON, but no float64: can't be decoded
		}
		return testHPEvents("TRACKS", realisticColumns, 1000, data)
	}
	withOversized := func() []*hpEvent {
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
		{name: "realistic, several chunks", maxChunkRaw: 1 << 20, events: func() []*hpEvent { return realisticTableEvents(20_000, 1, 1) }},
		{name: "realistic, default chunk size", maxChunkRaw: 0, events: func() []*hpEvent { return realisticTableEvents(20_000, 2, 1) }},
		{name: "unmarshalable events are aborted", maxChunkRaw: 256 << 10, events: withUnmarshalable},
		{name: "unmarshalable events are aborted after a failed append", maxChunkRaw: 256 << 10, events: withUnmarshalable, failAt: 2},
		{name: "oversized events are aborted", maxChunkRaw: 64 << 10, events: withOversized},
		{name: "oversized events after a failed append are still aborted", maxChunkRaw: 64 << 10, events: withOversized, failAt: 3},
		{
			name: "failed append, chunks before it landed", maxChunkRaw: 128 << 10,
			events: func() []*hpEvent { return realisticTableEvents(2000, 3, 100) }, failAt: 4, committed: committedEndOf(1),
		},
		{
			name: "failed append, nothing landed", maxChunkRaw: 128 << 10,
			events: func() []*hpEvent { return realisticTableEvents(2000, 3, 100) }, failAt: 4,
		},
		{
			name: "failed append, channel can't be reopened", maxChunkRaw: 128 << 10,
			events: func() []*hpEvent { return realisticTableEvents(2000, 3, 100) }, failAt: 4, reopenErr: errors.New("reopen failed"),
		},
		{
			name: "failed first append", maxChunkRaw: 128 << 10,
			events: func() []*hpEvent { return realisticTableEvents(500, 4, 100) }, failAt: 1,
		},
		{name: "incompressible rows, chunks split to fit", maxChunkRaw: 0, events: func() []*hpEvent { return incompressibleTableEvents(12_000, 1000, 5, 1) }},
	}
}

// sendTable sends a copy of one table's events on a fresh channel, as Upload does once the table is prepared.
func sendTable(t testing.TB, m *ManagerV2, events []*hpEvent) sentRows {
	t.Helper()
	res, _ := sendTableRows(t, m, newTestChannel(), slices.Clone(events))
	return res
}

// newTestChannel returns an open channel of the TRACKS table that nothing was committed on.
func newTestChannel() *hpChannel {
	return &hpChannel{ref: restapi.ChannelRef{PipeRef: restapi.DefaultPipe("DB", "NS", "TRACKS"), Channel: "c"}, continuationToken: "t0"}
}

// sendTableRows does the TRACKS table's share of Upload: preparing it, duplicate detection and sending its rows on ch.
// It takes the events over and releases each as it is sent, as Upload does, and returns the table with the outcome.
func sendTableRows(tb testing.TB, m *ManagerV2, ch *hpChannel, events []*hpEvent) (sentRows, *uploadInfo) {
	info := preparedInfo(tb, m, events)
	return m.sendRows(context.Background(), []*preparedTable{{info: info, ch: ch, log: m.tableLogger(info)}})[0], info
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
	var toSend []*hpEvent // the events whose rows are sent, in order, unless an append fails
	for _, e := range sc.events() {
		if !aborted[e.jobID] {
			toSend = append(toSend, e)
		}
	}
	var (
		sentIDs []int64
		rows    = sha256.New()
	)
	for i, a := range api.appends {
		require.NotEmpty(t, a.Rows)
		require.LessOrEqual(t, len(sentIDs)+len(a.Rows), len(toSend), "append %d holds rows that aren't to be sent", i)
		chunkEvents := toSend[len(sentIDs) : len(sentIDs)+len(a.Rows)]
		require.Equal(t, strconv.FormatInt(chunkEvents[0].jobID, 10), a.Start, "append %d starts at its first row's job ID", i)
		require.Equal(t, strconv.FormatInt(chunkEvents[len(chunkEvents)-1].jobID, 10), a.End, "append %d ends at its last row's job ID", i)
		for j, e := range chunkEvents {
			want := refRowOf(t, e, schemaOfColumns(toSend), testUUIDTS)
			require.Equal(t, string(want), string(a.Rows[j]), "row of job %d", e.jobID)
			rows.Write(a.Rows[j])
			rows.Write([]byte("\n"))
			sentIDs = append(sentIDs, e.jobID)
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
		out.ImportOffset, out.ImportFirstOffset, out.ImportCount = sent.imported.Offset, sent.imported.FirstOffset, sent.imported.Count
		out.Unconfirmed = sent.imported.UnconfirmedOffset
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

func TestDuplicateIDs(t *testing.T) {
	m := newReadManager()
	// count returns the duplicate ids of events of the given ids, of an ID column of the given type, as counted now and
	// as counted on the decoded events, and on the classic path if asked: it can't count JSON ids. absent leaves the id
	// out.
	const absent = "absent"
	count := func(t *testing.T, idType string, withClassic bool, ids ...any) (got, want, classic int) {
		t.Helper()
		data := lo.Map(ids, func(id any, _ int) map[string]any {
			if id == absent {
				return map[string]any{"EVENT": "e"}
			}
			return map[string]any{"ID": id}
		})
		events := testHPEvents("TRACKS", map[string]string{"ID": idType, "EVENT": "string"}, 1, data)
		info := preparedInfo(t, m, events)
		decoded := lo.Map(events, func(e *hpEvent, _ int) *event { return refDecoded(t, e, testUUIDTS) })
		if withClassic {
			classic = checkForDuplicateIDsInBatch(decoded)
		}
		refPrepare(decoded, info.rows.schema, "TRACKS", "")
		return duplicateIDs(info.rows, events), refDuplicateIDs(decoded), classic
	}

	t.Run("counts as the classic path does", func(t *testing.T) {
		got, want, classic := count(t, "string", true, "a", "b", "a", "a", absent, absent, 1.0, 1.0, "1", true, true, false, nil, nil)
		require.Equal(t, 5, classic)
		require.Equal(t, 5, want)
		require.Equal(t, 5, got)
	})
	t.Run("JSON ids, which the classic path can't compare, are compared by their text or skipped", func(t *testing.T) {
		got, want, _ := count(t, "json", false, `{"k":1}`, `{"k":1}`, ` {"k":1}`, `{"k": 1}`, map[string]any{"k": 1.0}, map[string]any{"k": 1.0}, []any{1.0}, "x", "x")
		require.Equal(t, 3, want, "the JSON text, trimmed, and the string")
		require.Equal(t, want, got)
	})
	t.Run("arrays and objects in other columns are compared by their JSON text", func(t *testing.T) {
		got, want, _ := count(t, "string", false, map[string]any{"k": 1.0}, `{"k":1}`, []any{1.0}, []any{1.0})
		require.Equal(t, 2, want)
		require.Equal(t, want, got)
	})
	t.Run("no events", func(t *testing.T) {
		require.Zero(t, duplicateIDs(newHPRows(nil, testUUIDTS), nil))
	})
}

// Lanes: a table larger than a chunk is sent on several channels at once.

// laneChannel is the name of the pod's channel for lane k of a table.
func laneChannel(k int) string {
	if k == 0 {
		return "dest-1-rudder-0"
	}
	return "dest-1-rudder-0-" + strconv.Itoa(k)
}

// laneRef is the channel of lane k of the table.
func laneRef(table string, k int) restapi.ChannelRef {
	return restapi.ChannelRef{PipeRef: restapi.DefaultPipe("DB", "RUDDER", table), Channel: laneChannel(k)}
}

// laneAppends returns the appends accepted on lane k of the table, committed or not.
func (f *fakeHP) laneAppends(table string, k int) []fakeAppend {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := f.channels[f.key(laneRef(table, k))]
	if ch == nil {
		return nil
	}
	return append(slices.Clone(ch.committed), ch.pending...)
}

// commitLane commits the first n pending appends of lane k of the table, every one if n is negative.
// nolint: unparam
func (f *fakeHP) commitLane(table string, k, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := f.channels[f.key(laneRef(table, k))]
	if n < 0 {
		n = len(ch.pending)
	}
	f.commitN(ch, n)
}

// rejectLane makes Snowflake report one more rejected row on lane k of the table, in the append ending at offset.
func (f *fakeHP) rejectLane(table string, k int, offset string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := f.channels[f.key(laneRef(table, k))]
	ch.rowErrors++
	ch.lastErrorOffset = offset
}

// dropLane makes lane k of the table's channel disappear, as when Snowflake drops an idle channel.
func (f *fakeHP) dropLane(table string, k int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.channels, f.key(laneRef(table, k)))
}

// statusCall is a bulk channel status call: the pipe and the channels asked for.
type statusCall struct {
	pipe     string
	channels []string
}

// callRecordingHP records the channel status calls and the channels opened.
type callRecordingHP struct {
	*fakeHP
	callsMu     sync.Mutex
	statusCalls []statusCall
	opened      []string
}

func (a *callRecordingHP) OpenChannel(ctx context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	a.callsMu.Lock()
	a.opened = append(a.opened, ref.Channel)
	a.callsMu.Unlock()
	return a.fakeHP.OpenChannel(ctx, ref)
}

func (a *callRecordingHP) BulkChannelStatus(ctx context.Context, pipe restapi.PipeRef, names []string) (map[string]restapi.ChannelStatus, error) {
	a.callsMu.Lock()
	a.statusCalls = append(a.statusCalls, statusCall{pipe: pipe.Pipe, channels: slices.Clone(names)})
	a.callsMu.Unlock()
	return a.fakeHP.BulkChannelStatus(ctx, pipe, names)
}

func (a *callRecordingHP) resetCalls() {
	a.callsMu.Lock()
	defer a.callsMu.Unlock()
	a.statusCalls, a.opened = nil, nil
}

// newLaneManager returns a manager that splits tables across up to maxLanes lanes, with chunks of 1 KB, so that a
// table of a few track events needs several. conf, if given, is the manager's config, which the test may change.
func newLaneManager(t *testing.T, api hpAPI, wh *fakeWarehouse, conf *config.Config, maxLanes int, opts ...hpOpt) *ManagerV2 {
	t.Helper()
	if conf == nil {
		conf = config.New()
	}
	conf.Set("SnowpipeStreaming.HP.channelsPerTable", maxLanes)
	return newTestManagerV2(t, api, wh, stats.NOP, conf, append([]hpOpt{withMaxChunkRawBytes(1024)}, opts...)...)
}

// tracks returns track events of the job IDs from first to last.
func tracks(first, last int64) []testEvent {
	events := make([]testEvent, 0, last-first+1)
	for id := first; id <= last; id++ {
		events = append(events, track(id))
	}
	return events
}

// jobIDRange returns the job IDs from first to last.
func jobIDRange(first, last int64) []int64 {
	ids := make([]int64, 0, max(0, last-first+1))
	for id := first; id <= last; id++ {
		ids = append(ids, id)
	}
	return ids
}

// requireLanes checks that the table's imports are one per lane, in lane order, each on its lane's channel and holding
// the given range of job IDs.
func requireLanes(t *testing.T, infos []*importInfo, table string, ranges [][2]int64) {
	t.Helper()
	lanes := lo.Filter(infos, func(info *importInfo, _ int) bool { return info.Table == table })
	require.Len(t, lanes, len(ranges))
	for k, r := range ranges {
		info := lanes[k]
		require.Equal(t, laneChannel(k), info.ChannelID, "lane %d", k)
		require.Equal(t, strconv.FormatInt(r[0], 10), info.FirstOffset, "lane %d", k)
		require.Equal(t, strconv.FormatInt(r[1], 10), info.Offset, "lane %d", k)
		require.Equal(t, int(r[1]-r[0]+1), info.Count, "lane %d", k)
		require.Equal(t, "XY12345", info.Account, "lane %d", k)
	}
}

func TestManagerV2Lanes(t *testing.T) {
	t.Run("a table larger than a chunk is split into contiguous job ID ranges, each appended on its own lane", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newLaneManager(t, api, wh, nil, 3)

		file, jobIDs := writeBatch(t, append(tracks(1, 30), tableEvent("PAGES", 31), tableEvent("PAGES", 32))...)
		out := upload(m, file, jobIDs)
		require.Empty(t, out.FailedJobIDs, out.FailedReason)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		importID, infos := importIDOf(t, out)
		requireLanes(t, infos, "TRACKS", [][2]int64{{1, 10}, {11, 20}, {21, 30}})
		requireLanes(t, infos, "PAGES", [][2]int64{{31, 32}}) // fits a chunk: its first lane only
		for k, r := range [][2]int64{{1, 10}, {11, 20}, {21, 30}} {
			appends := api.laneAppends("TRACKS", k)
			require.NotEmpty(t, appends, "lane %d", k)
			var ids []int64
			for _, a := range appends {
				for _, row := range a.rows {
					id, err := strconv.ParseInt(strings.TrimPrefix(row["ID"].(string), "id-"), 10, 64)
					require.NoError(t, err)
					ids = append(ids, id)
				}
			}
			require.Equal(t, jobIDRange(r[0], r[1]), ids, "lane %d sends its range, in order", k)
		}

		require.True(t, poll(m, importID).InProgress)
		api.commit()
		res := poll(m, importID)
		require.True(t, res.Complete)
		require.False(t, res.HasFailed)
		require.Len(t, api.committedRows("TRACKS"), 30)
	})

	t.Run("with one channel per table, a large table is sent on its one channel as before", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newLaneManager(t, api, wh, nil, 1)
		file, jobIDs := writeBatch(t, tracks(1, 30)...)
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		requireLanes(t, infos, "TRACKS", [][2]int64{{1, 30}})
		require.Greater(t, len(api.laneAppends("TRACKS", 0)), 1, "several chunks, on one channel")
		require.Equal(t, 1, api.opens)
	})

	t.Run("the destination's own setting wins", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		conf.Set("SnowpipeStreaming.dest-1.HP.channelsPerTable", 2)
		m := newLaneManager(t, api, wh, conf, 4)
		file, jobIDs := writeBatch(t, tracks(1, 30)...)
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		requireLanes(t, infos, "TRACKS", [][2]int64{{1, 15}, {16, 30}})
	})

	t.Run("lanes are appended in parallel, up to uploadConcurrency", func(t *testing.T) {
		api := &inflightHP{fakeHP: newFakeHP(), want: 4, gate: make(chan struct{})}
		m := newLaneManager(t, api, newFakeWarehouse(), nil, 4)
		file, jobIDs := writeBatch(t, tracks(1, 40)...)
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
		require.EqualValues(t, 4, api.max.Load(), "the first append of every lane was in flight at once")

		api = &inflightHP{fakeHP: newFakeHP()}
		conf := config.New()
		conf.Set("SnowpipeStreaming.HP.uploadConcurrency", 2)
		m = newLaneManager(t, api, newFakeWarehouse(), conf, 4)
		out = upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
		require.LessOrEqual(t, api.max.Load(), int64(2))
	})

	t.Run("the number of lanes is read once per upload, even if it changes during the upload", func(t *testing.T) {
		conf := config.New()
		wh := &confChangingWarehouse{fakeWarehouse: newFakeWarehouse(), onCreate: func() { conf.Set("SnowpipeStreaming.HP.channelsPerTable", 1) }}
		m := newLaneManager(t, newFakeHP(), wh.fakeWarehouse, conf, 3,
			withWarehouseSession(func(*destConfig) warehouseSession { return wh }))
		file, jobIDs := writeBatch(t, tracks(1, 30)...)
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		requireLanes(t, infos, "TRACKS", [][2]int64{{1, 10}, {11, 20}, {21, 30}})
		require.Equal(t, 1, m.config.channelsPerTable.Load(), "changed while the table was created")

		file, jobIDs = writeBatch(t, tracks(31, 60)...)
		_, infos = importIDOf(t, upload(m, file, jobIDs))
		requireLanes(t, infos, "TRACKS", [][2]int64{{31, 60}})
	})

	t.Run("a lane whose channel can't be opened is skipped: the table is split across the others", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		api.openErr = func(ref restapi.ChannelRef) error {
			if ref.Channel == laneChannel(1) {
				return errors.New("connection reset")
			}
			return nil
		}
		m := newLaneManager(t, api, wh, nil, 3)
		file, jobIDs := writeBatch(t, tracks(1, 30)...)
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
		_, infos := importIDOf(t, out)
		require.Equal(t, []string{laneChannel(0), laneChannel(2)}, lo.Map(infos, func(info *importInfo, _ int) string { return info.ChannelID }))
		require.Equal(t, []string{"1", "16"}, lo.Map(infos, func(info *importInfo, _ int) string { return info.FirstOffset }))
		require.NotContains(t, m.state.channels, channelKey{table: "TRACKS", channel: laneChannel(1)})
	})

	t.Run("lanes of a table settle on their own: committed, partly committed, aborted and failed", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		now := time.Now()
		m := newLaneManager(t, api, wh, nil, 4, withClock(func() time.Time { return now }))
		file, jobIDs := writeBatch(t, tracks(1, 40)...)
		importID, infos := importIDOf(t, upload(m, file, jobIDs))
		requireLanes(t, infos, "TRACKS", [][2]int64{{1, 10}, {11, 20}, {21, 30}, {31, 40}})

		api.commitLane("TRACKS", 0, -1)
		lane1 := api.laneAppends("TRACKS", 1)
		require.Greater(t, len(lane1), 1, "lane 1 is sent in several appends")
		api.commitLane("TRACKS", 1, 1) // only its first append commits
		partEnd, err := strconv.ParseInt(lane1[0].end, 10, 64)
		require.NoError(t, err)
		api.commitLane("TRACKS", 2, -1)
		api.rejectLane("TRACKS", 2, "25") // a row of lane 2 was rejected
		api.dropLane("TRACKS", 3)

		require.True(t, poll(m, importID).InProgress, "lane 1 waits for the rest of its rows")
		now = now.Add(16 * time.Minute)
		res := poll(m, importID)
		require.True(t, res.Complete)
		require.True(t, res.HasFailed)

		stats := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.Equal(t, http.StatusOK, stats.StatusCode)
		require.ElementsMatch(t, append(jobIDRange(1, 10), jobIDRange(11, partEnd)...), stats.Metadata.SucceededKeys)
		require.ElementsMatch(t, append(jobIDRange(partEnd+1, 20), jobIDRange(31, 40)...), stats.Metadata.FailedKeys)
		require.ElementsMatch(t, jobIDRange(21, 30), stats.Metadata.AbortedKeys)
		require.Contains(t, stats.Metadata.AbortedReasons[21], laneChannel(2), "the reason names the lane's channel")
	})

	t.Run("after a restart, each lane is polled on its recorded channel, with one status call per pipe", func(t *testing.T) {
		api, wh := &callRecordingHP{fakeHP: newFakeHP()}, newFakeWarehouse()
		m := newLaneManager(t, api, wh, nil, 3)
		file, jobIDs := writeBatch(t, append(tracks(1, 30), tableEvent("PAGES", 31))...)
		importID, infos := importIDOf(t, upload(m, file, jobIDs))
		require.Len(t, infos, 4)
		api.commit()

		// The restarted pod shares nothing with the first but the import ID, and runs with one lane per table: the
		// number of lanes isn't recorded, each import names its channel.
		restarted := newLaneManager(t, api, wh, nil, 1)
		api.resetCalls()
		res := poll(restarted, importID)
		require.True(t, res.Complete)
		require.False(t, res.HasFailed, res.Error)
		require.ElementsMatch(t, []statusCall{
			{pipe: "TRACKS-STREAMING", channels: []string{laneChannel(0), laneChannel(1), laneChannel(2)}},
			{pipe: "PAGES-STREAMING", channels: []string{laneChannel(0)}},
		}, api.statusCalls)
		require.Empty(t, api.opened, "nothing reopened")
	})

	t.Run("the number of lanes can change between batches: imports in flight are polled on their recorded channels", func(t *testing.T) {
		api, wh := &callRecordingHP{fakeHP: newFakeHP()}, newFakeWarehouse()
		conf := config.New()
		m := newLaneManager(t, api, wh, conf, 3)
		next := int64(1)
		for _, lanes := range []int{3, 5, 3, 5} {
			conf.Set("SnowpipeStreaming.HP.channelsPerTable", lanes)
			file, jobIDs := writeBatch(t, tracks(next, next+49)...)
			importID, infos := importIDOf(t, upload(m, file, jobIDs))
			ranges := lo.Times(lanes, func(k int) [2]int64 { // 50 events in lanes of as many as can be, in order
				return [2]int64{next + int64(50*k/lanes), next + int64(50*(k+1)/lanes) - 1}
			})
			requireLanes(t, infos, "TRACKS", ranges)
			next += 50

			conf.Set("SnowpipeStreaming.HP.channelsPerTable", 8-lanes) // changed while the batch is in flight
			api.resetCalls()
			require.True(t, poll(m, importID).InProgress)
			require.True(t, poll(m, importID).InProgress, "each lane's rows are pending: neither committed nor lost")
			for _, call := range api.statusCalls {
				require.Equal(t, lo.Map(infos, func(info *importInfo, _ int) string { return info.ChannelID }), call.channels)
			}
			api.commit()
			res := poll(m, importID)
			require.True(t, res.Complete)
			require.False(t, res.HasFailed, "%d lanes: %s", lanes, res.FailedJobParameters)
		}
		require.Equal(t, 5, api.opens, "each lane's channel is opened once, at its first use, and kept")
		require.Zero(t, api.dropped)
		require.Len(t, api.committedRows("TRACKS"), 200)
	})

	t.Run("a lane reopened with the committed offset of an earlier batch waits for its own rows", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newLaneManager(t, api, wh, nil, 2)
		file, jobIDs := writeBatch(t, tracks(1, 20)...)
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		require.False(t, poll(m, importID).HasFailed)

		// A restarted pod reopens lane 1, whose committed offset is the end of the earlier batch's range.
		restarted := newLaneManager(t, api, wh, nil, 2)
		file, jobIDs = writeBatch(t, tracks(21, 40)...)
		importID, infos := importIDOf(t, upload(restarted, file, jobIDs))
		requireLanes(t, infos, "TRACKS", [][2]int64{{21, 30}, {31, 40}})
		require.Equal(t, "20", restarted.state.channels[channelKey{table: "TRACKS", channel: laneChannel(1)}].committedOffset)

		require.True(t, poll(restarted, importID).InProgress)
		require.True(t, poll(restarted, importID).InProgress, "the old offset is neither the import's nor within it")
		api.commit()
		res := poll(restarted, importID)
		require.True(t, res.Complete)
		require.False(t, res.HasFailed)
	})

	t.Run("a lane no longer used is still recovered, then forgotten once idle", func(t *testing.T) {
		api, wh := &callRecordingHP{fakeHP: newFakeHP()}, newFakeWarehouse()
		m := newLaneManager(t, api, wh, nil, 3)
		file, jobIDs := writeBatch(t, tracks(1, 30)...)
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commitLane("TRACKS", 0, -1)
		api.commitLane("TRACKS", 1, -1) // lane 2's rows never commit

		restarted := newLaneManager(t, api, wh, nil, 1)
		api.resetCalls()
		res := poll(restarted, importID)
		require.True(t, res.Complete)
		require.True(t, res.HasFailed)
		require.Equal(t, []string{laneChannel(2)}, api.opened, "only the failed lane is reopened, though one lane is used now")
		lane2 := channelKey{table: "TRACKS", channel: laneChannel(2)}
		require.Contains(t, restarted.state.channels, lane2)
		stats := uploadStats(t, restarted, file, jobIDs, res.FailedJobParameters)
		require.ElementsMatch(t, jobIDRange(1, 20), stats.Metadata.SucceededKeys)
		require.ElementsMatch(t, jobIDRange(21, 30), stats.Metadata.FailedKeys)

		send := func(jobID int64) {
			file, jobIDs := writeBatch(t, track(jobID))
			importID, _ := importIDOf(t, upload(restarted, file, jobIDs))
			api.commit()
			require.False(t, poll(restarted, importID).HasFailed)
		}
		for i := range laneIdleBatches {
			send(int64(100 + i))
		}
		require.Contains(t, restarted.state.channels, lane2, "kept for laneIdleBatches uploads")
		send(200)
		require.NotContains(t, restarted.state.channels, lane2, "forgotten once unused for longer")
		require.Contains(t, restarted.state.channels, firstLane("TRACKS"), "the first lane is always kept")
	})
}

// confChangingWarehouse calls onCreate when a table is created, during an upload.
type confChangingWarehouse struct {
	*fakeWarehouse
	onCreate func()
}

func (w *confChangingWarehouse) CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error {
	w.onCreate()
	return w.fakeWarehouse.CreateTable(ctx, table, schema)
}

func TestManagerV2GetUploadStatsByLane(t *testing.T) {
	m := newTestManagerV2(t, newFakeHP(), newFakeWarehouse(), stats.NOP, nil)
	file, jobIDs := writeBatch(t, track(1), track(2), track(3), track(4), track(9))

	t.Run("each job is settled by the import of its table whose range holds it", func(t *testing.T) {
		params := `[
			{"channelId":"dest-1-rudder-0","firstOffset":"1","offset":"2","table":"TRACKS","count":2,"version":2},
			{"channelId":"dest-1-rudder-0-1","firstOffset":"3","offset":"3","table":"TRACKS","failed":true,"aborted":true,"reason":"rejected","count":1,"version":2},
			{"channelId":"dest-1-rudder-0-2","firstOffset":"4","offset":"4","table":"TRACKS","failed":true,"reason":"lost","count":1,"version":2}
		]`
		stats := uploadStats(t, m, file, jobIDs, params)
		require.Equal(t, http.StatusOK, stats.StatusCode)
		require.Equal(t, []int64{1, 2}, stats.Metadata.SucceededKeys)
		require.Equal(t, []int64{3}, stats.Metadata.AbortedKeys)
		require.Equal(t, "rejected", stats.Metadata.AbortedReasons[3])
		require.Equal(t, []int64{4, 9}, stats.Metadata.FailedKeys, "the failed lane's job, and the job of no lane")
		require.Equal(t, "lost", stats.Metadata.FailedReasons[4])
		require.Equal(t, errNoImport, stats.Metadata.FailedReasons[9])
	})

	t.Run("a job of no import fails, with or without aborted imports", func(t *testing.T) {
		params := `[{"channelId":"dest-1-rudder-0","firstOffset":"1","offset":"4","table":"TRACKS","count":4,"version":2}]`
		stats := uploadStats(t, m, file, jobIDs, params)
		require.Equal(t, []int64{1, 2, 3, 4}, stats.Metadata.SucceededKeys)
		require.Equal(t, []int64{9}, stats.Metadata.FailedKeys)
	})

	t.Run("an import without a first offset, from before lanes, holds all of its table's jobs", func(t *testing.T) {
		aborted := `[{"channelId":"dest-1-rudder-0","offset":"4","table":"TRACKS","failed":true,"aborted":true,"reason":"rejected","count":5,"version":2}]`
		stats := uploadStats(t, m, file, jobIDs, aborted)
		require.Equal(t, jobIDs, stats.Metadata.AbortedKeys)
		require.Empty(t, stats.Metadata.FailedKeys)

		partial := `[{"channelId":"dest-1-rudder-0","offset":"4","table":"TRACKS","failed":true,"reason":"lost","count":5,"version":2,"failedJobIds":{"start":3,"end":4}}]`
		stats = uploadStats(t, m, file, jobIDs, partial)
		require.Equal(t, []int64{1, 2, 9}, stats.Metadata.SucceededKeys)
		require.Equal(t, []int64{3, 4}, stats.Metadata.FailedKeys)
	})
}

func TestSplitLanes(t *testing.T) {
	ids := func(lanes [][]*hpEvent) [][]int64 {
		return lo.Map(lanes, func(lane []*hpEvent, _ int) []int64 { return hpJobIDsOf(lane) })
	}
	events := func(ids ...int64) []*hpEvent {
		return lo.Map(ids, func(id int64, _ int) *hpEvent { return newTestDataEvent(id, nil) })
	}
	require.Equal(t, [][]int64{{1, 2, 3}, {4, 5, 6}, {7, 8, 9, 10}}, ids(splitLanes(events(jobIDRange(1, 10)...), 3)))
	require.Equal(t, [][]int64{{1, 2, 3, 4}}, ids(splitLanes(events(1, 2, 3, 4), 1)))
	require.Equal(t, [][]int64{{1}, {2}}, ids(splitLanes(events(1, 2), 5)), "no more lanes than events")
	require.Equal(t, [][]int64{{1, 2, 2}, {3}}, ids(splitLanes(events(1, 2, 2, 3), 2)), "a job ID stays in one lane")
	require.Empty(t, splitLanes(nil, 3))

	t.Run("appending to a lane never writes into the next", func(t *testing.T) {
		lanes := splitLanes(events(1, 2, 3, 4), 2)
		_ = append(lanes[0], newTestDataEvent(99, nil))
		require.Equal(t, int64(3), lanes[1][0].jobID)
	})
}

func TestManagerV2_laneCount(t *testing.T) {
	m := newTestManagerV2(t, newFakeHP(), newFakeWarehouse(), stats.NOP, nil, withMaxChunkRawBytes(1000))
	info := func(events, rawBytes int) *uploadInfo {
		return &uploadInfo{hpEvents: make([]*hpEvent, events), rawBytes: rawBytes}
	}
	require.Equal(t, 1, m.laneCount(4, info(100, 1000), 0), "fits a chunk")
	require.Equal(t, 2, m.laneCount(4, info(100, 1001), 0))
	require.Equal(t, 4, m.laneCount(4, info(100, 10_000), 0), "at most channelsPerTable")
	require.Equal(t, 1, m.laneCount(1, info(100, 10_000), 0))
	require.Equal(t, 1, m.laneCount(4, info(1, 10_000), 0), "one event")
	require.Equal(t, 4, m.laneCount(8, info(100, 4000), 0.5), "chunks of maxChunkRawBytes when they fill less than a request")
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
		read, _, err := m.readBatch(path, len(data)) // as Upload reads its batch
		if err != nil || len(read) != len(data) {
			b.Fatal(err, len(read))
		}
	}
}

// BenchmarkReadEventsDistinctColumns measures reading a batch file whose events each have their own columns, as events
// with different properties have: no two lines share their columns, so each line's columns are decoded.
func BenchmarkReadEventsDistinctColumns(b *testing.B) {
	data := realisticTableData(50_000, 1)
	columns := lo.Keys(realisticBatchColumns)
	path, _ := writeBatch(b, lo.Map(data, func(d map[string]any, i int) testEvent {
		eventColumns := make(map[string]string, 21)
		for j := range 20 {
			eventColumns[columns[(i+j)%len(columns)]] = "string"
		}
		eventColumns[fmt.Sprintf("PROPERTY_%d", i)] = "string"
		return testEvent{table: "TRACKS", jobID: int64(i + 1), columns: eventColumns, data: d}
	})...)
	m := newChunkTestManager(b, &discardingAPI{}, 0)
	b.ReportAllocs()
	for b.Loop() {
		read, _, err := m.readBatch(path, len(data))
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

// batchRows reads the batch file, groups its events by table and builds every table's rows against its schema, as
// Upload does but for sending them: each row is built into a buffer, and each event released once its row is built. It
// returns how many rows it built.
func batchRows(tb testing.TB, m *ManagerV2, path string, n int, schemas map[string]whutils.ModelTableSchema) int {
	events, uuidTS, err := m.readBatch(path, n)
	if err != nil {
		tb.Fatal(err)
	}
	infos := tablesToSend(events, uuidTS)
	events = nil
	var (
		row     []byte
		scratch rowScratch
		rows    int
	)
	for _, info := range infos {
		m.prepareEvents(info, schemas[info.tableName])
		for i, e := range info.hpEvents {
			info.hpEvents[i] = nil
			if row, err = info.rows.build(row[:0], e, &scratch); err != nil {
				tb.Fatal(err)
			}
			rows++
		}
		info.hpEvents = nil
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
	events func() []*hpEvent // a fresh copy of the table's events
}

func benchTables() []benchTable {
	return []benchTable{
		{name: "realistic_50k_rows", events: func() []*hpEvent { return realisticTableEvents(50_000, 1, 1) }},
		{name: "incompressible_50k_rows", events: func() []*hpEvent { return incompressibleTableEvents(50_000, 1000, 2, 1) }},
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
func benchSendTable(b *testing.B, m *ManagerV2, ch *hpChannel, events []*hpEvent) {
	sendTableRows(b, m, ch, events)
}

// take returns *events and clears it, so that the caller no longer references the events it hands over.
func take(events *[]*hpEvent) []*hpEvent {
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

// latencyAPI is a discardingAPI that takes a fixed time to answer each append, as Snowflake does.
type latencyAPI struct {
	*discardingAPI
	latency time.Duration
}

func (a *latencyAPI) AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	time.Sleep(a.latency)
	return a.discardingAPI.AppendRows(ctx, ref, req)
}

// BenchmarkSendTableLanes measures the wall clock time of sending one large table on one lane and on four, each on its
// own channel, when every append takes 50ms: a table's appends go one at a time on a channel, so it takes about as many
// round trips as it has chunks, which lanes divide. The chunk size is the default, and 4 MB, at which a table needs
// about as many appends as rows that compress less well.
func BenchmarkSendTableLanes(b *testing.B) {
	const latency = 50 * time.Millisecond
	events := realisticTableEvents(50_000, 1, 1)
	for _, chunk := range []struct {
		name  string
		bytes int
	}{{"default_chunk", 0}, {"4MB_chunk", 4 << 20}} {
		for _, lanes := range []int{1, 4} {
			b.Run(fmt.Sprintf("%s/lanes_%d", chunk.name, lanes), func(b *testing.B) {
				api := &latencyAPI{discardingAPI: &discardingAPI{}, latency: latency}
				m := newChunkTestManager(b, api, chunk.bytes)
				b.ReportAllocs()
				for b.Loop() {
					chs := lo.Times(lanes, func(k int) *hpChannel {
						ch := benchChannel()
						ch.ref.Channel = laneChannel(k)
						return ch
					})
					info := preparedInfo(b, m, slices.Clone(events))
					m.sendRows(context.Background(), []*preparedTable{{info: info, ch: chs[0], lanes: chs, log: m.tableLogger(info)}})
				}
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
		raw.Write(refRowOf(b, e, realisticColumns, testUUIDTS))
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
		name                                              string
		committed, appended, first, expected, unconfirmed string
		chunkEnds                                         []int64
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

		// With chunk ends recorded, only an offset ending one of the import's own appends counts as its own.
		{name: "chunk ends: an earlier batch's offset within the range", committed: "2000", appended: "", first: "1001", expected: "3000", chunkEnds: []int64{1042, 3000}, state: importFailed},
		{name: "chunk ends: committed up to a chunk end", committed: "1042", appended: "", first: "1001", expected: "3000", chunkEnds: []int64{1042, 3000}, state: importFailed, failed: &failedJobIds{Start: 1043, End: 3000}},
		{name: "chunk ends: committed equals expected", committed: "3000", appended: "", first: "1001", expected: "3000", chunkEnds: []int64{1042, 3000}, state: importCommitted},
		{name: "chunk ends: rows pending", committed: "1042", appended: "3000", first: "1001", expected: "3000", chunkEnds: []int64{1042, 3000}, state: importInProgress},
		{name: "chunk ends: unconfirmed append landed", committed: "3500", appended: "", first: "1001", expected: "3000", unconfirmed: "3500", chunkEnds: []int64{1042, 3000}, state: importCommitted},
		{name: "chunk ends: nothing committed", committed: "", appended: "", first: "1001", expected: "3000", chunkEnds: []int64{1042, 3000}, state: importFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, failed, _ := resolveImport(tc.committed, tc.appended, tc.first, tc.expected, tc.unconfirmed, tc.chunkEnds)
			require.Equal(t, tc.state, state)
			require.Equal(t, tc.failed, failed)
		})
	}
	_, _, err := resolveImport("", "", "", "not a number", "", nil)
	require.Error(t, err)
}

func TestRejectedRange(t *testing.T) {
	// Three chunks: jobs 1–100 (10 rows), 101–200 (20 rows) and 201–300 (30 rows).
	chunked := func() *importInfo {
		return &importInfo{Table: "TRACKS", FirstOffset: "1", Offset: "300", Count: 60, ChunkEnds: []int64{100, 200, 300}, ChunkRows: []int{10, 20, 30}}
	}
	for _, tc := range []struct {
		name     string
		info     *importInfo
		rej      rejection
		rejected bool
		aborted  *failedJobIds
	}{
		{name: "nothing rejected", info: chunked(), rej: rejection{}, rejected: false},
		{name: "rejected outside the import", info: chunked(), rej: rejection{rows: 1, lastOffset: "500"}, rejected: false},
		{name: "rejected in the middle chunk only", info: chunked(), rej: rejection{rows: 1, lastOffset: "200"}, rejected: true, aborted: &failedJobIds{Start: 101, End: 200}},
		{name: "rejected in the first chunk", info: chunked(), rej: rejection{rows: 2, lastOffset: "100"}, rejected: true, aborted: &failedJobIds{Start: 1, End: 100}},
		{name: "rejected in the last chunk only", info: chunked(), rej: rejection{rows: 5, lastOffset: "300"}, rejected: true, aborted: &failedJobIds{Start: 201, End: 300}},
		{name: "more rejected than the chunk holds: earlier chunks too", info: chunked(), rej: rejection{rows: 25, lastOffset: "200"}, rejected: true, aborted: &failedJobIds{Start: 1, End: 200}},
		{name: "more rejected than the last chunk holds: every chunk", info: chunked(), rej: rejection{rows: 31, lastOffset: "300"}, rejected: true},
		{name: "offset ends no chunk", info: chunked(), rej: rejection{rows: 1, lastOffset: "150"}, rejected: true},
		{name: "no chunk ends recorded", info: &importInfo{Table: "TRACKS", FirstOffset: "1", Offset: "300", Count: 60}, rej: rejection{rows: 1, lastOffset: "200"}, rejected: true},
		{name: "discards are never aborted", info: &importInfo{Table: discardsTable(), FirstOffset: "1", Offset: "3"}, rej: rejection{rows: 1, lastOffset: "2"}, rejected: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rejected, aborted := rejectedRange(tc.rej, tc.info)
			require.Equal(t, tc.rejected, rejected)
			require.Equal(t, tc.aborted, aborted)
		})
	}
}

func TestAbortedRows(t *testing.T) {
	info := &importInfo{Count: 60, ChunkEnds: []int64{100, 200, 300}, ChunkRows: []int{10, 20, 30}}
	require.Zero(t, abortedRows(info), "not aborted")
	info.Aborted = true
	require.Equal(t, 60, abortedRows(info), "aborted whole")
	info.FailedJobIds = &failedJobIds{Start: 101, End: 200}
	require.Equal(t, 20, abortedRows(info), "only the middle chunk")
	info.FailedJobIds = &failedJobIds{Start: 1, End: 200}
	require.Equal(t, 30, abortedRows(info), "the first two chunks")
}

func TestChunkBounds(t *testing.T) {
	jobIDs := []int64{11, 12, 13, 14, 15, 16}
	chunks := []restapi.Chunk{{First: 0, Last: 1}, {First: 2, Last: 4}, {First: 5, Last: 5}}
	ends, rows := chunkBounds(chunks, jobIDs, 6)
	require.Equal(t, []int64{12, 15, 16}, ends)
	require.Equal(t, []int{2, 3, 1}, rows)
	ends, rows = chunkBounds(chunks, jobIDs, 5)
	require.Equal(t, []int64{12, 15}, ends, "only the chunks holding the importing rows, after a failed append")
	require.Equal(t, []int{2, 3}, rows)
	ends, rows = chunkBounds(chunks, jobIDs, 0)
	require.Empty(t, ends)
	require.Empty(t, rows)
}

// reopenRecordingAPI wraps fakeHP to record the channels opened, and to hold each open until limit of them are in
// flight at once, or until a timeout: opened one at a time, each open would wait for the timeout.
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
		concurrency = 4
	)
	api, wh := newFakeHP(), newFakeWarehouse()
	conf := config.New()
	conf.Set("SnowpipeStreaming.HP.pollConcurrency", concurrency)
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
	require.True(t, res.HasFailed)

	t.Run("each channel is reopened once, several at a time", func(t *testing.T) {
		require.Len(t, rec.opens, tables)
		for pipe, n := range rec.opens {
			require.Equal(t, 1, n, pipe)
		}
		require.Equal(t, concurrency, rec.maxInFlight, "up to pollConcurrency reopens at a time")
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

	t.Run("channels reopened are kept; those that couldn't be are forgotten", func(t *testing.T) {
		kept := lo.Map(lo.Keys(restarted.state.channels), func(key channelKey, _ int) string { return key.table })
		require.ElementsMatch(t, []string{"T04", "T05", "T06", "T07", "T08", "T09", "T10", "T11"}, kept)
		for key, ch := range restarted.state.channels {
			require.Equal(t, firstLane(key.table), key)
			require.Equal(t, key.table+"-STREAMING", ch.ref.Pipe)
		}
	})
}

// TestManagerV2_recoverFailedImports_inheritsRejections checks that a channel reopened in parallel with others still
// carries the rejections recorded on the channel it replaces, and aborts the import they belong to.
func TestManagerV2_recoverFailedImports_inheritsRejections(t *testing.T) {
	api, wh := newFakeHP(), newFakeWarehouse()
	m := newTestManagerV2(t, api, wh, stats.NOP, nil)
	file, jobIDs := writeBatch(t, tableEvent("A", 1), tableEvent("B", 2))
	_, infos := importIDOf(t, upload(m, file, jobIDs))
	require.Len(t, infos, 2)

	// A's rows were rejected: recorded on its channel before the reopen. Both imports failed.
	m.state.channels[firstLane("A")].rejectedRows, m.state.channels[firstLane("A")].lastRejectedOffset = 1, "1"
	api.commit()
	for _, info := range infos {
		info.Failed = true
	}
	m.state.mu.Lock()
	m.recoverFailedImports(context.Background(), "DB", infos)
	m.state.mu.Unlock()

	byTable := lo.KeyBy(infos, func(info *importInfo) string { return info.Table })
	require.True(t, byTable["A"].Aborted, "committed, but with rejected rows")
	require.False(t, byTable["B"].Failed, "committed before the reopen")
	require.EqualValues(t, 1, m.state.channels[firstLane("A")].rejectedRows, "the reopened channel inherits the rejections")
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
		require.Contains(t, m.state.polled, firstLane("A"), "A is settled for this batch")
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
		require.Zero(t, wh.informationSchemaReads, "SHOW COLUMNS wasn't truncated")
		require.Zero(t, wh.columnReads, "every table came from the namespace read")
	})

	t.Run("SHOW COLUMNS at its row limit is replaced by one INFORMATION_SCHEMA read of the whole namespace", func(t *testing.T) {
		wh := existing()
		wh.tables["IDENTIFIES"] = maps.Clone(trackColumns) // not in the batch
		wh.truncateNamespace = true
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, newFakeHP(), wh, statsStore, nil)
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Equal(t, 1, wh.informationSchemaReads)
		require.Zero(t, wh.columnReads, "no table read on its own")
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_schema_cache_refresh", hpTestTags(stats.Tags{"trigger": "namespace_information_schema"})).LastValue())
		require.Nil(t, statsStore.Get("snowpipe_streaming_schema_cache_refresh", hpTestTags(stats.Tags{"trigger": "namespace_per_table"})))
		cachedTables := lo.Map(lo.Keys(m.schemas.cache), func(key string, _ int) string { return key[strings.LastIndex(key, ".")+1:] })
		require.ElementsMatch(t, []string{"TRACKS", "PAGES", "SCREENS", "IDENTIFIES"}, cachedTables, "every table of the namespace is cached")

		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 1, wh.namespaceReads, "cached until the TTL")
		require.Equal(t, 1, wh.informationSchemaReads)
		require.Zero(t, wh.columnReads)
	})

	t.Run("if INFORMATION_SCHEMA fails too, the batch's tables are read one at a time, with one warning", func(t *testing.T) {
		wh := existing()
		wh.truncateNamespace = true
		wh.informationSchemaErr = errors.New("No active warehouse selected in the current session")
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, newFakeHP(), wh, statsStore, nil)
		warnings := &warnCounter{Logger: logger.NOP}
		m.logger = warnings
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Equal(t, 1, wh.informationSchemaReads)
		require.Equal(t, 4, wh.columnReads, "the batch's three tables and the discards table, each once")
		require.EqualValues(t, 1, warnings.n.Load())
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_schema_cache_refresh", hpTestTags(stats.Tags{"trigger": "namespace_per_table"})).LastValue())
		require.Nil(t, statsStore.Get("snowpipe_streaming_schema_cache_refresh", hpTestTags(stats.Tags{"trigger": "namespace_information_schema"})))

		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 4, wh.columnReads, "cached until the TTL")
		require.Equal(t, 1, wh.namespaceReads)
		require.Equal(t, 1, wh.informationSchemaReads)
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

// The same column, read by SHOW COLUMNS or by INFORMATION_SCHEMA.COLUMNS, must have the same data type: the namespace is
// read one way or the other depending on its size, and tables one at a time with SHOW COLUMNS.
func TestInformationSchemaTypesMatchShowColumns(t *testing.T) {
	type informationSchemaType struct {
		dataType string
		scale    sql.NullInt64 // NULL for types other than numbers
	}
	scale := func(n int64) sql.NullInt64 { return sql.NullInt64{Int64: n, Valid: true} }
	testCases := []struct {
		name              string
		show              string
		informationSchema informationSchemaType
		want              string // empty for types we can't map
	}{
		{name: "number", show: `{"type":"FIXED","precision":38,"scale":0,"nullable":true}`, informationSchema: informationSchemaType{"NUMBER", scale(0)}, want: "int"},
		{name: "number with a scale", show: `{"type":"FIXED","precision":38,"scale":2,"nullable":true}`, informationSchema: informationSchemaType{"NUMBER", scale(2)}, want: "float"},
		{name: "float", show: `{"type":"REAL","nullable":true}`, informationSchema: informationSchemaType{"FLOAT", sql.NullInt64{}}, want: "float"},
		{name: "text", show: `{"type":"TEXT","length":16777216,"nullable":true}`, informationSchema: informationSchemaType{"TEXT", sql.NullInt64{}}, want: "string"},
		{name: "binary", show: `{"type":"BINARY","length":8388608,"nullable":true}`, informationSchema: informationSchemaType{"BINARY", sql.NullInt64{}}, want: "string"},
		{name: "boolean", show: `{"type":"BOOLEAN","nullable":true}`, informationSchema: informationSchemaType{"BOOLEAN", sql.NullInt64{}}, want: "boolean"},
		{name: "date", show: `{"type":"DATE","nullable":true}`, informationSchema: informationSchemaType{"DATE", sql.NullInt64{}}, want: "datetime"},
		{name: "time", show: `{"type":"TIME","precision":0,"scale":9,"nullable":true}`, informationSchema: informationSchemaType{"TIME", sql.NullInt64{}}, want: "datetime"},
		{name: "timestamp_ntz", show: `{"type":"TIMESTAMP_NTZ","precision":0,"scale":9}`, informationSchema: informationSchemaType{"TIMESTAMP_NTZ", sql.NullInt64{}}, want: "datetime"},
		{name: "timestamp_ltz", show: `{"type":"TIMESTAMP_LTZ","precision":0,"scale":9}`, informationSchema: informationSchemaType{"TIMESTAMP_LTZ", sql.NullInt64{}}, want: "datetime"},
		{name: "timestamp_tz", show: `{"type":"TIMESTAMP_TZ","precision":0,"scale":9}`, informationSchema: informationSchemaType{"TIMESTAMP_TZ", sql.NullInt64{}}, want: "datetime"},
		{name: "timestamp with a scale is not a float", show: `{"type":"TIMESTAMP_NTZ","precision":0,"scale":9}`, informationSchema: informationSchemaType{"TIMESTAMP_NTZ", scale(9)}, want: "datetime"},
		{name: "variant", show: `{"type":"VARIANT","nullable":true}`, informationSchema: informationSchemaType{"VARIANT", sql.NullInt64{}}, want: "json"},
		{name: "object", show: `{"type":"OBJECT","nullable":true}`, informationSchema: informationSchemaType{"OBJECT", sql.NullInt64{}}, want: "json"},
		{name: "array", show: `{"type":"ARRAY","nullable":true}`, informationSchema: informationSchemaType{"ARRAY", sql.NullInt64{}}, want: "json"},
		// The types the Iceberg table manager creates: number(10,0), number(19,0), double precision, unbounded varchar
		// (used for json too) and timestamp_ntz(6).
		{name: "iceberg int", show: `{"type":"FIXED","precision":10,"scale":0,"nullable":true}`, informationSchema: informationSchemaType{"NUMBER", scale(0)}, want: "int"},
		{name: "iceberg bigint", show: `{"type":"FIXED","precision":19,"scale":0,"nullable":true}`, informationSchema: informationSchemaType{"NUMBER", scale(0)}, want: "int"},
		{name: "iceberg double", show: `{"type":"REAL","nullable":true}`, informationSchema: informationSchemaType{"FLOAT", sql.NullInt64{}}, want: "float"},
		{name: "iceberg varchar", show: `{"type":"TEXT","length":134217728,"nullable":true}`, informationSchema: informationSchemaType{"TEXT", sql.NullInt64{}}, want: "string"},
		{name: "iceberg timestamp", show: `{"type":"TIMESTAMP_NTZ","precision":0,"scale":6}`, informationSchema: informationSchemaType{"TIMESTAMP_NTZ", sql.NullInt64{}}, want: "datetime"},
		{name: "iceberg map", show: `{"type":"MAP","nullable":true}`, informationSchema: informationSchemaType{"MAP", sql.NullInt64{}}},
		{name: "geography", show: `{"type":"GEOGRAPHY","nullable":true}`, informationSchema: informationSchemaType{"GEOGRAPHY", sql.NullInt64{}}},
		{name: "geometry", show: `{"type":"GEOMETRY","nullable":true}`, informationSchema: informationSchemaType{"GEOMETRY", sql.NullInt64{}}},
		{name: "vector", show: `{"type":"VECTOR","nullable":true}`, informationSchema: informationSchemaType{"VECTOR", sql.NullInt64{}}},
		{name: "decfloat", show: `{"type":"DECFLOAT","nullable":true}`, informationSchema: informationSchemaType{"DECFLOAT", sql.NullInt64{}}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			shown, _, err := scanShowColumnsByTable(&showRows{
				cols: []string{"table_name", "column_name", "data_type"},
				rows: [][]string{{"T", "C", tc.show}},
			})
			require.NoError(t, err)
			fromShow := shown["T"]["C"]
			fromInformationSchema := normaliseInformationSchemaType(tc.informationSchema.dataType, tc.informationSchema.scale.Int64)

			if tc.want == "" {
				// Both keep the column, marked unsupported: what follows the prefix is only for people reading it.
				require.True(t, strings.HasPrefix(fromShow, unsupportedDataTypePrefix), fromShow)
				require.Equal(t, unsupportedDataTypePrefix+tc.informationSchema.dataType, fromInformationSchema)
				return
			}
			require.Equal(t, tc.want, fromShow)
			require.Equal(t, tc.want, fromInformationSchema)
		})
	}
}

func TestSQLWarehouseSession_InformationSchemaColumns(t *testing.T) {
	const (
		database  = `my"db`
		namespace = `Weird"Ns'; DROP SCHEMA x; --`
		query     = `SELECT table_name, column_name, data_type, numeric_scale FROM "my""db".INFORMATION_SCHEMA.COLUMNS WHERE table_schema = ?`
	)
	newSession := func(t *testing.T) (*sqlWarehouseSession, sqlmock.Sqlmock) {
		t.Helper()
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		sf := snowflake.New(config.New(), logger.NOP, stats.NOP)
		sf.DB = sqlmw.New(db)
		return &sqlWarehouseSession{
			database:  database,
			namespace: namespace,
			connect:   func(context.Context) (*snowflake.Snowflake, error) { return sf, nil },
		}, mock
	}

	t.Run("the database is quoted, the namespace bound as is, and every table read in one query", func(t *testing.T) {
		session, mock := newSession(t)
		mock.ExpectQuery(query).WithArgs(namespace).WillReturnRows(
			sqlmock.NewRows([]string{"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "NUMERIC_SCALE"}).
				AddRow("TRACKS", "ID", "TEXT", nil).
				AddRow("TRACKS", "N", "NUMBER", 0).
				AddRow("TRACKS", "F", "NUMBER", 2).
				AddRow("PAGES", "PROPS", "OBJECT", nil).
				AddRow("PAGES", "AT", "TIMESTAMP_NTZ", nil).
				AddRow("PAGES", "LOCATION", "GEOGRAPHY", nil),
		)
		tables, err := session.InformationSchemaColumns(t.Context())
		require.NoError(t, err)
		require.Equal(t, map[string]whutils.ModelTableSchema{
			"TRACKS": {"ID": "string", "N": "int", "F": "float"},
			"PAGES":  {"PROPS": "json", "AT": "datetime", "LOCATION": unsupportedDataTypePrefix + "GEOGRAPHY"},
		}, tables)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("a namespace with no columns has no tables", func(t *testing.T) {
		session, mock := newSession(t)
		mock.ExpectQuery(query).WithArgs(namespace).WillReturnRows(
			sqlmock.NewRows([]string{"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "NUMERIC_SCALE"}),
		)
		tables, err := session.InformationSchemaColumns(t.Context())
		require.NoError(t, err)
		require.Empty(t, tables)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("a failed query is returned", func(t *testing.T) {
		session, mock := newSession(t)
		noWarehouse := &gosnowflake.SnowflakeError{Number: 606, Message: "No active warehouse selected in the current session."}
		mock.ExpectQuery(query).WithArgs(namespace).WillReturnError(noWarehouse)
		_, err := session.InformationSchemaColumns(t.Context())
		require.ErrorIs(t, err, noWarehouse)
		require.NoError(t, mock.ExpectationsWereMet())
	})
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

func TestIsPermanentSQLError(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		permanent bool
	}{
		{name: "not a Snowflake error", err: errors.New("i/o timeout")},
		{name: "deadline", err: context.DeadlineExceeded},
		{name: "cancelled statement", err: &gosnowflake.SnowflakeError{Number: 604, SQLState: "57014"}},
		{name: "internal error", err: &gosnowflake.SnowflakeError{Number: 1, SQLState: "XX000"}},
		{name: "insufficient privileges", err: &gosnowflake.SnowflakeError{Number: 3001, SQLState: "42501"}, permanent: true},
		{name: "invalid identifier", err: &gosnowflake.SnowflakeError{Number: 904, SQLState: "42000"}, permanent: true},
		{name: "unsupported feature", err: &gosnowflake.SnowflakeError{Number: 2040, SQLState: "0A000"}, permanent: true},
		{name: "data exception", err: &gosnowflake.SnowflakeError{Number: 100038, SQLState: "22018"}, permanent: true},
		{name: "wrapped", err: fmt.Errorf("creating table: %w", &gosnowflake.SnowflakeError{SQLState: "42501"}), permanent: true},
		{name: "connection rejected", err: &gosnowflake.SnowflakeError{Number: gosnowflake.ErrRoleNotExist}, permanent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.permanent, isPermanentSQLError(tc.err))
			require.Equal(t, tc.permanent, errors.Is(abortIfPermanent(tc.err), errAbort))
		})
	}
}

func TestIsChannelOpenRefused(t *testing.T) {
	apiErr := func(status int, code string) error { return &restapi.APIError{StatusCode: status, Code: code} }
	require.True(t, isChannelOpenRefused(apiErr(http.StatusUnauthorized, "")), "a 401 the client couldn't fix by refreshing its token")
	require.True(t, isChannelOpenRefused(apiErr(http.StatusForbidden, "")))
	require.True(t, isChannelOpenRefused(apiErr(http.StatusNotFound, restapi.CodeSchemaDoesNotExist)), "still missing after the table was recreated")
	require.False(t, isChannelOpenRefused(apiErr(http.StatusBadRequest, "ERR_SOMETHING")), "other 400s are retried")
	require.False(t, isChannelOpenRefused(apiErr(http.StatusServiceUnavailable, "")))
	require.False(t, isChannelOpenRefused(errors.New("connection reset")))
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

// Values and discard rows.

func TestHPRowsPrepareValues(t *testing.T) {
	m := newReadManager()
	rowOf := func(t *testing.T, columns map[string]string, schema whutils.ModelTableSchema, data map[string]any) string {
		t.Helper()
		events := testHPEvents("T", columns, 1, []map[string]any{data})
		info := &uploadInfo{tableName: "T", hpEvents: events, uuidTS: testUUIDTS}
		require.Empty(t, m.prepareEvents(info, schema))
		row, err := info.rows.build(nil, events[0], &rowScratch{})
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

// The reference the high-performance path's rows are checked against: how it read events, detected discards, prepared
// values and marshalled rows before it built rows from the batch file's JSON (see [hpRows]). Test code only.

// refReadEvents reads the batch file's events as [Manager.readEvents] does, uuid_ts set to uuidTS.
func refReadEvents(tb testing.TB, path, uuidTS string) []*event {
	tb.Helper()
	b, err := os.ReadFile(path)
	require.NoError(tb, err)
	var events []*event
	for line := range strings.SplitSeq(strings.TrimSuffix(string(b), "\n"), "\n") {
		var e event
		require.NoError(tb, jsonrs.Unmarshal([]byte(line), &e))
		e.setUUIDTimestamp(uuidTS)
		events = append(events, &e)
	}
	return events
}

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

// refDecoded returns the event as the classic decoding of its line returns it, uuid_ts set to uuidTS.
func refDecoded(tb testing.TB, e *hpEvent, uuidTS string) *event {
	tb.Helper()
	var decoded event
	decoded.Metadata.JobID, decoded.Message.Metadata.Table = e.jobID, e.table
	if e.columns != nil {
		decoded.Message.Metadata.Columns = columnsMap(e.columns)
	}
	if e.data != nil {
		require.NoError(tb, jsonrs.Unmarshal(e.data, &decoded.Message.Data))
	}
	decoded.setUUIDTimestamp(uuidTS)
	return &decoded
}

// refRowOf returns the row of the event as the high-performance path marshalled it from its decoded event.
func refRowOf(tb testing.TB, e *hpEvent, schema whutils.ModelTableSchema, uuidTS string) []byte {
	tb.Helper()
	rows, _ := refPrepare([]*event{refDecoded(tb, e, uuidTS)}, schema, e.table, "")
	require.NotNil(tb, rows[0], "the event marshals")
	return rows[0]
}

// refDuplicateIDs is how the high-performance path counted the duplicate ids of a table's prepared, decoded events.
func refDuplicateIDs(events []*event) (n int) {
	idColumn := whutils.ToProviderCase(whutils.SnowpipeStreaming, "id")
	var (
		strs   = make(map[string]struct{}, len(events))
		raws   = make(map[string]struct{})
		others = make(map[any]struct{})
	)
	for _, e := range events {
		id, ok := e.Message.Data[idColumn]
		if !ok {
			continue
		}
		var dup bool
		switch v := id.(type) {
		case string:
			dup = seenBefore(strs, v)
		case json.RawMessage:
			dup = seenBefore(raws, string(v))
		case nil, float64, bool, json.Number:
			dup = seenBefore(others, id)
		}
		if dup {
			n++
		}
	}
	return n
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

// readTime is when the batches of [diffBatch] are read and their tables prepared.
var readTime = time.Date(2026, 12, 10, 10, 0, 0, 123_000_000, time.UTC)

// newReadManager returns a manager that only reads batches and builds rows, at readTime.
func newReadManager() *ManagerV2 {
	clock := func() time.Time { return readTime }
	return &ManagerV2{base: &Manager{now: clock, logger: logger.NOP}, logger: logger.NOP, now: clock}
}

// diffLines is [diffBatch] of a batch file of the given lines.
func diffLines(t *testing.T, lines []string, schemas map[string]whutils.ModelTableSchema) {
	t.Helper()
	var sb strings.Builder
	for _, line := range lines {
		sb.WriteString(line)
		sb.WriteByte('\n')
	}
	path := filepath.Join(t.TempDir(), "batch.txt")
	require.NoError(t, os.WriteFile(path, []byte(sb.String()), 0o600))
	diffBatch(t, path, len(lines), schemas)
}

// diffBatch reads the batch file of n events, then prepares each table against its schema and builds its rows, both
// as the high-performance path does and as it did on decoded events, and requires the same rows, byte for byte and in
// order, the same discards, in whatever order, the same table schemas and the same duplicate ids.
func diffBatch(t *testing.T, path string, n int, schemas map[string]whutils.ModelTableSchema) {
	t.Helper()
	m := newReadManager()
	events, uuidTS, err := m.readBatch(path, n)
	require.NoError(t, err)
	require.Len(t, events, n)
	formattedTS := readTime.Format(misc.RFC3339Milli)
	require.Equal(t, formattedTS, uuidTS)

	ref := lo.GroupBy(refReadEvents(t, path, formattedTS), func(e *event) string { return e.Message.Metadata.Table })
	infos := tablesToSend(events, uuidTS)
	require.Len(t, infos, len(ref))
	for _, info := range infos {
		refEvents := ref[info.tableName]
		slices.SortStableFunc(refEvents, func(a, b *event) int { return cmp.Compare(a.Metadata.JobID, b.Metadata.JobID) })
		require.Equal(t, jobIDsOf(refEvents), info.jobIDs, "table %s", info.tableName)
		require.Equal(t, schemaFromEvents(refEvents), info.eventsSchema, "table %s", info.tableName)
		schema := schemas[info.tableName]

		wantRows, wantDiscards := refPrepare(refEvents, schema, info.tableName, formattedTS)
		discards := m.prepareEvents(info, schema)
		require.Equal(t, discardRowsOf(t, wantDiscards), discardRowsOf(t, discards), "discards of table %s", info.tableName)
		require.Equal(t, refDuplicateIDs(refEvents), duplicateIDs(info.rows, info.hpEvents), "duplicate ids of table %s", info.tableName)

		var scratch rowScratch
		for i, e := range info.hpEvents {
			row, err := info.rows.build(nil, e, &scratch)
			if wantRows[i] == nil {
				require.Error(t, err, "job %d", e.jobID)
				continue
			}
			require.NoError(t, err, "job %d", e.jobID)
			require.Equal(t, string(wantRows[i]), string(row), "row of job %d of table %s", e.jobID, info.tableName)
		}
	}
}

// discardRowsOf returns the rows of the discards, sorted.
func discardRowsOf(t *testing.T, discards []discardInfo) []string {
	t.Helper()
	rows := lo.Map(discards, func(d discardInfo, _ int) string {
		b, err := jsonrs.Marshal(discardRowHPOf(d))
		require.NoError(t, err)
		return string(b)
	})
	slices.Sort(rows)
	return rows
}

// rowCase is a batch of one table, T, whose events have the given columns and data, JSON as written.
type rowCase struct {
	name    string
	schema  whutils.ModelTableSchema
	columns string // the events' columns, unless an event has its own
	events  []rowEvent
}

type rowEvent struct {
	columns string // the event's own columns, if any; "-" for none
	data    string // "" for no data
}

// rowCases are events of every kind of value the high-performance path builds rows of. A discard's id and received_at
// are the event's own, whose columns aren't converted: decoded events converted their values in no particular order,
// so a discard had the id or received_at of the event either before or after converting them (see
// TestHPRowsDiscardsAfterConverting).
func rowCases() []rowCase {
	typed := whutils.ModelTableSchema{
		"ID": "string", "RECEIVED_AT": "datetime", "I": "int", "F": "float", "B": "boolean", "S": "string", "D": "datetime",
		"J": "json", "T": "text", "BI": "bigint",
	}
	const typedColumns = `{"ID":"string","RECEIVED_AT":"datetime","I":"int","F":"float","B":"boolean","S":"string","D":"datetime","J":"json","T":"text","BI":"bigint"}`
	with := func(overrides string) string { // the typed columns, some of them of another type
		return strings.TrimSuffix(typedColumns, "}") + "," + strings.TrimPrefix(overrides, "{")
	}
	const ids = `"ID":"id-1","RECEIVED_AT":"2026-12-10T09:00:00.000Z"`
	values := whutils.ModelTableSchema{"ID": "string", "RECEIVED_AT": "datetime", "S": "string", "N": "int", "J": "json", "J2": "json", "UUID_TS": "datetime"}
	const valueColumns = `{"ID":"string","RECEIVED_AT":"datetime","S":"string","N":"int","J":"json","J2":"json"}`
	return []rowCase{
		{
			name: "values of every type", schema: typed, columns: typedColumns,
			events: []rowEvent{
				{data: `{` + ids + `,"I":12,"F":1.5,"B":true,"S":"text","D":"2026-12-10T09:00:00Z","J":{"a":1},"T":"long text","BI":9007199254740993}`},
				{data: `{` + ids + `,"I":-3,"F":-0.000001,"B":false,"S":"","D":"2026-12-10","J":[1,"two",null],"T":"","BI":-1}`},
				{data: `{` + ids + `,"I":null,"F":null,"B":null,"S":null,"D":null,"J":null,"T":null,"BI":null}`},
			},
		},
		{
			name: "converted values", schema: typed,
			events: []rowEvent{
				{columns: with(`{"I":"float"}`), data: `{` + ids + `,"I":2.5}`},
				{columns: with(`{"BI":"float"}`), data: `{` + ids + `,"BI":7.9}`},
				{columns: with(`{"F":"int"}`), data: `{` + ids + `,"F":3}`},
				{columns: with(`{"S":"int"}`), data: `{` + ids + `,"S":5}`},
				{columns: with(`{"S":"float"}`), data: `{` + ids + `,"S":2.25}`},
				{columns: with(`{"S":"boolean"}`), data: `{` + ids + `,"S":true}`},
				{columns: with(`{"S":"datetime"}`), data: `{` + ids + `,"S":"2026-12-10T09:00:00Z"}`},
				{columns: with(`{"S":"json"}`), data: `{` + ids + `,"S":{"b":2,"a":[1,{"z":null,"<":"&"}]}}`},
				{columns: with(`{"S":"json"}`), data: `{` + ids + `,"S":[3, 2 ,1]}`},
				{columns: with(`{"T":"int"}`), data: `{` + ids + `,"T":1e3}`},
				{columns: with(`{"J":"int"}`), data: `{` + ids + `,"J":1}`},
				{columns: with(`{"J":"float"}`), data: `{` + ids + `,"J":1.25}`},
				{columns: with(`{"J":"boolean"}`), data: `{` + ids + `,"J":false}`},
				{columns: with(`{"J":"string"}`), data: `{` + ids + `,"J":"abc \"quoted\" <b>"}`},
				{columns: with(`{"J":"string"}`), data: `{` + ids + `,"J":"{\"x\":1}"}`},
				{columns: with(`{"J":"string"}`), data: `{` + ids + `,"J":["a",{"b":1}]}`},
				{columns: with(`{"J":"datetime"}`), data: `{` + ids + `,"J":"2026-12-10T09:00:00Z"}`},
				{columns: with(`{"S":"int"}`), data: `{` + ids + `}`},                       // converted though absent: "<nil>"
				{columns: with(`{"S":"int","J":"string"}`), data: `{` + ids + `,"S":null}`}, // and J absent: "\"<nil>\""
			},
		},
		{
			name: "discarded values", schema: typed,
			events: []rowEvent{
				{columns: with(`{"I":"string"}`), data: `{` + ids + `,"I":"12"}`},
				{columns: with(`{"I":"boolean"}`), data: `{` + ids + `,"I":true}`},
				{columns: with(`{"F":"string"}`), data: `{` + ids + `,"F":"1.5"}`},
				{columns: with(`{"F":"int"}`), data: `{` + ids + `,"F":"not a number"}`},
				{columns: with(`{"I":"float"}`), data: `{` + ids + `,"I":"2.5"}`},
				{columns: with(`{"B":"string"}`), data: `{` + ids + `,"B":"true"}`},
				{columns: with(`{"D":"string"}`), data: `{` + ids + `,"D":"yesterday"}`},
				{columns: with(`{"D":"int","B":"int","I":"json"}`), data: `{` + ids + `,"D":1,"B":0,"I":{"a":[1,2]}}`},
				{columns: with(`{"I":"string"}`), data: `{"ID":"id-2","I":"x"}`},                              // no received_at: not recorded
				{columns: with(`{"I":"string"}`), data: `{"RECEIVED_AT":"2026-12-10T09:00:00.000Z","I":"x"}`}, // no id: not recorded
				{columns: with(`{"I":"string"}`), data: `{"ID":null,"RECEIVED_AT":null,"I":"x"}`},
				{columns: with(`{"I":"string"}`), data: `{"ID":7,"RECEIVED_AT":{"at":1},"I":"x"}`},
				{columns: with(`{"I":"string","F":"boolean"}`), data: `{` + ids + `,"I":"x","F":true}`},
			},
		},
		{
			name: "prepared values", schema: values, columns: valueColumns,
			events: []rowEvent{
				{data: `{"S":["x",1,{"k":"v"}],"N":{"b":1,"a":2},"J":{"b":1,"a":[2,{"d":1,"c":null}]},"J2":[]}`},
				{data: `{"S":[],"N":{},"J":{},"J2":[ ]}`},
				{data: `{"S":{"html":"<a href=\"x\">&</a>","u":"\u2028é日本"},"J":{"html":"<&>","esc":"\u00e9\n\t\/"}}`},
				{data: `{"S":[1.0,1e2,-0,0.10],"J":[1.0,1e2,-0,0.10],"J2":{"z":1, "a" : 2}}`},
				{data: `{"J":"{\"a\":[1,2]}","J2":"[1, 2,\n 3]"}`},
				{data: `{"J":" {\"b\":1,\"a\":\"<&>\"} ","J2":"\t[\"\u2028\"]\n"}`},
				{data: `{"J":"{\"b\":1,\"a\":\"x y\"}","J2":"{\"html\":\"<b>\"}"}`},
				{data: `{"J":"{\"a\":\"\\u00e9\\u0026\"}","J2":"[\"\\ud83d\\ude00\"]"}`},
				{data: `{"J":"123","J2":"\"x\""}`},
				{data: `{"J":"{\"a\":","J2":"{\"a\":1} x"}`},
				{data: `{"J":"[1]x","J2":"plain"}`},
				{data: `{"J":"","J2":"   "}`},
				{data: `{"J":"\u00a0[1]\u00a0","J2":"\u2028{}"}`},
				{data: `{"J":"{\"a\":1}","J2":"{\"\\u003c\":\"\\u2028\"}"}`},
				{data: `{"J":"{\"a\":\"\u00e9\u003c\u003E\u0026\u2028\"}","J2":"\u005b\u0031\u005d"}`},
				{data: `{"J":"[\"\ud83d\ude00\",\"\uD83D\uDE00\"]","J2":"{\"\u00e9\":\"\u2029\"}"}`},
				{data: `{"J":"[\"\ud83d\"]","J2":"[\"\udc00\"]"}`},
				{data: `{"J":"[\"\ud83d\u0041\"]","J2":"[\"\ud83d\ud83d\"]"}`},
				{data: `{"J":"[\"\ud83d","J2":"[\"\u0041"}`},
				{data: `{"J":"[\"\\u00zz\"]","J2":"{\"a\":\"\\u00zz\"}"}`},
				{data: `{"J":"[\"<>&\"]","J2":"{\"a\" : \"<\"}"}`},
				{data: "{\"J\":\"[\\\"\xff\\\"]\",\"J2\":\"{\\\"a\\\":\\\"\\\\u2028\\\"}\"}"},
				{data: `{"J":"{\"a\":\"&\"}","J2":"[\">\"]"}`},
				{data: `{"J":"{\"a\":\"<\"}","J2":"[\"x\",\"y\"]"}`},
				{data: "{\"J\":\"{\\\"a\\\":\\\"\u2028\\\"}\",\"J2\":\"[\\\"\u2029\\\"]\"}"},
				{data: `{"J":"{\"a\":\"\\\"&\\\\\"}","J2":"{\"b\":[1, 2]}"}`},
				{data: `{"S":{"a":"x\"y\\z"},"N":["\"",{"\\":"\\\\"}]}`},
				{data: `{"S":"{\"not\":\"parsed\"}","N":"[1]"}`},
				{data: `{"OTHER":[1,2],"MORE":{"a":"b"},"LAST":"{\"a\":1}"}`},
			},
		},
		{
			name: "uuid_ts", schema: values,
			events: []rowEvent{
				{columns: `{"ID":"string","UUID_TS":"datetime"}`, data: `{"ID":"a"}`},
				{columns: `{"ID":"string","UUID_TS":"datetime"}`, data: `{"ID":"b","UUID_TS":"2020-01-01T00:00:00Z"}`},
				{columns: `{"ID":"string","UUID_TS":"datetime"}`, data: `{"UUID_TS":1,"ID":"c"}`},
				{columns: `{"ID":"string","UUID_TS":"string"}`, data: `{"ID":"d"}`},
				{columns: `{"ID":"string"}`, data: `{"ID":"e","UUID_TS":"kept"}`},
				{columns: `{"UUID_TS":"datetime"}`, data: `{}`},
				{columns: `{"UUID_TS":"datetime","ZZ":"string","AA":"string"}`, data: `{"MM":1}`},
			},
		},
		{
			name: "strings", schema: values, columns: valueColumns,
			events: []rowEvent{
				{data: `{"S":"plain ascii ~!@#$%^*()_+-=[]{}|;':,./?"}`},
				{data: `{"S":"html <b> & </b>"}`},
				{data: `{"S":"\u003chtml\u003e \u0026"}`},
				{data: `{"S":"escapes \" \\ \/ \b \f \n \r \t"}`},
				{data: `{"S":"quote \"","J":"backslash \\","N":"slash \/","J2":"newline \n"}`},
				{data: `{"S":"backspace \b","J":"form feed \f","N":"return \r","J2":"tab \t"}`},
				{data: `{"S":"\u0008","J":"\u000c","N":"\u000a","J2":"\u0009"}`},
				{data: `{"S":"\u000d","J":"\u0022","N":"\u005c","J2":"\u002f"}`},
				{data: `{"S":"\u003e","J":"\u003E","N":"\u2029","J2":"\u0041"}`},
				{data: `{"S":"controls \u0000 \u0001 \u001f \u007f \u0008 \u000c"}`},
				{data: `{"S":"\u00e9 é 日本語 \ud83d\ude00 😀"}`},
				{data: `{"S":"separators \u2028 \u2029  "}`},
				{data: `{"S":"lone surrogate \ud800 x","N":"\udc00"}`},
				{data: `{"S":"replacement \ufffd �"}`},
				{data: `{"S":"upper \u00E9 \u003C"}`},
				{data: "{\"S\":\"invalid utf-8 \xff\xfe end\",\"J\":\"[\\\"\xc3\x28\\\"]\"}"},
				{data: "{\"S\":\"raw del \x7f\"}"},
			},
		},
		{
			name: "numbers", schema: values, columns: valueColumns,
			events: []rowEvent{
				{data: `{"N":0,"S":-0,"J":[0.0,-0.0,1.0,1.50,100,1e2,1E2,1e+2,1.5e-3]}`},
				{data: `{"N":123456789012345,"S":1234567890123456,"J":[12345678901234567,123456789012345678901,9007199254740993]}`},
				{data: `{"N":0.1,"S":0.000001,"J":[0.0000001,1e-7,1e21,1e20,999999999999999999999,1.7976931348623157e308]}`},
				{data: `{"N":-1.25e-10,"S":3.141592653589793,"J":[5e-324,2.2250738585072014e-308,-1e-6]}`},
			},
		},
		{
			name: "keys", schema: values, columns: valueColumns,
			events: []rowEvent{
				{data: `{"S":"1","N":2,"ID":"z","J":3}`},
				{data: `{"S":"first","S":"last","N":1,"N":{"a":1}}`},
				{data: `{"S\u0041":"escaped key","ÉTÉ":1,"日本":2,"a<b":3,"\u00e9":4,"":5}`},
				{data: "{\"bad \xff key\":1,\"S\":2}"},
				{data: `{"J":{"b":1,"a":2,"a":3},"S":{"\u0062":1,"a":2}}`},
				{data: ` { "S" : "spaced" , "N" : [ 1 , 2 ] , "J" : { "b" : 1 , "a" : 2 } } `},
				{data: "{\t\"S\":\r\"cr\"\t}"},
			},
		},
		{
			name: "empty and null data", schema: values,
			events: []rowEvent{
				{columns: `{"S":"string"}`, data: `{}`},
				{columns: `{"S":"string"}`, data: `null`},
				{columns: `{"S":"string"}`},
				{columns: "-", data: `{"S":"no columns"}`},
				{columns: `null`, data: `{"S":"null columns"}`},
				{columns: `{}`, data: `{"S":"empty columns"}`},
			},
		},
		{
			name: "nested", schema: values, columns: valueColumns,
			events: []rowEvent{
				{data: `{"J":` + strings.Repeat(`{"a":[`, 100) + `1` + strings.Repeat(`]}`, 100) + `,"S":` + strings.Repeat(`[`, 200) + strings.Repeat(`]`, 200) + `}`},
				{data: `{"J":{"z":{"y":{"x":[{"b":1,"a":2},{"d":[],"c":{}}]}}},"S":{"z":{"b":1,"a":2}}}`},
			},
		},
		{
			name: "large values", schema: values, columns: valueColumns,
			events: []rowEvent{
				{data: `{"S":"` + strings.Repeat("abcdefghij", 600_000) + `","J":"[1,\"<x>\"]"}`},
				{data: `{"J":[` + strings.Repeat(`{"k":"v","n":1.5},`, 100_000) + `{}],"S":{"t":"` + strings.Repeat("é&", 100_000) + `"}}`},
			},
		},
	}
}

func TestHPRowsMatchDecodedEvents(t *testing.T) {
	for _, lib := range []string{jsonrs.SonnetLib, jsonrs.StdLib, jsonrs.JsoniterLib} { // sonnet is the default
		t.Run(lib, func(t *testing.T) {
			defer func(j jsonrs.JSON) { jsonrs.Default = j }(jsonrs.Default)
			jsonrs.Default = jsonrs.NewWithLibrary(lib)
			for _, c := range rowCases() {
				t.Run(c.name, func(t *testing.T) {
					lines := make([]string, len(c.events))
					for i, e := range c.events {
						columns := cmp.Or(e.columns, c.columns)
						if columns == "-" {
							columns = ""
						}
						lines[i] = hpLine("T", columns, e.data, int64(i+1))
					}
					diffLines(t, lines, map[string]whutils.ModelTableSchema{"T": c.schema})
				})
			}
			t.Run("tables", func(t *testing.T) {
				lines := []string{
					hpLine("B", `{"ID":"string","UUID_TS":"datetime"}`, `{"ID":"b1"}`, 5),
					hpLine("A", `{"ID":"string","N":"float"}`, `{"ID":"a1","N":1}`, 9),
					hpLine("B", `{"ID":"string","UUID_TS":"datetime"}`, `{"ID":"b1"}`, 2),
					hpLine("A", `{"ID":"string","N":"int"}`, `{"ID":"a2","N":2}`, 3),
					hpLine("C", `{"ID":"json"}`, `{"ID":"{\"k\":1}"}`, 4),
					hpLine("C", `{"ID":"json"}`, `{"ID":"{\"k\": 1}"}`, 1),
					hpLine("C", `{"ID":"json"}`, `{"ID":"{\"k\":1}"}`, 7),
				}
				diffLines(t, lines, map[string]whutils.ModelTableSchema{
					"A": {"ID": "string", "N": "int"},
					"B": {"ID": "string", "UUID_TS": "datetime"},
					"C": {"ID": "json"},
				})
			})
			for seed := range uint64(8) {
				t.Run("random events, seed "+strconv.FormatUint(seed, 10), func(t *testing.T) {
					lines, schemas := randomBatch(2000, seed)
					diffLines(t, lines, schemas)
				})
			}
		})
	}
	t.Run("realistic batch", func(t *testing.T) {
		const n = 2000
		path, schemas := writeRealisticBatch(t, n, 20, 7)
		diffBatch(t, path, n, schemas)
	})
}

// randomBatch returns n events of random values, of 5 tables, written in random ways: spaces, key orders, number
// formats and escapes, with the schemas of their tables. Columns of some events have another type than their table's.
func randomBatch(n int, seed uint64) ([]string, map[string]whutils.ModelTableSchema) {
	r := mrand.New(mrand.NewPCG(seed, seed+1))
	types := []string{"string", "int", "float", "boolean", "datetime", "json", "text"}
	columnNames := []string{"A", "B", "C", "D", "E", "F", "G", "H", "UUID_TS", "a", "É"}
	schemas := make(map[string]whutils.ModelTableSchema)
	for k := range 5 {
		schema := whutils.ModelTableSchema{"ID": "string", "RECEIVED_AT": "datetime"}
		for _, c := range columnNames {
			schema[c] = types[r.IntN(len(types))]
		}
		schemas["T"+strconv.Itoa(k)] = schema
	}
	space := func() string {
		if r.IntN(4) > 0 {
			return ""
		}
		return []string{" ", "\r", "\t", "  "}[r.IntN(4)]
	}
	str := func() string {
		parts := []string{
			"a", "é", "日", "😀", "<", ">", "&", `\"`, `\\`, `\/`, `\n`, `\r`, `\t`, `\b`, `\f`, `\u0008`, `\u000c`, `\u000A`,
			`\u00e9`, `\u0026`, `\u003C`, `\u003e`, `\u2028`, "\u2028", `\u2029`, `\ud83d\ude00`, `\ud83d`, `\udc00`, `\uD83D\uDE00`, `\u0001`, `\u001f`, "\x7f",
			" ", "{", "}", "[", "]", ",", ":",
		}
		var sb strings.Builder
		for range r.IntN(8) {
			sb.WriteString(parts[r.IntN(len(parts))])
		}
		return `"` + sb.String() + `"`
	}
	number := func() string {
		return []string{"0", "-0", "1", "-17", "1.0", "2.50", "1e3", "1E-7", "0.000001", "123456789012345678", "3.14159", "1e21", "-2.5e-8", "42"}[r.IntN(14)]
	}
	var value func(depth int) string
	value = func(depth int) string {
		kind := r.IntN(9)
		if depth > 3 && kind >= 6 {
			kind = r.IntN(6)
		}
		switch kind {
		case 0:
			return "null"
		case 1:
			return []string{"true", "false"}[r.IntN(2)]
		case 2, 3:
			return number()
		case 4:
			return str()
		case 5: // JSON text in a string
			quoted, err := jsonrs.Marshal(value(depth + 3)) // as JSON, which strconv.Quote is not
			if err != nil {
				panic(err)
			}
			return string(quoted)
		case 6, 7:
			keys := []string{"x", "y", "z", "a", "B", "é", "<k>"}
			var members []string
			for range r.IntN(4) {
				members = append(members, space()+strconv.Quote(keys[r.IntN(len(keys))])+space()+":"+space()+value(depth+1))
			}
			return "{" + strings.Join(members, ",") + space() + "}"
		default:
			var items []string
			for range r.IntN(4) {
				items = append(items, space()+value(depth+1)+space())
			}
			return "[" + strings.Join(items, ",") + "]"
		}
	}
	lines := make([]string, n)
	for i := range lines {
		table := "T" + strconv.Itoa(r.IntN(5))
		schema := schemas[table]
		columns := map[string]string{"ID": "string", "RECEIVED_AT": "datetime"}
		members := []string{`"ID":` + strconv.Quote("id-"+strconv.Itoa(r.IntN(n))), `"RECEIVED_AT":"2026-12-10T09:00:00.000Z"`}
		for _, c := range columnNames {
			if r.IntN(3) == 0 {
				continue
			}
			typ := schema[c]
			v := value(0)
			if r.IntN(6) == 0 { // another type than the table's
				typ = types[r.IntN(len(types))]
			}
			// Converting a value that isn't a number between int and float columns panics: none are sent.
			intFloat := (typ == "int" && schema[c] == "float") || (typ == "float" && schema[c] == "int")
			if intFloat {
				v = number()
			}
			columns[c] = typ
			if r.IntN(10) == 0 && !intFloat {
				continue // a column without a value
			}
			members = append(members, space()+strconv.Quote(c)+space()+":"+space()+v)
		}
		r.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })
		cols, err := jsonrs.Marshal(columns)
		if err != nil {
			panic(err)
		}
		lines[i] = hpLine(table, string(cols), "{"+strings.Join(members, ",")+"}", int64(r.IntN(n)))
	}
	return lines, schemas
}

// TestHPRowsDiscardsAfterConverting checks that a discard has the event's id and received_at as converted, whatever
// the order of its columns. Decoded events converted their values in no particular order, so that a discard had them
// either before or after converting them.
func TestHPRowsDiscardsAfterConverting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.txt")
	line := hpLine("T", `{"ID":"int","RECEIVED_AT":"datetime","A":"string","Z":"string"}`, `{"ID":7,"RECEIVED_AT":"2026-12-10T09:00:00.000Z","A":"x","Z":"y"}`, 1)
	require.NoError(t, os.WriteFile(path, []byte(line+"\n"), 0o600))
	m := newReadManager()
	events, uuidTS, err := m.readBatch(path, 1)
	require.NoError(t, err)
	info := tablesToSend(events, uuidTS)[0]
	discards := m.prepareEvents(info, whutils.ModelTableSchema{"ID": "string", "RECEIVED_AT": "datetime", "A": "int", "Z": "int"})
	require.Len(t, discards, 2)
	require.Equal(t, []string{"A", "Z"}, []string{discards[0].columnName, discards[1].columnName}, "in the order of their columns")
	for _, d := range discards {
		require.Equal(t, "7", d.rowID, "the id converted to the table's string column")
		require.Equal(t, "2026-12-10T09:00:00.000Z", d.receivedAt)
	}
}

func TestReadBatch(t *testing.T) {
	m := newReadManager()
	read := func(t *testing.T, content string) ([]*hpEvent, error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "batch.txt")
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		events, _, err := m.readBatch(path, 0)
		return events, err
	}
	t.Run("lines as a scanner splits them", func(t *testing.T) {
		events, err := read(t, hpLine("T", `{"A":"int"}`, `{"A":1}`, 1)+"\r\n"+hpLine("U", "", `{"B":2}`, 2)+"\n"+hpLine("T", `{"A":"int"}`, "", 3))
		require.NoError(t, err)
		require.Len(t, events, 3)
		require.Equal(t, []int64{1, 2, 3}, hpJobIDsOf(events))
		require.Equal(t, []string{"T", "U", "T"}, lo.Map(events, func(e *hpEvent, _ int) string { return e.table }))
		require.Equal(t, `{"A":1}`, string(events[0].data))
		require.Len(t, hpLine("T", `{"A":"int"}`, `{"A":1}`, 1), events[0].lineBytes, "without the \\r")
		require.Same(t, events[0].columns, events[2].columns, "the same columns are shared")
		require.Nil(t, events[1].columns)
		require.Nil(t, events[2].data)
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
			require.Equal(t, int64(i), e.jobID)
			require.Len(t, lines[i], e.lineBytes)
		}
		require.Len(t, events[7].data, len(big)+8)
	})
	t.Run("an empty file has no events", func(t *testing.T) {
		events, err := read(t, "")
		require.NoError(t, err)
		require.Empty(t, events)
	})
	t.Run("columns by name, as decoding them into a map returns them, their names shared", func(t *testing.T) {
		events, err := read(t, hpLine("T", `{"B":"string","A":"int","B":"float"}`, "", 1)+"\n"+hpLine("T", `{"A":"int","C":"string"}`, "", 2))
		require.NoError(t, err)
		require.Equal(t, []columnType{{name: "A", typ: "int"}, {name: "B", typ: "float"}}, events[0].columns.columns, "the last of the same name")
		require.Equal(t, []columnType{{name: "A", typ: "int"}, {name: "C", typ: "string"}}, events[1].columns.columns)
		require.Same(t, unsafe.StringData(events[0].columns.columns[0].name), unsafe.StringData(events[1].columns.columns[0].name),
			"the columns read by a decoder share their names")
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
		_, _, err := m.readBatch(filepath.Join(t.TempDir(), "none"), 0)
		require.Error(t, err)
	})
}

// TestHPRowsCanonical checks the canonical JSON check against what marshalling the decoded JSON returns, for every
// jsonrs library: JSON it accepts must be what marshalling returns, byte for byte.
func TestHPRowsCanonical(t *testing.T) {
	r := mrand.New(mrand.NewPCG(3, 4))
	inputs := []string{
		`0`, `-0`, `1`, `-1`, `1.5`, `1.50`, `1e3`, `100`, `0.1`, `1e-7`, `0.000001`, `1e21`, `1e+21`, `123456789012345`,
		`1234567890123456`, `12345678901234567`, `9007199254740993`, `5e-324`, `1.7976931348623157e+308`, `true`, `false`,
		`null`, `""`, `"a"`, `"<"`, `"\u003c"`, `"\u003C"`, `"\u0026"`, `"\u2028"`, "\"\u2028\"", `"\n"`, `"\u000a"`,
		`"\b"`, `"\u0008"`, `"\f"`, `"\u000c"`, `"\u0001"`, `"\u001f"`, `"\u007f"`, "\"\x7f\"", `"\/"`, `"é"`,
		`"\u00e9"`, `"\ufffd"`, "\"\xff\"", `{}`, `[]`, `{"a":1,"b":2}`, `{"b":1,"a":2}`, `{"a":1,"a":2}`, `[1,2]`,
		`[ 1]`, `{"a" :1}`, `{"\u0061":1}`, `{"<":1}`, `{"a":{"c":[],"b":{}}}`,
	}
	for range 2000 {
		inputs = append(inputs, strconv.FormatFloat(r.NormFloat64()*math.Pow(10, float64(r.IntN(60)-30)), 'g', -1, 64))
		inputs = append(inputs, strconv.FormatFloat(float64(r.IntN(1_000_000))/100, 'f', -1, 64))
	}
	for _, lib := range []string{jsonrs.SonnetLib, jsonrs.StdLib, jsonrs.JsoniterLib} {
		t.Run(lib, func(t *testing.T) {
			j := jsonrs.NewWithLibrary(lib)
			for _, in := range inputs {
				var v any
				if j.Unmarshal([]byte(in), &v) != nil {
					continue
				}
				want, err := j.Marshal(v)
				require.NoError(t, err)
				if end, ok := canonicalValue([]byte(in), 0); ok && end == len(in) {
					require.Equal(t, string(want), in, "canonical JSON is what marshalling returns")
				}
			}
		})
	}
}

// TestHPRowsUnescape checks that strings are decoded without the JSON library when they can be, as the library decodes
// them, and left to it otherwise.
func TestHPRowsUnescape(t *testing.T) {
	for _, c := range []struct {
		name, in string
		ok       bool
	}{
		{name: "plain", in: `"abc é"`, ok: true},
		{name: "simple escapes", in: `"\" \\ \/ \b \f \n \r \t"`, ok: true},
		{name: "unicode escapes", in: `"\u003c\u003E\u0026\u00e9\u2028\u0000"`, ok: true},
		{name: "a surrogate pair", in: `"x\ud83d\ude00y\uD83D\uDE00"`, ok: true},
		{name: "a lone high surrogate", in: `"\ud83d"`},
		{name: "a high surrogate and no low one", in: `"\ud83d\u0041"`},
		{name: "two high surrogates", in: `"\ud83d\ud83d"`},
		{name: "a lone low surrogate", in: `"\ude00"`},
		{name: "invalid UTF-8", in: "\"\xff\""},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, ok := unescape(nil, []byte(c.in))
			require.Equal(t, c.ok, ok)
			if ok {
				var want string
				require.NoError(t, jsonrs.Unmarshal([]byte(c.in), &want))
				require.Equal(t, want, string(got))
			}
		})
	}
}

// TestHPRowsRawJSON checks that JSON text is escaped as marshalling it as a raw message does, without the JSON
// library when it can be, by each jsonrs library.
func TestHPRowsRawJSON(t *testing.T) {
	inputs := []string{
		`{"a":"<b>&</b>"}`, `["x","y"]`, `{"a" : 1}`, "[\"\u2028\"]", "[\"\u2029\"]", "[\"\xff\"]", `{"a":"\"<\\"}`,
		`[1, 2]`, `{"é":"日本"}`,
	}
	for _, lib := range []string{jsonrs.SonnetLib, jsonrs.StdLib, jsonrs.JsoniterLib} {
		t.Run(lib, func(t *testing.T) {
			defer func(d jsonrs.JSON) { jsonrs.Default = d }(jsonrs.Default)
			jsonrs.Default = jsonrs.NewWithLibrary(lib)
			r := newHPRows(nil, testUUIDTS)
			for _, in := range inputs {
				want, err := jsonrs.Marshal(json.RawMessage(in))
				require.NoError(t, err)
				require.Equal(t, string(want), string(r.appendRawJSON(nil, []byte(in))), in)
			}
			_, ok := appendHTMLEscaped(nil, []byte(`{"a":"<b>&</b>"}`), r.rawEscapesHTML)
			require.Equal(t, lib != jsonrs.JsoniterLib, ok, "escaped without the library if it escapes HTML")
		})
	}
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
		for _, step := range []string{"ensure_schema", "prepare_events", "channel", "marshal", "chunk", "append"} {
			s.tableStep(step).SendTiming(time.Millisecond)
		}
		for range chunks {
			s.apiTimer("append_rows")()
		}
	}
	for _, step := range []string{"read_events", "group_tables", "read_namespace", "prepare_tables", "send_discards", "send_rows", "total"} {
		s.uploadStep(step).SendTiming(time.Millisecond)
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
		wg.Go(func() { recordUploadStats(&s, tables, 3) }) // tables are sent in parallel
	}
	wg.Wait()
	s.pollStep("total").SendTiming(time.Millisecond)
	s.schemaCacheRefresh("cold").Increment()
	s.schemaCacheRefresh("cold").Increment()
	s.nullOffsetRecovery("lost").Increment()

	for name, want := range map[string]struct {
		tag, value string
		count      int
	}{
		"snowpipe_streaming_table_step_duration":  {tag: "step", value: "marshal", count: goroutines * tables},
		"snowpipe_streaming_api_response_time":    {tag: "api", value: "append_rows", count: goroutines * tables * 3},
		"snowpipe_streaming_upload_step_duration": {tag: "step", value: "total", count: goroutines},
		"snowpipe_streaming_poll_step_duration":   {tag: "step", value: "total", count: 1},
	} {
		m := store.Get(name, tags(want.tag, want.value))
		require.NotNil(t, m, name)
		require.Len(t, m.Durations(), want.count, name)
	}
	require.EqualValues(t, 2, store.Get("snowpipe_streaming_schema_cache_refresh", tags("trigger", "cold")).LastValue())
	require.EqualValues(t, 1, store.Get("snowpipe_streaming_null_offset_recovery", tags("branch", "lost")).LastValue())
	require.Len(t, s.byTag.byKey, 6+1+7+1+1+1, "one metric per name and tag value")
	require.Same(t, s.tableStep("marshal"), s.tableStep("marshal"), "a metric is created once")
	require.NotSame(t, s.tableStep("marshal"), s.uploadStep("marshal"), "metrics of other names don't collide")
}

// BenchmarkHPStats records the stats of an upload of 100 tables of 10 appends each: 1,607 per-call stats.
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
