package snowpipestreaming

import (
	"context"
	"database/sql"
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
	"testing/synctest"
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
	"github.com/rudderlabs/rudder-server/utils/misc"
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
			// gosnowflake reports any failed login as SQLSTATE 08004, including a throttled or failing login service.
			"failed login": {err: &gosnowflake.SnowflakeError{Number: gosnowflake.ErrFailedToAuth, SQLState: gosnowflake.SQLStateConnectionRejected}},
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
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withOneRowPerChunk()) // one row per chunk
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
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withOneRowPerChunk())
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
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withOneRowPerChunk()) // one row per chunk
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

	t.Run("after a restart, uncommitted rows are lost: the import fails, and only the jobs above the committed offset", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		conf := config.New()
		m := newTestManagerV2(t, api, wh, stats.NOP, conf, withOneRowPerChunk()) // one row per chunk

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

	t.Run("a table still missing right after it was recreated fails the batch for a retry", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		api.openErr = func(restapi.ChannelRef) error {
			return &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodeTableDoesNotExist}
		}
		file, jobIDs := writeBatch(t, track(1))
		out := upload(m, file, jobIDs)
		require.Equal(t, jobIDs, out.FailedJobIDs)
		require.Empty(t, out.AbortJobIDs)
		require.Equal(t, 2, api.opens, "opened once more after the table was recreated")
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

		now = now.Add(59 * time.Minute)
		file, jobIDs = writeBatch(t, track(3))
		upload(m, file, jobIDs)
		require.Empty(t, wh.addedColumns, "the cache is trusted for an hour")

		now = now.Add(2 * time.Minute)
		file, jobIDs = writeBatch(t, track(4))
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{4}, out.ImportingJobIDs)
		require.Equal(t, []string{"EVENT"}, wh.addedColumns)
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

	t.Run("discards offsets are the discards channel's own sequence, one per append, so Poll waits for the last", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil, withOneRowPerChunk()) // one row per append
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
		file, jobIDs = writeBatch(t, bad(50), bad(51), bad(52)) // e.g. a retry of jobs that failed earlier
		_, infos := importIDOf(t, upload(m, file, jobIDs))
		require.Equal(t, "52", infos[0].Offset, "table channels keep job IDs as offsets")
		require.Equal(t, "RUDDER_DISCARDS", infos[1].Table)
		require.Equal(t, "4", infos[1].Offset)
		require.Equal(t, 3, infos[1].Count)
		for i, a := range api.appendsOf("RUDDER_DISCARDS") {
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

	t.Run("an open refused for uncommitted data or an open in progress fails the batch for a retry", func(t *testing.T) {
		for _, err := range []*restapi.APIError{
			{StatusCode: http.StatusBadRequest, Code: "ERR_CHANNEL_HAS_UNCOMMITTED_DATA"},
			{StatusCode: http.StatusConflict, Code: restapi.CodeOpenChannelInProgress},
		} {
			t.Run(err.Code, func(t *testing.T) {
				api, wh := newFakeHP(), newFakeWarehouse()
				m := newTestManagerV2(t, api, wh, stats.NOP, nil)
				api.openErr = func(restapi.ChannelRef) error { return err }
				file, jobIDs := writeBatch(t, track(1))
				out := upload(m, file, jobIDs)
				require.Equal(t, jobIDs, out.FailedJobIDs)
				require.Empty(t, out.AbortJobIDs)
			})
		}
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
}

// An import aborted for rows Snowflake rejected stays aborted until its batch is settled and the next one uploaded,
// whatever happens to the manager or the channel in between.
func TestManagerV2RejectionsUntilTheBatchSettles(t *testing.T) {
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
}

// TestManagerV2Rejections checks which jobs of an import are aborted when Snowflake rejects rows of it.
func TestManagerV2Rejections(t *testing.T) {
	onePerChunk := withOneRowPerChunk() // one row per chunk, so each job ends its own append

	t.Run("the jobs up to the last append with rejected rows are aborted, the later ones succeed", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		rejectRows(api, "2")
		res := poll(m, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.ElementsMatch(t, []int64{1, 2}, st.Metadata.AbortedKeys)
		require.Equal(t, []int64{3}, st.Metadata.SucceededKeys, "appended after the last append with rejected rows")
		require.Empty(t, st.Metadata.FailedKeys, "nothing retried: that would duplicate the rows that landed")
	})

	t.Run("after a restart, rows rejected before it aren't told apart: the committed import succeeds", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		rejectRows(api, "3")

		restarted := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk)
		res := poll(restarted, importID)
		require.False(t, res.HasFailed)
		require.True(t, res.Complete)
	})

	t.Run("a partial commit aborts the committed jobs up to the rejected append: the rest of the committed ones succeed, the others fail", func(t *testing.T) {
		api := newFakeHP()
		now := time.Now()
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil, onePerChunk, withClock(func() time.Time { return now }))
		file, jobIDs := writeBatch(t, track(1), track(2), track(3), track(4))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commitTable("TRACKS", 2) // up to 2; the other appends are then lost
		api.mu.Lock()
		for _, ch := range api.channels {
			ch.pending = nil
		}
		api.mu.Unlock()
		rejectRows(api, "1")
		require.True(t, poll(m, importID).InProgress, "the rest of the import may still commit")

		// Past the stuck threshold, the import fails and its channel is reopened.
		now = now.Add(16 * time.Minute)
		res := poll(m, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.Equal(t, []int64{1}, st.Metadata.AbortedKeys)
		require.Equal(t, []int64{2}, st.Metadata.SucceededKeys)
		require.ElementsMatch(t, []int64{3, 4}, st.Metadata.FailedKeys)

		// A poll repeated on the reopened channel settles the import the same way.
		res = poll(m, importID)
		st = uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.Equal(t, []int64{1}, st.Metadata.AbortedKeys)
		require.Equal(t, []int64{2}, st.Metadata.SucceededKeys)
		require.ElementsMatch(t, []int64{3, 4}, st.Metadata.FailedKeys)
	})

	t.Run("a partial commit marks only the committed jobs succeeded", func(t *testing.T) {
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

	t.Run("the aborted, landed and failed jobs are counted when GetUploadStats reports them", func(t *testing.T) {
		api := newFakeHP()
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, api, newFakeWarehouse(), statsStore, nil, onePerChunk)
		file, jobIDs := writeBatch(t, track(1), track(2), track(3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commit()
		rejectRows(api, "2")
		res := poll(m, importID)
		uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.EqualValues(t, 2, statsStore.Get("snowpipe_streaming_aborted_on_rejection", hpTestTags(nil)).LastValue())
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
				m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, waiting(wait), withOneRowPerChunk())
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

	t.Run("rows that commit with an error while recovery waits are aborted, unless the process restarted", func(t *testing.T) {
		commitRejecting := func(f *fakeHP, n int) {
			if n < 2 {
				return // the poll's own read: nothing committed yet
			}
			for _, ch := range f.channels {
				if len(ch.pending) > 0 {
					f.commitN(ch, len(ch.pending))
					ch.rowErrors++
					ch.lastErrorOffset = *ch.offset
				}
			}
		}
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("restart %t", restart), func(t *testing.T) {
				api := newFakeHP()
				now := time.Now()
				clock := withClock(func() time.Time { return now })
				m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, waiting("5s"), clock)
				file, jobIDs := writeBatch(t, track(1), track(2))
				importID, _ := importIDOf(t, upload(m, file, jobIDs))
				if restart {
					m = newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, waiting("5s"), clock)
				} else {
					require.True(t, poll(m, importID).InProgress)
					now = now.Add(16 * time.Minute) // past the stuck threshold: the import fails, and recovery waits
					api.statusReads = 0
				}
				api.onStatus = commitRejecting
				res := poll(m, importID)
				if restart {
					// Without the channel's count from before the restart, the rejection isn't told apart: the jobs succeed.
					require.False(t, res.HasFailed)
					require.True(t, res.Complete)
					return
				}
				require.True(t, res.HasFailed)
				st := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
				require.ElementsMatch(t, jobIDs, st.Metadata.AbortedKeys, "the rejected row isn't reported as landed")
				require.Empty(t, st.Metadata.SucceededKeys)
			})
		}
	})

	t.Run("a poll interval of 0 doesn't spin on the channel's status", func(t *testing.T) {
		api := newFakeHP()
		conf := waiting("300ms")
		conf.Set("SnowpipeStreaming.HP.pendingCommitPollInterval", "0s")
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(1))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))

		restarted := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, conf)
		require.True(t, poll(restarted, importID).HasFailed)
		require.LessOrEqual(t, api.statusReads, 10, "one read for the poll, and a few while waiting")
	})

	t.Run("once recovery runs out of time, the imports left are still in progress", func(t *testing.T) {
		api := newFakeHP()
		conf := waiting("5s")
		conf.Set("SnowpipeStreaming.HP.recoveryTimeout", "50ms")
		conf.Set("SnowpipeStreaming.HP.pollConcurrency", 1) // one channel at a time, so the second waits its turn
		m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, conf)
		file, jobIDs := writeBatch(t, track(1), tableEvent("PAGES", 2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))

		// After a restart, neither table's rows are committed: recovery waits for the first table's until it runs out of
		// time, then reopens its channel, and leaves the other table for the next poll.
		restarted := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, conf)
		start := time.Now()
		res := poll(restarted, importID)
		require.Less(t, time.Since(start), 2*time.Second)
		require.True(t, res.InProgress)
		require.False(t, res.HasFailed)

		api.onStatus = func(f *fakeHP, _ int) { commitAll(f) }
		res = poll(restarted, importID)
		require.True(t, res.HasFailed)
		st := uploadStats(t, restarted, file, jobIDs, res.FailedJobParameters)
		require.Equal(t, []int64{1}, st.Metadata.FailedKeys, "its channel was reopened by the first poll: its rows are gone")
		require.Equal(t, []int64{2}, st.Metadata.SucceededKeys)
	})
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

func TestConcurrencyOfZero(t *testing.T) {
	conf := config.New()
	for _, key := range []string{"uploadConcurrency", "prepareConcurrency", "pollConcurrency"} {
		conf.Set("SnowpipeStreaming.HP."+key, 0)
	}
	m := newTestManagerV2(t, newFakeHP(), newFakeWarehouse(), stats.NOP, conf)
	file, jobIDs := writeBatch(t, tableEvent("TRACKS", 1), tableEvent("PAGES", 2))

	done := make(chan struct{})
	var out common.AsyncUploadOutput
	var res common.PollStatusResponse
	go func() {
		defer close(done)
		out = upload(m, file, jobIDs)
		importID, _ := importIDOf(t, out)
		res = poll(m, importID)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("an upload or poll with a concurrency of 0 never completes")
	}
	require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, "a concurrency of 0 is taken as 1")
	require.False(t, res.HasFailed)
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
		require.NotSame(t, before, after, "the channel reopened during the parallel step is recorded afterwards")
	})
}

func TestUploadSendsWholeTables(t *testing.T) {
	// Above the classic path's 24 MB per table and batch: HP sends it all, across as many appends as it needs.
	api := newFakeHP()
	m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil) // no line limit to raise: HP reads lines of any size
	var events []testEvent
	for jobID := int64(1); jobID <= 4; jobID++ {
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
		require.NotNil(t, m.state.channels[tableKey(table)], "channels opened in parallel are recorded")
	}
}

func TestUploadSendsAllDiscardsTogether(t *testing.T) {
	misfit := func(table string, jobID int64) testEvent {
		e := tableEvent(table, jobID)
		e.columns["COUNT"] = "string"
		e.data["COUNT"] = "many"
		return e
	}
	setup := func(t *testing.T, api *fakeHP) (common.AsyncUploadOutput, []int64) {
		t.Helper()
		wh := newFakeWarehouse()
		for _, table := range []string{"TRACKS", "PAGES"} {
			wh.tables[table] = maps.Clone(trackColumns)
			wh.tables[table]["COUNT"] = "int"
		}
		wh.tables["SCREENS"] = maps.Clone(trackColumns)
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, misfit("TRACKS", 1), misfit("PAGES", 2), tableEvent("SCREENS", 3))
		return upload(m, file, jobIDs), jobIDs
	}

	t.Run("every table's discards go in one send, before any rows", func(t *testing.T) {
		api := newFakeHP()
		out, jobIDs := setup(t, api)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
		discards := api.appendsOf("RUDDER_DISCARDS")
		require.Len(t, discards, 1, "one append for both tables' discards")
		require.True(t, strings.HasPrefix(api.order[0], "RUDDER_DISCARDS"), "discards are appended before any rows: %v", api.order)
		require.Len(t, discards[0].rows, 2)
		_, infos := importIDOf(t, out)
		require.Equal(t, "RUDDER_DISCARDS", infos[len(infos)-1].Table, "one discards import")
		require.Equal(t, 2, infos[len(infos)-1].Count)
	})

	for name, fail := range map[string]func(api *fakeHP){
		"discards that can't be appended": func(api *fakeHP) {
			api.appendErr = func(ref restapi.ChannelRef, _ int) error {
				return lo.Ternary(strings.HasPrefix(ref.Pipe, "RUDDER_DISCARDS"), errors.New("append refused"), nil)
			}
		},
		"a discards channel whose open would abort": func(api *fakeHP) {
			api.openErr = func(ref restapi.ChannelRef) error {
				if strings.HasPrefix(ref.Pipe, "RUDDER_DISCARDS") {
					return &restapi.APIError{StatusCode: http.StatusForbidden, Code: "ERR_ROLE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED"}
				}
				return nil
			}
		},
	} {
		t.Run(name+" fail only the tables with discards", func(t *testing.T) {
			api := newFakeHP()
			fail(api)
			out, _ := setup(t, api)
			require.Empty(t, out.AbortJobIDs)
			require.ElementsMatch(t, []int64{1, 2}, out.FailedJobIDs)
			require.Equal(t, []int64{3}, out.ImportingJobIDs, "SCREENS had no discards")
			require.Empty(t, api.appendsOf("TRACKS"), "no rows sent for tables whose discards failed")
		})
	}
}

// Upload: compression of a table's rows.

// SnowpipeStreaming.HP.compressionLevel picks the level chunks are compressed at; a value that names no level falls
// back to the default one, with a warning once per value.
func TestManagerV2_compressionLevel(t *testing.T) {
	conf := config.New()
	m := newTestManagerV2(t, newFakeHP(), newFakeWarehouse(), stats.NOP, conf)
	warnings := &warnCounter{Logger: logger.NOP}
	m.logger = warnings
	for _, tc := range []struct {
		value    string
		want     zstd.EncoderLevel
		warnings int32
	}{
		{value: "", want: restapi.DefaultCompressionLevel},
		{value: "best", want: zstd.SpeedBestCompression},
		{value: "ultra", want: restapi.DefaultCompressionLevel, warnings: 1},
		{value: "ultra", want: restapi.DefaultCompressionLevel, warnings: 1},
		{value: "turbo", want: restapi.DefaultCompressionLevel, warnings: 2},
	} {
		conf.Set("SnowpipeStreaming.HP.compressionLevel", tc.value)
		require.Equal(t, tc.want, m.compressionLevel(), tc.value)
		require.EqualValues(t, tc.warnings, warnings.n.Load(), "an invalid level is warned about once per value")
	}
}

// testHPEvents returns events of the table of the given columns, with the given data, as reading their batch file
// returns them. Job IDs start at firstJobID and increase by one.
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
		events[i] = e
	}
	return events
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
		{name: "rows lost", committed: "4", appended: "", expected: "10", state: importFailed, failed: &failedJobIds{Start: 5, End: 10}},
		{name: "flushing", committed: "4", appended: "10", expected: "10", state: importInProgress},
		{name: "negative job ids", committed: "-5", appended: "", expected: "-2", state: importFailed, failed: &failedJobIds{Start: -4, End: -2}},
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

func TestRejectedRange(t *testing.T) {
	info := func() *importInfo { return &importInfo{Table: "TRACKS", Offset: "300", Count: 60} }
	for _, tc := range []struct {
		name     string
		info     *importInfo
		rej      rejection
		rejected bool
		aborted  *failedJobIds
	}{
		{name: "nothing rejected", info: info(), rej: rejection{}, rejected: false},
		{name: "rejected after the import", info: info(), rej: rejection{rows: 1, lastOffset: "500"}, rejected: false},
		{name: "rejected in the last append: every job", info: info(), rej: rejection{rows: 1, lastOffset: "300"}, rejected: true},
		{name: "rejected in an earlier append: the jobs up to it", info: info(), rej: rejection{rows: 5, lastOffset: "200"}, rejected: true, aborted: &failedJobIds{Start: fromFirstJob, End: 200}},
		{name: "rejected before the import's first job: none of its jobs", info: info(), rej: rejection{rows: 1, lastOffset: "-5"}, rejected: true, aborted: &failedJobIds{Start: fromFirstJob, End: -5}},
		{name: "unparsable offset", info: info(), rej: rejection{rows: 1, lastOffset: "x"}, rejected: false},
		{name: "discards are never aborted", info: &importInfo{Table: discardsTable(), Offset: "3"}, rej: rejection{rows: 1, lastOffset: "2"}, rejected: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rejected, aborted := rejectedRange(tc.rej, tc.info)
			require.Equal(t, tc.rejected, rejected)
			require.Equal(t, tc.aborted, aborted)
		})
	}
}

func TestCommittedRejectedRange(t *testing.T) {
	// Jobs up to 300; those from 201 were lost.
	info := &importInfo{Table: "TRACKS", Offset: "300", Count: 60}
	lost := &failedJobIds{Start: 201, End: 300}
	for _, tc := range []struct {
		name     string
		rej      rejection
		rejected bool
		aborted  *failedJobIds
	}{
		{name: "nothing rejected", rej: rejection{}},
		{name: "rows up to a committed append", rej: rejection{rows: 3, lastOffset: "150"}, rejected: true, aborted: &failedJobIds{Start: fromFirstJob, End: 150}},
		{name: "one row in a lost append", rej: rejection{rows: 1, lastOffset: "300"}},
		{name: "rows up to a lost append: the committed ones may hold some", rej: rejection{rows: 2, lastOffset: "300"}, rejected: true, aborted: &failedJobIds{Start: fromFirstJob, End: 200}},
		{name: "rows after the import", rej: rejection{rows: 2, lastOffset: "400"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rejected, aborted := committedRejectedRange(tc.rej, info, lost)
			require.Equal(t, tc.rejected, rejected)
			require.Equal(t, tc.aborted, aborted)
		})
	}
	rejected, _ := committedRejectedRange(rejection{rows: 1, lastOffset: "100"}, info, nil)
	require.False(t, rejected, "nothing committed")
}

// reopenRecordingAPI wraps fakeHP to hold each channel open until limit of them are in flight at once, or until a
// timeout: opened one at a time, each open would wait for the timeout.
type reopenRecordingAPI struct {
	*fakeHP
	limit int

	mu          sync.Mutex
	inFlight    int
	maxInFlight int
	full        chan struct{} // closed once limit opens are in flight
	isFull      bool
}

func newReopenRecordingAPI(api *fakeHP, limit int) *reopenRecordingAPI {
	return &reopenRecordingAPI{fakeHP: api, limit: limit, full: make(chan struct{})}
}

func (a *reopenRecordingAPI) OpenChannel(ctx context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	a.mu.Lock()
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
	case <-time.After(5 * time.Second):
	}
	return a.fakeHP.OpenChannel(ctx, ref)
}

// After a restart with nothing committed, every import fails and its channel is reopened, once, up to pollConcurrency
// at a time. Of the six tables, T0-T1 can't be reopened, T2-T3 commit just before their reopen, and T4-T5 have nothing
// committed.
func TestManagerV2_recoverFailedImports(t *testing.T) {
	const concurrency = 4
	api, wh := newFakeHP(), newFakeWarehouse()
	conf := config.New()
	conf.Set("SnowpipeStreaming.HP.pollConcurrency", concurrency)
	var events []testEvent
	for i := range 6 {
		events = append(events, tableEvent(fmt.Sprintf("T%d", i), int64(i+1)))
	}
	file, jobIDs := writeBatch(t, events...)
	importID, _ := importIDOf(t, upload(newTestManagerV2(t, api, wh, stats.NOP, conf), file, jobIDs))

	opens := map[string]int{} // by pipe; openErr runs under the fake's lock
	group := func(ref restapi.ChannelRef) int { return int(ref.Pipe[1]-'0') / 2 }
	api.openErr = func(ref restapi.ChannelRef) error {
		opens[ref.Pipe]++
		switch group(ref) {
		case 0:
			return errors.New("connection reset")
		case 1:
			ch := api.channels[api.key(ref)]
			api.commitN(ch, len(ch.pending))
		}
		return nil
	}
	rec := newReopenRecordingAPI(api, concurrency)
	restarted := newTestManagerV2(t, rec, wh, stats.NOP, conf)
	require.True(t, poll(restarted, importID).InProgress, "the imports of the channels that couldn't be reopened may still commit")
	require.Equal(t, concurrency, rec.maxInFlight, "up to pollConcurrency reopens at a time")
	kept := lo.Map(lo.Keys(restarted.state.channels), func(key channelKey, _ int) string { return key.table })
	require.ElementsMatch(t, []string{"T2", "T3", "T4", "T5"}, kept, "channels reopened are kept; those that couldn't be are forgotten")

	// The next poll reopens the channels that couldn't be, and settles the batch.
	api.openErr = func(ref restapi.ChannelRef) error { opens[ref.Pipe]++; return nil }
	res := poll(restarted, importID)
	require.True(t, res.HasFailed)
	for pipe, n := range opens {
		require.Equal(t, lo.Ternary(pipe < "T2", 2, 1), n, pipe)
	}
	var polled []*importInfo
	require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &polled))
	failed := lo.Filter(polled, func(info *importInfo, _ int) bool { return info.Failed })
	require.ElementsMatch(t, []string{"T0", "T1", "T4", "T5"}, lo.Map(failed, func(info *importInfo, _ int) string { return info.Table }),
		"imports committed before their reopen succeed")
	for _, info := range failed {
		require.Nil(t, info.FailedJobIds, "%s: nothing of it committed", info.Table)
	}
}

// TestManagerV2_Poll_unreadableStatuses checks that imports whose rows may still commit, as their channels can't be
// reopened to discard them, fail only once the stuck threshold passed twice: otherwise the retried jobs could be
// committed twice.
func TestManagerV2_Poll_unreadableStatuses(t *testing.T) {
	failsOnceTwiceStuck := func(t *testing.T, m *ManagerV2, importID string, now *time.Time) common.PollStatusResponse {
		t.Helper()
		require.True(t, poll(m, importID).InProgress, "its rows may still commit")
		*now = now.Add(16 * time.Minute)
		require.True(t, poll(m, importID).InProgress, "past the stuck threshold, still waiting")
		*now = now.Add(15 * time.Minute)
		res := poll(m, importID)
		require.False(t, res.InProgress, "past twice the stuck threshold")
		require.True(t, res.HasFailed)
		require.Empty(t, m.state.polled, "the batch settled")
		var polled []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &polled))
		require.Len(t, polled, 1)
		return res
	}

	t.Run("with no client at all after a restart", func(t *testing.T) {
		api, wh := newFakeHP(), newFakeWarehouse()
		file, jobIDs := writeBatch(t, track(1))
		importID, _ := importIDOf(t, upload(newTestManagerV2(t, api, wh, stats.NOP, nil), file, jobIDs))
		now := time.Now()
		failingClient := withAPIFactory(func(hpCredentials) (hpAPI, error) { return nil, errors.New("invalid key") })
		restarted := newTestManagerV2(t, api, wh, stats.NOP, nil, failingClient, withClock(func() time.Time { return now }))
		res := failsOnceTwiceStuck(t, restarted, importID, &now)
		require.Contains(t, res.FailedJobParameters, "creating snowflake client")
		require.Equal(t, 1, api.opens, "there is no client to reopen with")
	})

	for _, status := range []int{http.StatusBadRequest, http.StatusForbidden, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprintf("with a channel whose reopen fails with status %d", status), func(t *testing.T) {
			api, wh := newFakeHP(), newFakeWarehouse()
			now := time.Now()
			m := newTestManagerV2(t, api, wh, stats.NOP, nil, withClock(func() time.Time { return now }))
			file, jobIDs := writeBatch(t, track(1))
			importID, _ := importIDOf(t, upload(m, file, jobIDs))
			// The rows are lost (e.g. the table was replaced), and the channel can't be reopened.
			for _, ch := range api.channels {
				ch.pending = nil
			}
			m.state.channels[tableKey("TRACKS")].appendedOffset = ""
			api.openErr = func(restapi.ChannelRef) error {
				return &restapi.APIError{StatusCode: status, Code: "390144", Message: "JWT token is invalid: 'secret'"}
			}
			res := failsOnceTwiceStuck(t, m, importID, &now)
			require.Contains(t, res.FailedJobParameters, fmt.Sprintf("snowflake responded with status %d", status))
			require.NotContains(t, res.FailedJobParameters, "secret", "identifiers only")
		})
	}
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

	t.Run("a cold pod reads the whole namespace once, and again only once the TTL expires", func(t *testing.T) {
		wh := existing()
		now := time.Now()
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil, withClock(func() time.Time { return now }))
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)

		now = now.Add(50 * time.Minute)
		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 1, wh.namespaceReads)

		now = now.Add(20 * time.Minute)
		file, jobIDs = batch(t, 20)
		upload(m, file, jobIDs)
		require.Equal(t, 2, wh.namespaceReads)
		require.Zero(t, wh.columnReads, "every table came from the namespace read")
	})

	for _, tc := range []struct {
		name        string
		setup       func(wh *fakeWarehouse)
		columnReads int
	}{
		{name: "SHOW COLUMNS at its row limit", setup: func(wh *fakeWarehouse) { wh.truncateNamespace = true }, columnReads: 4}, // and the discards table
		{name: "a namespace that can't be read", setup: func(wh *fakeWarehouse) { wh.namespaceErr = errors.New("connection reset") }, columnReads: 3},
	} {
		t.Run(tc.name+" is replaced by reading the batch's tables, cached until the TTL", func(t *testing.T) {
			wh := existing()
			tc.setup(wh)
			m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil)
			file, jobIDs := batch(t, 1)
			require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
			require.Equal(t, tc.columnReads, wh.columnReads, "each table once")

			file, jobIDs = batch(t, 10)
			upload(m, file, jobIDs)
			require.Equal(t, tc.columnReads, wh.columnReads)
			require.Equal(t, 1, wh.namespaceReads)
		})
	}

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
		{name: "role doesn't exist", err: &gosnowflake.SnowflakeError{Number: gosnowflake.ErrRoleNotExist}, permanent: true},
		{name: "object doesn't exist or isn't authorized", err: &gosnowflake.SnowflakeError{Number: gosnowflake.ErrObjectNotExistOrAuthorized}, permanent: true},
		{name: "failed login", err: &gosnowflake.SnowflakeError{Number: gosnowflake.ErrFailedToAuth, SQLState: gosnowflake.SQLStateConnectionRejected}},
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
	require.False(t, isChannelOpenRefused(apiErr(http.StatusNotFound, restapi.CodeSchemaDoesNotExist)), "may not be visible yet right after it was created")
	require.False(t, isChannelOpenRefused(apiErr(http.StatusConflict, restapi.CodeOpenChannelInProgress)))
	require.False(t, isChannelOpenRefused(apiErr(http.StatusBadRequest, "ERR_CHANNEL_HAS_UNCOMMITTED_DATA")))
	require.False(t, isChannelOpenRefused(apiErr(http.StatusBadRequest, "ERR_SOMETHING")), "other 400s are retried")
	require.False(t, isChannelOpenRefused(apiErr(http.StatusServiceUnavailable, "")))
	require.False(t, isChannelOpenRefused(errors.New("connection reset")))
}

func TestIsConnectionRejected(t *testing.T) {
	rejected := map[string]error{
		"role doesn't exist":    &gosnowflake.SnowflakeError{Number: gosnowflake.ErrRoleNotExist, SQLState: gosnowflake.SQLStateConnectionRejected},
		"database or warehouse": &gosnowflake.SnowflakeError{Number: gosnowflake.ErrObjectNotExistOrAuthorized},
		"login refused":         &gosnowflake.SnowflakeError{Number: gosnowflake.ErrCodeFailedToConnect, SQLState: gosnowflake.SQLStateConnectionRejected},
		// Authentication failures: Snowflake answers the login with HTTP 200 and success false.
		"bad key": &gosnowflake.SnowflakeError{Number: 390144, SQLState: gosnowflake.SQLStateConnectionRejected},
	}
	for name, err := range rejected {
		require.True(t, isConnectionRejected(fmt.Errorf("SF: snowflake alter session error : (%w)", err)), name)
	}
	// gosnowflake sets 08004 on every failed login, e.g. HTTP 429 or 500: the SQL state alone isn't a refusal.
	require.False(t, isConnectionRejected(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrFailedToAuth, SQLState: gosnowflake.SQLStateConnectionRejected}), "a login failed on HTTP 429 or 500 is retried")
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
	t.Run("a missing file or a line the classic path can't read either fails the batch", func(t *testing.T) {
		_, err := m.readBatch(filepath.Join(t.TempDir(), "none"), 0)
		require.Error(t, err)
		for _, content := range []string{
			`{"message":` + "\n",
			hpLine("T", "", `{}`, 1) + "\n\n" + hpLine("T", "", `{}`, 2) + "\n", // an empty line
			hpLine("T", "", `[1]`, 1) + "\n",
			hpLine("T", `{"A":1}`, `{}`, 1) + "\n",
			`{"metadata":{"job_id":1.5}}` + "\n",
		} {
			_, err := read(t, content)
			require.Error(t, err, content)
		}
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
		{name: "invalid JSON stays a string", in: `{"a":`, ok: false},
		{name: "trailing data stays a string", in: `{"a":1} x`, ok: false},
		{name: "scalar string stays a string", in: `"x"`, ok: false},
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
