package snowpipestreaming

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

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
	"github.com/rudderlabs/rudder-server/utils/timeutil"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	"github.com/rudderlabs/rudder-server/warehouse/slave"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// A stale continuation token gets 200 but its rows are dropped, so tests catch a stale token however Snowflake answers it.
type fakeHP struct {
	mu                   sync.Mutex
	channels             map[string]*fakeHPChannel // by pipe + "/" + channel
	opened               []restapi.ChannelRef      // every open, failed or not
	openErr              func(ref restapi.ChannelRef) error
	openStatus           func(ref restapi.ChannelRef) string       // the channel status code an open answers with; SUCCESS if empty
	appendErr            func(ref restapi.ChannelRef, n int) error // n counts appends, from 1
	appends              int
	statusErr            error
	onStatus             func(f *fakeHP, n int) // runs before each status read is answered, n counting reads from 1
	statusReads          int
	statusCalls          []statusCall
	dropped              int              // appends made with a stale token
	order                []string         // pipes of the accepted appends, in order
	authErr              error            // of Authenticate, which the pre-flight calls first
	appendGate, openGate *concurrencyGate // if set, gate the appends and the opens
}

type statusCall struct {
	pipe     string
	channels []string
}

type fakeHPChannel struct {
	seq, rowSeq     int
	pending         []fakeAppend // accepted, not committed
	committed       []fakeAppend
	offset          *string
	rowErrors       int64
	lastErrorOffset string
}

type fakeAppend struct {
	start, end string
	rows       []map[string]any
}

func newFakeHP() *fakeHP { return &fakeHP{channels: map[string]*fakeHPChannel{}} }

func (f *fakeHP) key(ref restapi.ChannelRef) string { return ref.Pipe + "/" + ref.Channel }

func (f *fakeHP) token(ch *fakeHPChannel) string { return fmt.Sprintf("%d_%d", ch.seq, ch.rowSeq) }

func (f *fakeHP) status(ch *fakeHPChannel) restapi.ChannelStatus {
	return restapi.ChannelStatus{
		ChannelStatusCode:         restapi.ChannelStatusSuccess,
		LastCommittedOffsetToken:  ch.offset,
		RowsErrorCount:            ch.rowErrors,
		LastErrorOffsetUpperBound: lo.EmptyableToPtr(ch.lastErrorOffset),
	}
}

func (f *fakeHP) Authenticate(context.Context) error { return f.authErr }

func (f *fakeHP) OpenChannel(_ context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	if f.openGate != nil {
		defer f.openGate.enter()()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opened = append(f.opened, ref)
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
	status := f.status(ch)
	if f.openStatus != nil {
		status.ChannelStatusCode = lo.CoalesceOrEmpty(f.openStatus(ref), status.ChannelStatusCode)
	}
	return &restapi.OpenChannelResponse{NextContinuationToken: f.token(ch), ChannelStatus: status}, nil
}

func (f *fakeHP) AppendRows(_ context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	if f.appendGate != nil {
		defer f.appendGate.enter()()
	}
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
	rows, err := decodeNDJSON(req.Body)
	if err != nil {
		return nil, err
	}
	ch.pending = append(ch.pending, fakeAppend{start: req.StartOffsetToken, end: req.EndOffsetToken, rows: rows})
	ch.rowSeq++
	f.order = append(f.order, ref.Pipe)
	return &restapi.AppendRowsResponse{NextContinuationToken: f.token(ch)}, nil
}

func (f *fakeHP) BulkChannelStatus(_ context.Context, pipe restapi.PipeRef, names []string) (map[string]restapi.ChannelStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusCalls = append(f.statusCalls, statusCall{pipe: pipe.Pipe, channels: slices.Clone(names)})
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
			out[name] = f.status(ch)
		}
	}
	return out, nil
}

func (f *fakeHP) commit() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commitAll()
}

func (f *fakeHP) commitAll() {
	for _, ch := range f.channels {
		f.commitN(ch, len(ch.pending))
	}
}

func (f *fakeHP) commitN(ch *fakeHPChannel, n int) {
	for _, a := range ch.pending[:n] {
		ch.offset = &a.end
	}
	ch.committed = append(ch.committed, ch.pending[:n]...)
	ch.pending = ch.pending[n:]
}

func (f *fakeHP) loseUncommitted() {
	for _, ch := range f.channels {
		ch.pending = nil
	}
}

func (f *fakeHP) committedTracks() []map[string]any {
	var rows []map[string]any
	for k, ch := range f.channels {
		if strings.HasPrefix(k, "TRACKS-STREAMING/") {
			for _, a := range ch.committed {
				rows = append(rows, a.rows...)
			}
		}
	}
	return rows
}

// laneChannel is the name of the pod's channel for lane k of a table. Lane 0 is a table's only one unless
// SnowpipeStreaming.HP.channelsPerTable is above 1.
func laneChannel(k int) string {
	if k == 0 {
		return "dest-1-rudder-0"
	}
	return "dest-1-rudder-0-" + strconv.Itoa(k)
}

func laneKey(table string, k int) string { return table + "-STREAMING/" + laneChannel(k) }

func (f *fakeHP) lane(table string, k int) *fakeHPChannel { return f.channels[laneKey(table, k)] }

func (f *fakeHP) laneAppends(table string, k int) []fakeAppend {
	if ch := f.lane(table, k); ch != nil {
		return slices.Concat(ch.committed, ch.pending)
	}
	return nil
}

// Commits the first n pending appends of lane k of TRACKS, every one if n is negative.
func (f *fakeHP) commitLane(k, n int) {
	ch := f.lane("TRACKS", k)
	f.commitN(ch, lo.Ternary(n < 0, len(ch.pending), n))
}

// One more rejected row on lane k of TRACKS, in the append ending at offset.
func (f *fakeHP) rejectLane(k int, offset string) {
	ch := f.lane("TRACKS", k)
	ch.rowErrors++
	ch.lastErrorOffset = offset
}

func (f *fakeHP) refuseAppendsTo(table string) {
	f.appendErr = func(ref restapi.ChannelRef, _ int) error {
		return lo.Ternary(strings.HasPrefix(ref.Pipe, table+"-"), errors.New("append refused"), nil)
	}
}

func failingAppend(n int, err error) func(restapi.ChannelRef, int) error {
	return func(_ restapi.ChannelRef, i int) error { return lo.Ternary(i == n, err, nil) }
}

func rowIDs(appends []fakeAppend) []any {
	var ids []any
	for _, a := range appends {
		for _, row := range a.rows {
			ids = append(ids, row["ID"])
		}
	}
	return ids
}

func decodeNDJSON(body []byte) ([]map[string]any, error) {
	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	raw, err := dec.DecodeAll(body, nil)
	if err != nil {
		return nil, err
	}
	var rows []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		var row map[string]any
		if err := jsonrs.Unmarshal([]byte(line), &row); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

type fakeWarehouse struct {
	mu                sync.Mutex // tables are prepared in parallel
	tables            map[string]whutils.ModelTableSchema
	columnReads       int
	namespaceReads    int
	truncateNamespace bool
	namespaceErr      error
	addedColumns      []string
	loseColumns       bool // AddColumns succeeds without adding anything
	addColumnsErr     error
	schemaMissing     bool // CreateTable fails as Snowflake does until CreateSchema runs
	schemasCreated    int
	// createSchemaErr and createTableErr fail CREATE SCHEMA and CREATE TABLE; createGate, if set, gates the latter.
	createSchemaErr, createTableErr error
	createGate                      *concurrencyGate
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
	tables := make(map[string]whutils.ModelTableSchema, len(w.tables))
	for name, schema := range w.tables {
		tables[name] = maps.Clone(schema)
	}
	return tables, false, nil
}

func (w *fakeWarehouse) CreateSchema(context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.createSchemaErr != nil {
		return w.createSchemaErr
	}
	w.schemaMissing = false
	w.schemasCreated++
	return nil
}

func (w *fakeWarehouse) CreateTable(_ context.Context, table string, schema whutils.ModelTableSchema) error {
	if w.createGate != nil {
		defer w.createGate.enter()()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.createTableErr != nil:
		return w.createTableErr
	case w.schemaMissing:
		return &gosnowflake.SnowflakeError{Number: sqlCodeObjectDoesNotExist}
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

var testHPDestination = &backendconfig.DestinationT{
	ID:                    "dest-1",
	WorkspaceID:           "ws-1",
	DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "SNOWPIPE_STREAMING"},
	Config: map[string]any{
		"account":    "xy12345",
		"user":       "loader",
		"role":       "LOADER",
		"database":   "DB",
		"namespace":  "rudder",
		"privateKey": "unused by the fake",
	},
}

// A nil api keeps the real REST client; opts override these defaults.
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
	}
	if api != nil {
		defaults = append(defaults, withAPIFactory(func(hpCredentials) (hpAPI, error) { return api, nil }))
	}
	return NewV2(conf, statsFactory, testHPDestination, base, append(defaults, opts...)...)
}

type hpTest struct {
	t     *testing.T
	api   *fakeHP
	wh    *fakeWarehouse
	stats *memstats.Store
	conf  *config.Config
	opts  []hpOpt
	skew  atomic.Int64 // added to the managers' clock
	m     *ManagerV2
}

func newHPTest(t *testing.T, conf *config.Config, opts ...hpOpt) *hpTest {
	t.Helper()
	statsStore, err := memstats.New()
	require.NoError(t, err)
	h := &hpTest{t: t, api: newFakeHP(), wh: newFakeWarehouse(), stats: statsStore, conf: cmp.Or(conf, config.New())}
	clock := withClock(func() time.Time { return timeutil.Now().Add(time.Duration(h.skew.Load())) })
	h.opts = append([]hpOpt{clock}, opts...)
	h.m = h.restart()
	return h
}

// restart simulates a new process: same fakes, no channel state.
func (h *hpTest) restart(opts ...hpOpt) *ManagerV2 {
	return newTestManagerV2(h.t, h.api, h.wh, h.stats, h.conf, slices.Concat(h.opts, opts)...)
}

func (h *hpTest) advance(d time.Duration) { h.skew.Add(int64(d)) }

func (h *hpTest) send(events ...testEvent) *sentBatch {
	h.t.Helper()
	b := &sentBatch{}
	b.file, b.jobIDs = writeBatch(h.t, events...)
	b.out = upload(h.m, b.file, b.jobIDs)
	if len(b.out.ImportingParameters) > 0 {
		b.importID, b.infos = importIDOf(h.t, b.out)
	}
	return b
}

func (h *hpTest) poll(b *sentBatch) common.PollStatusResponse { return poll(h.m, b.importID) }

func (h *hpTest) stat(name string, extra stats.Tags) float64 {
	return h.stats.Get(name, hpTestTags(extra)).LastValue()
}

type testEvent struct {
	table   string
	jobID   int64
	columns map[string]string
	data    map[string]any
}

func (e testEvent) with(column, typ string, value any) testEvent {
	e.columns, e.data = maps.Clone(e.columns), maps.Clone(e.data)
	e.columns[column], e.data[column] = typ, value
	return e
}

var trackColumns = map[string]string{"ID": "string", "EVENT": "string", "CONTEXT": "json", "TAGS": "string", "RECEIVED_AT": "datetime"}

func withAPIFactory(newAPI func(creds hpCredentials) (hpAPI, error)) hpOpt {
	return func(m *ManagerV2) { m.newAPI = newAPI }
}

func withWarehouseSession(newWarehouseSession func(destConf *destConfig) warehouseSession) hpOpt {
	return func(m *ManagerV2) { m.newWarehouseSession = newWarehouseSession }
}

func withClock(now func() time.Time) hpOpt {
	return func(m *ManagerV2) { m.now = now }
}

// withOneRowPerChunk sends each row in its own append, so a batch spans several chunks.
func withLaneChunkBytes(n int) hpOpt {
	return func(m *ManagerV2) { m.chunkRawBytes = func(float64) int { return n } }
}

func withOneRowPerChunk() hpOpt {
	return func(m *ManagerV2) {
		m.newChunker = func(level zstd.EncoderLevel, onChunk func(restapi.Chunk), onOversized func(int)) (rowChunker, error) {
			return &oneRowChunker{level: level, onChunk: onChunk, onOversized: onOversized}, nil
		}
	}
}

// oneRowChunker runs each row through its own [restapi.Stream], numbering the chunk by the row's position.
type oneRowChunker struct {
	level       zstd.EncoderLevel
	onChunk     func(restapi.Chunk)
	onOversized func(int)
	next        int
}

func (c *oneRowChunker) Add(row []byte) {
	n := c.next
	c.next++
	s, err := restapi.NewStream(c.level, func(ch restapi.Chunk) {
		ch.FirstRow, ch.LastRow = n, n
		c.onChunk(ch)
	}, func(int) { c.onOversized(n) })
	if err != nil {
		panic(err) // the level is valid: NewStream can't fail
	}
	s.Add(row)
	s.Flush()
}

func (*oneRowChunker) Flush() {}

func (*oneRowChunker) Ratio() float64 { return 0 }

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

func tracks(first, last int64) []testEvent {
	return lo.Map(jobIDRange(first, last), func(id int64, _ int) testEvent { return track(id) })
}

func trackIDs(jobIDs ...int64) []any {
	return lo.Map(jobIDs, func(id int64, _ int) any { return "id-" + strconv.FormatInt(id, 10) })
}

func tableEvent(table string, jobID int64) testEvent {
	e := track(jobID)
	e.table = table
	return e
}

func trackSchema(extra ...string) whutils.ModelTableSchema {
	schema := whutils.ModelTableSchema(maps.Clone(trackColumns))
	for i := 0; i+1 < len(extra); i += 2 {
		schema[extra[i]] = extra[i+1]
	}
	return schema
}

func jobIDRange(first, last int64) []int64 { return lo.RangeFrom(first, max(0, int(last-first+1))) }

func writeBatch(t testing.TB, events ...testEvent) (string, []int64) {
	t.Helper()
	return writeFile(t, batchLines(t, events...)), lo.Map(events, func(e testEvent, _ int) int64 { return e.jobID })
}

func batchLines(t testing.TB, events ...testEvent) string {
	t.Helper()
	var sb strings.Builder
	for _, e := range events {
		line, err := jsonrs.Marshal(map[string]any{
			"message":  map[string]any{"metadata": map[string]any{"table": e.table, "columns": e.columns}, "data": e.data},
			"metadata": map[string]any{"job_id": e.jobID},
		})
		require.NoError(t, err)
		sb.Write(line)
		sb.WriteByte('\n')
	}
	return sb.String()
}

func writeFile(t testing.TB, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "batch.txt")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func upload(m *ManagerV2, file string, jobIDs []int64) common.AsyncUploadOutput {
	return m.Upload(context.Background(), &common.AsyncUploadInput{
		ImportingJobIDs: jobIDs,
		FileName:        file,
		Destination:     testHPDestination,
	})
}

func importIDOf(t testing.TB, out common.AsyncUploadOutput) (string, []*importInfo) {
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

func uploadStats(t testing.TB, m asyncManager, file string, jobIDs []int64, failedParams string) common.GetUploadStatsResponse {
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

type sentBatch struct {
	file     string
	jobIDs   []int64
	out      common.AsyncUploadOutput
	importID string // empty if nothing is importing
	infos    []*importInfo
}

func (b *sentBatch) requireOutcome(t testing.TB, m asyncManager, res common.PollStatusResponse, succeeded, failed, aborted []int64) common.GetUploadStatsResponse {
	t.Helper()
	st := uploadStats(t, m, b.file, b.jobIDs, res.FailedJobParameters)
	require.ElementsMatch(t, succeeded, st.Metadata.SucceededKeys, "succeeded")
	require.ElementsMatch(t, failed, st.Metadata.FailedKeys, "failed")
	require.ElementsMatch(t, aborted, st.Metadata.AbortedKeys, "aborted")
	return st
}

func requireUpload(t testing.TB, out common.AsyncUploadOutput, importing, failed, aborted []int64) {
	t.Helper()
	require.ElementsMatch(t, importing, out.ImportingJobIDs, "importing: %s%s", out.FailedReason, out.AbortReason)
	require.ElementsMatch(t, failed, out.FailedJobIDs, "failed: %s", out.FailedReason)
	require.ElementsMatch(t, aborted, out.AbortJobIDs, "aborted: %s", out.AbortReason)
}

func requireCommitted(t testing.TB, res common.PollStatusResponse) {
	t.Helper()
	require.False(t, res.InProgress)
	require.True(t, res.Complete)
	require.False(t, res.HasFailed, "%s %s", res.Error, res.FailedJobParameters)
}

func polledImports(t testing.TB, res common.PollStatusResponse) []*importInfo {
	t.Helper()
	var infos []*importInfo
	require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &infos))
	return infos
}

func confWith(settings map[string]any) *config.Config {
	conf := config.New()
	for key, value := range settings {
		conf.Set(key, value)
	}
	return conf
}

func firstLane(table string) channelKey { return channelKey{table: table, channel: laneChannel(0)} }

func hpTestTags(extra stats.Tags) stats.Tags {
	return lo.Assign(stats.Tags{"module": "batch_router", "workspaceId": "ws-1", "destType": "SNOWPIPE_STREAMING", "destinationId": "dest-1", "version": "2"}, extra)
}

func TestManagerV2(t *testing.T) {
	missingTable := &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodeTableDoesNotExist}

	t.Run("upload creates the table, sends rows in job order with native JSON, and poll completes once committed", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := h.send(track(1003), track(1001), track(1002))
		requireUpload(t, b.out, b.jobIDs, nil, nil)
		require.Contains(t, h.wh.tables, "TRACKS")
		require.Equal(t, []*importInfo{{ChannelID: "dest-1-rudder-0", Offset: "1003", StartOffset: "1001", Table: "TRACKS", Count: 3, Version: versionHP}}, b.infos)

		appends := h.api.laneAppends("TRACKS", 0)
		require.Len(t, appends, 1)
		require.Equal(t, [2]string{"1001", "1003"}, [2]string{appends[0].start, appends[0].end})
		require.Equal(t, trackIDs(1001, 1002, 1003), rowIDs(appends))
		require.Equal(t, map[string]any{"ip": "1.2.3.4", "list": []any{float64(1), float64(2)}}, appends[0].rows[0]["CONTEXT"], "json columns are sent natively")
		require.Equal(t, `["a","b"]`, appends[0].rows[0]["TAGS"], "arrays in string columns are sent as JSON text")

		// Nothing committed yet on a fresh channel: in progress, not a failure.
		require.True(t, h.poll(b).InProgress)
		require.True(t, h.poll(b).InProgress)
		h.api.commit()
		requireCommitted(t, h.poll(b))
		require.EqualValues(t, 3, h.stat("snowpipe_streaming_jobs", stats.Tags{"status": "succeeded"}))
		require.Len(t, h.api.committedTracks(), 3)
	})

	t.Run("the next upload uses the latest continuation token and keeps the channel open", func(t *testing.T) {
		h := newHPTest(t, nil)
		for _, events := range [][]testEvent{{track(1), track(2)}, {track(3)}, {track(4), track(5)}} {
			b := h.send(events...)
			require.Len(t, b.out.ImportingJobIDs, len(events))
			h.api.commit()
			require.False(t, h.poll(b).HasFailed)
		}
		require.Len(t, h.api.opened, 1)
		require.Zero(t, h.api.dropped, "no append may use a stale continuation token")
		require.Len(t, h.api.committedTracks(), 5)
		require.Equal(t, 2, h.wh.columnReads, "the schema is read before and after creating the table, then cached")
	})

	t.Run("a new column is added before sending, without reopening the channel", func(t *testing.T) {
		h := newHPTest(t, nil)
		h.send(track(1))
		b := h.send(track(2).with("PLAN", "string", "pro"))
		require.Equal(t, []int64{2}, b.out.ImportingJobIDs)
		require.Equal(t, []string{"PLAN"}, h.wh.addedColumns)
		require.Len(t, h.api.opened, 1)
		appends := h.api.laneAppends("TRACKS", 0)
		require.Equal(t, "pro", appends[len(appends)-1].rows[0]["PLAN"])
	})

	t.Run("an upload whose rows can't all be sent fails them for a retry, or aborts them when a retry can't help", func(t *testing.T) {
		sqlErr := func(number int, state string) error {
			return &gosnowflake.SnowflakeError{Number: number, SQLState: state}
		}
		creating := func(err error) func(h *hpTest) { return func(h *hpTest) { h.wh.createTableErr = err } }
		opening := func(err error) func(h *hpTest) {
			return func(h *hpTest) { h.api.openErr = func(restapi.ChannelRef) error { return err } }
		}
		bigBuffer := func() *config.Config {
			return confWith(map[string]any{"SnowpipeStreaming.maxBufferCapacity": 32 * 1024 * 1024})
		}
		one := []int64{1}
		for _, tc := range []struct {
			name                       string
			conf                       *config.Config
			opts                       []hpOpt
			setup                      func(h *hpTest)
			events                     []testEvent // track(1) if none
			importing, failed, aborted []int64
			check                      func(t *testing.T, h *hpTest, b *sentBatch)
		}{
			{
				name: "a column still missing after adding it stops the batch: nothing is sent", events: tracks(1, 2), failed: []int64{1, 2},
				setup: func(h *hpTest) {
					h.wh.tables["TRACKS"] = whutils.ModelTableSchema{"ID": "string"}
					h.wh.loseColumns = true
				},
			},
			{name: "creating the table times out", setup: creating(context.DeadlineExceeded), failed: one},
			{name: "creating the table: connection reset", setup: creating(errors.New("read tcp: connection reset by peer")), failed: one},
			{name: "creating the table: missing privilege", setup: creating(sqlErr(3001, "42501")), aborted: one},
			{name: "creating the table: invalid type", setup: creating(sqlErr(2040, "0A000")), aborted: one},
			// A failed login may be throttling.
			{name: "creating the table: failed login", setup: creating(sqlErr(gosnowflake.ErrFailedToAuth, gosnowflake.SQLStateConnectionRejected)), failed: one},
			{name: "creating the schema: transient error", failed: one, setup: func(h *hpTest) {
				h.wh.schemaMissing = true
				h.wh.createSchemaErr = errors.New("i/o timeout")
			}},
			{name: "adding columns: permanent error", aborted: one, setup: func(h *hpTest) {
				h.wh.tables["TRACKS"] = whutils.ModelTableSchema{"ID": "string"}
				h.wh.addColumnsErr = sqlErr(3001, "42501")
			}},
			// Refused role or credentials abort, as on the classic path.
			{name: "opening the channel: role refused", setup: opening(&restapi.APIError{StatusCode: http.StatusForbidden, Code: "ERR_ROLE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED"}), aborted: one},
			{name: "opening the channel: credentials refused", setup: opening(&restapi.APIError{StatusCode: http.StatusUnauthorized}), aborted: one},
			{name: "opening the channel: transient error", setup: opening(&restapi.APIError{StatusCode: http.StatusServiceUnavailable}), failed: one},
			{name: "opening the channel: a 400 isn't taken for refused credentials", setup: opening(&restapi.APIError{StatusCode: http.StatusBadRequest}), failed: one},
			{
				name: "a table still missing right after it was recreated fails the batch for a retry", setup: opening(missingTable), failed: one,
				check: func(t *testing.T, h *hpTest, _ *sentBatch) {
					require.Len(t, h.api.opened, 2, "opened once more after the table was recreated")
				},
			},
			{
				name: "an invalid private key aborts the batch", aborted: one,
				setup: func(h *hpTest) { h.m = newTestManagerV2(h.t, nil, newFakeWarehouse(), stats.NOP, nil) }, // the real REST client
				check: func(t *testing.T, _ *hpTest, b *sentBatch) {
					require.Contains(t, b.out.AbortReason, "creating snowflake client")
				},
			},
			{
				name: "a refused key is parsed once, not again for every batch", aborted: one,
				setup: func(h *hpTest) {
					var built int
					h.m = h.restart(withAPIFactory(func(hpCredentials) (hpAPI, error) { built++; return nil, errors.New("invalid key") }))
					h.send(track(0))
					h.t.Cleanup(func() { require.Equal(h.t, 1, built) })
				},
			},
			{
				name: "discards too large to send don't create an import for the discards channel", conf: bigBuffer(), importing: one,
				setup:  func(h *hpTest) { h.wh.tables["TRACKS"] = trackSchema("COUNT", "int") },
				events: []testEvent{track(1).with("COUNT", "string", rand.String(7*1024*1024))}, // discarded, but too large to record
				check: func(t *testing.T, h *hpTest, b *sentBatch) {
					require.Len(t, b.infos, 1, "no import for discards that were never sent")
					require.Equal(t, "TRACKS", b.infos[0].Table)
					require.Empty(t, h.api.laneAppends("RUDDER_DISCARDS", 0))
				},
			},
			{
				name: "a failed append keeps the chunks committed before it importing", opts: []hpOpt{withOneRowPerChunk()},
				events: tracks(1, 3), importing: []int64{1}, failed: []int64{2, 3},
				setup: func(h *hpTest) {
					h.api.appendErr = func(_ restapi.ChannelRef, n int) error {
						if n != 2 {
							return nil
						}
						h.api.commitAll() // chunk 1 commits while chunk 2 fails
						return &restapi.APIError{StatusCode: http.StatusServiceUnavailable}
					}
				},
				check: func(t *testing.T, h *hpTest, b *sentBatch) {
					require.Equal(t, "1", b.infos[0].Offset)
					require.False(t, h.poll(b).HasFailed, "already committed")
				},
			},
			{
				name: "an append whose response was lost but which landed is not failed", events: tracks(1, 2), importing: []int64{1, 2},
				setup: func(h *hpTest) {
					h.api.appendErr = func(ref restapi.ChannelRef, _ int) error {
						ch := h.api.channels[h.api.key(ref)]
						ch.offset = new("2") // the rows land and commit, but the client never hears back
						ch.rowSeq++
						h.api.appendErr = nil
						return &restapi.APIError{StatusCode: http.StatusGatewayTimeout}
					}
				},
			},
			{
				name: "a row too large for a request is aborted alone", conf: bigBuffer(), importing: []int64{1, 3}, aborted: []int64{2},
				events: []testEvent{track(1), track(2).with("EVENT", "string", rand.String(7*1024*1024)), track(3)}, // ~5.3 MiB compressed
				check:  func(t *testing.T, _ *hpTest, b *sentBatch) { require.Equal(t, "3", b.infos[0].Offset) },
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newHPTest(t, tc.conf, tc.opts...)
				if tc.setup != nil {
					tc.setup(h)
				}
				b := h.send(lo.Ternary(len(tc.events) > 0, tc.events, []testEvent{track(1)})...)
				requireUpload(t, b.out, tc.importing, tc.failed, tc.aborted)
				if len(tc.importing) == 0 {
					require.Zero(t, h.api.appends, "nothing is sent")
				}
				if tc.check != nil {
					tc.check(t, h, b)
				}
			})
		}
	})

	// The table is dropped externally while its schema is cached and its channel broken.
	for _, tc := range []struct {
		name      string
		reopen    func(h *hpTest)
		recreated bool
	}{
		{name: "a missing table on channel open, reported by an HTTP error, is recreated", recreated: true, reopen: func(h *hpTest) {
			h.api.openErr = func(restapi.ChannelRef) error { h.api.openErr = nil; return missingTable }
		}},
		{name: "a missing table on channel open, reported by the table's channel status code, is recreated", recreated: true, reopen: func(h *hpTest) {
			h.api.openStatus = func(restapi.ChannelRef) string { h.api.openStatus = nil; return restapi.CodeTableDoesNotExist }
		}},
		{name: "a channel opened with another status code fails the jobs without recreating the table", reopen: func(h *hpTest) {
			h.api.openStatus = func(restapi.ChannelRef) string { return "ERR_CHANNEL_MUST_BE_REOPENED" }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHPTest(t, nil)
			h.send(track(1))
			delete(h.wh.tables, "TRACKS")
			h.m.state.channels[firstLane("TRACKS")].isBroken = true
			tc.reopen(h)
			b := h.send(track(2))
			if tc.recreated {
				require.Equal(t, []int64{2}, b.out.ImportingJobIDs)
				require.Contains(t, h.wh.tables, "TRACKS")
			} else {
				require.Equal(t, []int64{2}, b.out.FailedJobIDs)
				require.NotContains(t, h.wh.tables, "TRACKS")
			}
		})
	}

	t.Run("values that don't match the column type go to the discards table", func(t *testing.T) {
		h := newHPTest(t, nil)
		h.wh.tables["TRACKS"] = trackSchema("COUNT", "int")
		b := h.send(track(7).with("COUNT", "string", "not a number"))
		require.Equal(t, []int64{7}, b.out.ImportingJobIDs)
		require.Len(t, b.infos, 2)
		require.Equal(t, "RUDDER_DISCARDS", b.infos[1].Table)
		require.Equal(t, "1", b.infos[1].Offset, "discards use the discards channel's own offsets, not job IDs")
		discards := h.api.laneAppends("RUDDER_DISCARDS", 0)
		require.Len(t, discards, 1)
		require.Equal(t, "COUNT", discards[0].rows[0]["COLUMN_NAME"], "discard fields are provider-cased")
		require.Equal(t, "not a number", discards[0].rows[0]["COLUMN_VALUE"])
		require.Nil(t, h.api.laneAppends("TRACKS", 0)[0].rows[0]["COUNT"])

		h.api.commit()
		require.True(t, h.poll(b).Complete)
		require.EqualValues(t, 1, h.stat("snowpipe_streaming_jobs", stats.Tags{"status": "succeeded"}), "the discards import holds no job")
		require.EqualValues(t, 1, h.stat("snowpipe_streaming_discards", nil))
	})

	t.Run("discards offsets are the discards channel's own sequence, one per append, so Poll waits for the last", func(t *testing.T) {
		h := newHPTest(t, nil, withOneRowPerChunk())
		h.wh.tables["TRACKS"] = trackSchema("COUNT", "int")
		bad := func(jobID int64) testEvent { return track(jobID).with("COUNT", "string", "many") }
		h.send(bad(100))
		b := h.send(bad(50), bad(51), bad(52)) // e.g. a retry of jobs that failed earlier
		require.Equal(t, "52", b.infos[0].Offset, "table channels keep job IDs as offsets")
		require.Equal(t, "RUDDER_DISCARDS", b.infos[1].Table)
		require.Equal(t, "4", b.infos[1].Offset)
		require.Equal(t, 3, b.infos[1].Count)
		for i, a := range h.api.laneAppends("RUDDER_DISCARDS", 0) {
			require.Equal(t, strconv.Itoa(i+1), a.end, "each append has its own offset")
		}
	})

	t.Run("a failed append reopens the channel: chunks not committed by then fail, so none can land twice", func(t *testing.T) {
		h := newHPTest(t, nil, withOneRowPerChunk())
		h.api.appendErr = failingAppend(2, &restapi.APIError{StatusCode: http.StatusServiceUnavailable, Code: "ERR_X", RequestID: "req-1"})
		b := h.send(track(1), track(2), track(3))
		require.Empty(t, b.out.ImportingJobIDs, "chunk 1 wasn't committed, so the reopen discarded it")
		require.Equal(t, []int64{1, 2, 3}, b.out.FailedJobIDs)
		require.Contains(t, b.out.FailedReason, "snowflake responded with status 503, code ERR_X, request id req-1")
		require.NotContains(t, b.out.FailedReason, "jane@example.com", "identifiers only: Snowflake's message can quote customer data")
		require.Empty(t, b.out.ImportingParameters)
		require.Len(t, h.api.opened, 2)
		require.EqualValues(t, 1, h.stat("snowpipe_streaming_api_errors", stats.Tags{"api": "append_rows"}))
		require.Nil(t, h.stats.Get("snowpipe_streaming_api_errors", hpTestTags(stats.Tags{"api": "open_channel"})), "opening succeeded")

		h.api.appendErr = nil
		b = h.send(track(1), track(2), track(3))
		require.Equal(t, []int64{1, 2, 3}, b.out.ImportingJobIDs)
		require.Len(t, h.api.opened, 2, "the reopened channel is reused")
		require.Zero(t, h.api.dropped)
		h.api.commit()
		require.Len(t, h.api.committedTracks(), 3)
	})

	t.Run("a failed append whose channel can't be reopened keeps the chunks sent importing for poll", func(t *testing.T) {
		h := newHPTest(t, nil, withOneRowPerChunk())
		h.api.appendErr = func(_ restapi.ChannelRef, n int) error {
			if n != 2 {
				return nil
			}
			h.api.openErr = func(restapi.ChannelRef) error { // the reopen that follows fails too
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable}
			}
			return &restapi.APIError{StatusCode: http.StatusServiceUnavailable}
		}
		b := h.send(track(1), track(2), track(3))
		require.Equal(t, []int64{1, 2}, b.out.ImportingJobIDs, "chunk 2 may still land: nothing discarded it")
		require.Equal(t, []int64{3}, b.out.FailedJobIDs, "chunk 3 was never sent")
		require.Equal(t, "2", b.infos[0].Offset)
		require.True(t, h.m.state.channels[firstLane("TRACKS")].isBroken, "the channel is reopened before its next append")

		h.api.openErr = nil
		require.True(t, h.poll(b).InProgress, "chunk 1 isn't committed yet")
		opens := len(h.api.opened)
		h.api.commit() // chunk 1 commits; chunk 2 never landed
		res := h.poll(b)
		require.True(t, res.HasFailed)
		require.Len(t, h.api.opened, opens+1, "the channel is reopened before job 2 fails")
		require.Equal(t, &failedJobIds{Start: 2, End: 2}, polledImports(t, res)[0].FailedJobIds, "job 1 committed")
	})

	t.Run("values sent to an existing json column are sent natively, not converted", func(t *testing.T) {
		h := newHPTest(t, nil)
		h.send(track(1))
		h.send(
			track(2).with("CONTEXT", "string", "abc"),
			track(3).with("CONTEXT", "int", 5),
			track(4).with("CONTEXT", "float", 1.5),
			track(5).with("CONTEXT", "boolean", true),
			track(6).with("CONTEXT", "string", "123"), // stays a string, as classic quotes it
			track(7).with("CONTEXT", "string", "true"),
		)
		appends := h.api.laneAppends("TRACKS", 0)
		require.Len(t, appends, 2)
		require.Equal(t, []any{"abc", float64(5), 1.5, true, "123", "true"}, lo.Map(appends[1].rows, func(row map[string]any, _ int) any { return row["CONTEXT"] }))
		require.Zero(t, h.stat("snowpipe_streaming_discards", nil))
	})

	t.Run("after a restart, a rejection within an import's jobs is flagged, though its jobs succeed", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			lastError string
			flagged   bool
		}{
			{name: "at its first job, below gaps left by another table's jobs", lastError: "8", flagged: true},
			{name: "at its last job", lastError: "12", flagged: true},
			{name: "below its first job: an earlier batch's", lastError: "7", flagged: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newHPTest(t, nil)
				b := h.send(track(8), tableEvent("PAGES", 9), tableEvent("PAGES", 10), tableEvent("PAGES", 11), track(12))
				h.api.commit()
				h.api.rejectLane(0, tc.lastError)

				restarted := h.restart()
				res := poll(restarted, b.importID)
				require.True(t, res.Complete)
				require.False(t, res.HasFailed, "every job succeeds")
				require.EqualValues(t, lo.Ternary(tc.flagged, 1, 0), h.stat("snowpipe_streaming_rejected_after_restart", nil))
			})
		}
	})

	t.Run("after a restart, uncommitted rows are lost: the import fails, and only the jobs above the committed offset", func(t *testing.T) {
		h := newHPTest(t, nil, withOneRowPerChunk())
		b := h.send(track(1), track(2), track(3))
		h.api.commitLane(0, 1) // job 1 committed, 2 and 3 pending

		restarted := h.restart()
		res := poll(restarted, b.importID)
		require.True(t, res.HasFailed)
		require.EqualValues(t, 1, h.stat("snowpipe_streaming_null_offset_recovery", stats.Tags{"branch": "lost"}))
		require.Equal(t, &failedJobIds{Start: 2, End: 3}, polledImports(t, res)[0].FailedJobIds)
		b.requireOutcome(t, restarted, res, []int64{1}, []int64{2, 3}, nil)

		// The failed channel was reopened at once, so the failed rows can never commit after being retried.
		h.api.commit()
		require.Len(t, h.api.committedTracks(), 1)
	})

	t.Run("status errors keep polling until the stuck threshold", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := h.send(track(1))
		h.api.statusErr = errors.New("connection reset")
		require.True(t, h.poll(b).InProgress)
		require.True(t, h.poll(b).InProgress)
		h.advance(16 * time.Minute)
		res := h.poll(b)
		require.False(t, res.InProgress)
		require.True(t, res.HasFailed)
	})

	t.Run("cached schemas expire, so a column dropped outside RudderStack is added back", func(t *testing.T) {
		h := newHPTest(t, nil)
		h.send(track(1))
		delete(h.wh.tables["TRACKS"], "EVENT") // dropped by the customer: HP would silently drop the field
		h.send(track(2))
		require.Empty(t, h.wh.addedColumns, "within the TTL the cache is trusted")

		h.advance(59 * time.Minute)
		h.send(track(3))
		require.Empty(t, h.wh.addedColumns, "the cache is trusted for an hour")

		h.advance(2 * time.Minute)
		b := h.send(track(4))
		require.Equal(t, []int64{4}, b.out.ImportingJobIDs)
		require.Equal(t, []string{"EVENT"}, h.wh.addedColumns)
	})
}

// A dropped or replaced table makes the next upload re-read its columns and fails the import at once.
func TestManagerV2ForgetsSchemaOfChangedTable(t *testing.T) {
	gone := func(code string) func(api *fakeHP) {
		return func(api *fakeHP) { api.statusErr = &restapi.APIError{StatusCode: http.StatusNotFound, Code: code} }
	}
	for name, tc := range map[string]struct {
		signal      func(api *fakeHP)
		failsAtOnce bool
	}{
		"table gone":        {signal: gone(restapi.CodeTableDoesNotExist), failsAtOnce: true},
		"channel not found": {signal: func(api *fakeHP) { clear(api.channels) }, failsAtOnce: true},
		"committed offset reset": {signal: func(api *fakeHP) {
			for _, ch := range api.channels {
				ch.offset, ch.pending, ch.committed = nil, nil, nil
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHPTest(t, nil)
			b := h.send(track(1))
			h.api.commit()
			require.False(t, h.poll(b).HasFailed)

			b = h.send(track(2))
			delete(h.wh.tables["TRACKS"], "TAGS") // CREATE OR REPLACE TABLE without one of the columns
			tc.signal(h.api)
			if res := h.poll(b); tc.failsAtOnce {
				require.False(t, res.InProgress)
				require.True(t, res.HasFailed)
			}
			h.api.statusErr = nil

			reads := h.wh.columnReads
			b = h.send(track(3))
			require.Equal(t, b.jobIDs, b.out.ImportingJobIDs)
			require.Greater(t, h.wh.columnReads, reads, "the table's columns are read again")
			require.Contains(t, h.wh.addedColumns, "TAGS")
			require.Contains(t, h.wh.tables["TRACKS"], "TAGS", "the dropped column is added back")
		})
	}
}

func TestManagerV2Rejections(t *testing.T) {
	for name, rejectAfterReopen := range map[string]bool{
		"a row rejected before a failed append still aborts its jobs after the reopen":                 false,
		"a row rejected before a failed append, reported only after the reopen, still aborts its jobs": true,
	} {
		t.Run(name, func(t *testing.T) {
			h := newHPTest(t, nil, withOneRowPerChunk())
			h.api.appendErr = func(ref restapi.ChannelRef, n int) error {
				if n != 2 {
					return nil
				}
				ch := h.api.channels[h.api.key(ref)]
				h.api.commitN(ch, 1) // chunk 1 commits, and Snowflake skips its row
				if !rejectAfterReopen {
					ch.rowErrors, ch.lastErrorOffset = 1, "1"
				}
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable}
			}
			b := h.send(track(1), track(2), track(3))
			require.Equal(t, []int64{1}, b.out.ImportingJobIDs, "chunk 1 landed")
			require.Len(t, h.api.opened, 2, "reopened after the failed append")
			if rejectAfterReopen {
				h.api.rejectLane(0, "1")
			}
			res := h.poll(b)
			require.True(t, res.HasFailed)
			require.Contains(t, uploadStats(t, h.m, b.file, b.jobIDs, res.FailedJobParameters).Metadata.AbortedKeys, int64(1), "job 1 had the rejected row")
		})
	}

	t.Run("rows rejected within the import abort all its jobs", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := h.send(track(1), track(2), track(3))
		h.api.commit()
		h.api.rejectLane(0, "3")
		res := h.poll(b)
		require.True(t, res.HasFailed, "reported, so that the batch router asks for the jobs' outcome")
		// Aborted, not retried: a retry would duplicate the rows that landed.
		st := b.requireOutcome(t, h.m, res, nil, nil, b.jobIDs)
		require.Equal(t, "Snowflake rejected 1 rows of the import into table TRACKS on channel dest-1-rudder-0, the last one at or below offset 3",
			st.Metadata.AbortedReasons[1])
		require.Len(t, h.api.opened, 1, "the channel isn't reopened: the import committed")
		require.EqualValues(t, 3, h.stat("snowpipe_streaming_aborted_on_rejection", nil))
	})

	t.Run("each importing job carries its table, which GetUploadStats reads from the job's status", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := h.send(track(1), tableEvent("PAGES", 2))
		require.ElementsMatch(t, b.jobIDs, b.out.ImportingJobIDs)
		require.JSONEq(t, `{"table":"TRACKS"}`, string(b.out.JobImportingParameters[1]))
		require.JSONEq(t, `{"table":"PAGES"}`, string(b.out.JobImportingParameters[2]))

		h.api.commit()
		h.api.rejectLane(0, "1")
		res := h.poll(b)
		require.True(t, res.HasFailed)

		// As the batch router passes them: the table is in the importing status, not necessarily in the payload.
		jobs := lo.Map(b.jobIDs, func(jobID int64, _ int) *jobsdb.JobT {
			metadata, err := jsonrs.Marshal(map[string]json.RawMessage{"metadata": b.out.JobImportingParameters[jobID]})
			require.NoError(t, err)
			return &jobsdb.JobT{JobID: jobID, EventPayload: []byte(`{}`), LastJobStatus: jobsdb.JobStatusT{Parameters: metadata}}
		})
		st := h.m.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: res.FailedJobParameters, ImportingList: jobs})
		require.Contains(t, st.Metadata.AbortedKeys, int64(1), "TRACKS had the rejected row")
		require.NotContains(t, st.Metadata.AbortedKeys, int64(2))
	})

	// A rejection Snowflake reports too late: nothing polls its batch anymore.
	settledThenRejected := func(t *testing.T) *hpTest {
		h := newHPTest(t, nil)
		b := h.send(track(1), track(2))
		h.api.commit()
		require.False(t, h.poll(b).HasFailed)
		h.api.rejectLane(0, "2")
		return h
	}

	t.Run("a rejection reported after its batch settled doesn't abort the next batch", func(t *testing.T) {
		h := settledThenRejected(t)
		b := h.send(track(3), track(4))
		h.api.commit()
		res := h.poll(b)
		require.True(t, res.Complete)
		require.False(t, res.HasFailed, "the second batch's rows all committed")
		require.EqualValues(t, 1, h.stat("snowpipe_streaming_row_errors", nil), "counted, though no job is aborted for it")
	})

	t.Run("a rejection reported after its batch settled isn't counted against the next batch's rejections", func(t *testing.T) {
		h := settledThenRejected(t)
		b := h.send(track(3), track(4))
		require.True(t, h.poll(b).InProgress, "sees the late rejection")
		h.api.commit()
		h.api.rejectLane(0, "4")
		res := h.poll(b)
		st := b.requireOutcome(t, h.m, res, nil, nil, b.jobIDs)
		require.Contains(t, st.Metadata.AbortedReasons[3], "Snowflake rejected 1 rows")
		require.EqualValues(t, 2, h.stat("snowpipe_streaming_row_errors", nil), "both counted")
	})

	// One row per append, so that each job ends its own append.
	for _, tc := range []struct {
		name                       string
		events                     []testEvent
		setup                      func(api *fakeHP)
		restart                    bool
		succeeded, failed, aborted []int64 // none: every job committed
		abortedStat                float64
	}{
		{
			name:   "the jobs up to the last append with rejected rows are aborted and counted, the later ones succeed",
			events: tracks(1, 3), succeeded: []int64{3}, aborted: []int64{1, 2}, abortedStat: 2,
			setup: func(api *fakeHP) { api.commit(); api.rejectLane(0, "2") },
		},
		{
			name:   "after a restart, rows rejected before it aren't told apart: the committed import succeeds",
			events: tracks(1, 3), restart: true,
			setup: func(api *fakeHP) { api.commit(); api.rejectLane(0, "3") },
		},
		{
			name:   "a partial commit marks only the committed jobs succeeded",
			events: []testEvent{track(1001), track(1042), track(2500), track(3000)}, restart: true,
			succeeded: []int64{1001, 1042}, failed: []int64{2500, 3000},
			setup: func(api *fakeHP) {
				api.commitLane(0, 2) // up to 1042; the other appends are then lost
				api.loseUncommitted()
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHPTest(t, nil, withOneRowPerChunk())
			b := h.send(tc.events...)
			tc.setup(h.api)
			if tc.restart {
				h.m = h.restart()
			}
			res := h.poll(b)
			if tc.succeeded == nil && tc.failed == nil && tc.aborted == nil {
				requireCommitted(t, res)
				return
			}
			require.True(t, res.HasFailed)
			b.requireOutcome(t, h.m, res, tc.succeeded, tc.failed, tc.aborted)
			if tc.abortedStat > 0 {
				require.EqualValues(t, tc.abortedStat, h.stat("snowpipe_streaming_aborted_on_rejection", nil))
			}
		})
	}

	t.Run("a partial commit aborts the committed jobs up to the rejected append: the rest of the committed ones succeed, the others fail", func(t *testing.T) {
		h := newHPTest(t, nil, withOneRowPerChunk())
		b := h.send(track(1), track(2), track(3), track(4))
		h.api.commitLane(0, 2) // up to 2; the other appends are then lost
		h.api.loseUncommitted()
		h.api.rejectLane(0, "1")
		require.True(t, h.poll(b).InProgress, "the rest of the import may still commit")

		// Past the stuck threshold, the import fails and its channel is reopened; a poll repeated on the reopened channel
		// settles the import the same way.
		h.advance(16 * time.Minute)
		for range 2 {
			res := h.poll(b)
			require.True(t, res.HasFailed)
			b.requireOutcome(t, h.m, res, []int64{2}, []int64{3, 4}, []int64{1})
		}
	})

	// A rejected-rows abort sticks until the batch settles and the next one is uploaded.
	t.Run("a poll repeated after the batch settled still aborts", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := h.send(track(1), track(2))
		h.api.commit()
		h.api.rejectLane(0, "2")
		require.True(t, h.poll(b).HasFailed)

		// e.g. batchrouter failed to write the jobs' statuses, and polls the import again.
		res := h.poll(b)
		require.True(t, res.HasFailed)
		require.ElementsMatch(t, b.jobIDs, uploadStats(t, h.m, b.file, b.jobIDs, res.FailedJobParameters).Metadata.AbortedKeys)

		// The next upload starts afresh: the earlier rejections don't concern its import.
		b = h.send(track(3))
		h.api.commit()
		require.False(t, h.poll(b).HasFailed)
	})

	t.Run("an import found committed when poll reopens its channel is aborted for rows rejected before", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := h.send(track(1), track(2))
		h.api.rejectLane(0, "2")
		require.True(t, h.poll(b).InProgress, "the rejection is recorded, the rows aren't committed yet")

		// Past the stuck threshold, the import fails and its channel is reopened; the rows commit just before.
		h.advance(16 * time.Minute)
		h.api.openErr = func(restapi.ChannelRef) error { h.api.commitAll(); return nil }
		res := h.poll(b)
		require.True(t, res.HasFailed)
		b.requireOutcome(t, h.m, res, nil, nil, b.jobIDs)
	})
}

// A channel isn't reopened while rows it accepted may still commit: the reopen would discard them.
func TestManagerV2AwaitsPendingCommits(t *testing.T) {
	waiting := func(wait string) *config.Config {
		return confWith(map[string]any{"SnowpipeStreaming.HP.pendingCommitWait": wait, "SnowpipeStreaming.HP.pendingCommitPollInterval": "10ms"})
	}
	commitAll := func(f *fakeHP, _ int) { f.commitAll() }

	t.Run("after a failed append, the accepted chunks commit before the reopen", func(t *testing.T) {
		for wait, importing := range map[string][]int64{"5s": {1}, "0s": nil} {
			t.Run("wait "+wait, func(t *testing.T) {
				h := newHPTest(t, waiting(wait), withOneRowPerChunk())
				h.api.appendErr = failingAppend(2, &restapi.APIError{StatusCode: http.StatusServiceUnavailable})
				h.api.onStatus = commitAll // Snowflake commits while the manager waits
				b := h.send(track(1), track(2), track(3))
				require.Equal(t, importing, b.out.ImportingJobIDs, "without the wait, the reopen discards the accepted chunk")
				require.ElementsMatch(t, lo.Without(b.jobIDs, importing...), b.out.FailedJobIDs)
			})
		}
	})

	t.Run("after a restart, rows still committing aren't discarded by recovery", func(t *testing.T) {
		for wait, failed := range map[string]bool{"5s": false, "0s": true} {
			t.Run("wait "+wait, func(t *testing.T) {
				h := newHPTest(t, waiting(wait))
				b := h.send(track(1), track(2))
				// The restarted process doesn't know it appended the rows: they commit while recovery waits.
				h.api.onStatus = func(f *fakeHP, n int) {
					if n >= 2 {
						f.commitAll()
					}
				}
				require.Equal(t, failed, poll(h.restart(), b.importID).HasFailed)
				if !failed {
					require.Len(t, h.api.committedTracks(), 2, "landed once")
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
				h := newHPTest(t, waiting("5s"))
				b := h.send(track(1), track(2))
				if restart {
					h.m = h.restart()
				} else {
					require.True(t, h.poll(b).InProgress)
					h.advance(16 * time.Minute) // past the stuck threshold: the import fails, and recovery waits
					h.api.statusReads = 0
				}
				h.api.onStatus = commitRejecting
				res := h.poll(b)
				if restart {
					// Without the channel's count from before the restart, the rejection isn't told apart: the jobs succeed.
					requireCommitted(t, res)
					return
				}
				require.True(t, res.HasFailed)
				b.requireOutcome(t, h.m, res, nil, nil, b.jobIDs) // the rejected row isn't reported as landed
			})
		}
	})

	t.Run("a poll interval of 0 doesn't spin on the channel's status", func(t *testing.T) {
		h := newHPTest(t, confWith(map[string]any{"SnowpipeStreaming.HP.pendingCommitWait": "300ms", "SnowpipeStreaming.HP.pendingCommitPollInterval": "0s"}))
		b := h.send(track(1))
		require.True(t, poll(h.restart(), b.importID).HasFailed)
		require.LessOrEqual(t, h.api.statusReads, 10, "one read for the poll, and a few while waiting")
	})

	t.Run("once recovery runs out of time, the imports left are still in progress", func(t *testing.T) {
		conf := waiting("5s")
		conf.Set("SnowpipeStreaming.HP.recoveryTimeout", "50ms")
		conf.Set("SnowpipeStreaming.HP.pollConcurrency", 1) // one channel at a time, so the second waits its turn
		h := newHPTest(t, conf)
		b := h.send(track(1), tableEvent("PAGES", 2))

		// Recovery waits on the first table until it runs out of time, reopens it, and leaves the other for the next poll.
		h.m = h.restart()
		start := time.Now()
		res := h.poll(b)
		require.Less(t, time.Since(start), 2*time.Second)
		require.True(t, res.InProgress)
		require.False(t, res.HasFailed)

		h.api.onStatus = commitAll
		res = h.poll(b)
		require.True(t, res.HasFailed)
		b.requireOutcome(t, h.m, res, []int64{2}, []int64{1}, nil) // job 1's channel was reopened by the first poll
	})
}

func TestManagerV2StepStats(t *testing.T) {
	h := newHPTest(t, nil)
	timed := func(name string, extra stats.Tags) {
		t.Helper()
		measurement := h.stats.Get(name, hpTestTags(extra))
		require.NotNil(t, measurement, "%s %v not recorded", name, extra)
		require.NotEmpty(t, measurement.Durations(), "%s %v not recorded", name, extra)
	}
	observed := func(name string) []float64 {
		t.Helper()
		measurement := h.stats.Get(name, hpTestTags(nil))
		require.NotNil(t, measurement, "%s not recorded", name)
		return measurement.Values()
	}

	b := h.send(track(1001), track(1002), track(1003))
	require.Empty(t, b.out.FailedJobIDs)
	for _, step := range []string{"read_events", "group_tables", "read_namespace", "prepare_tables", "send_discards", "send_rows", "total"} {
		timed("snowpipe_streaming_upload_step_duration", stats.Tags{"step": step})
	}
	for _, step := range []string{"ensure_schema", "prepare_events", "channel", "marshal", "chunk", "append"} {
		timed("snowpipe_streaming_table_step_duration", stats.Tags{"step": step})
	}
	require.Equal(t, []float64{1}, observed("snowpipe_streaming_upload_tables"))
	require.Positive(t, h.stat("snowpipe_streaming_uncompressed_bytes", nil))

	require.True(t, h.poll(b).InProgress)
	require.Empty(t, h.stats.Get("snowpipe_streaming_commit_latency", hpTestTags(nil)).Durations(), "nothing committed yet")

	h.api.commit()
	requireCommitted(t, h.poll(b))
	for _, step := range []string{"fetch_statuses", "resolve", "recover_failed", "total"} {
		timed("snowpipe_streaming_poll_step_duration", stats.Tags{"step": step})
	}
	timed("snowpipe_streaming_commit_latency", nil)
	require.Len(t, h.stats.Get("snowpipe_streaming_commit_latency", hpTestTags(nil)).Durations(), 1, "timed once, when the import commits")
	require.Equal(t, []float64{1, 1}, observed("snowpipe_streaming_poll_imports"), "each poll checks the one pending import")
}

// Records each session with the config it was opened for.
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
	return slices.Clone(c.sessions)
}

// A new table each time, so the upload uses its SQL session.
func uploadTo(t *testing.T, m *ManagerV2, destination *backendconfig.DestinationT, table string, jobID int64) {
	t.Helper()
	file, jobIDs := writeBatch(t, tableEvent(table, jobID))
	out := m.Upload(context.Background(), &common.AsyncUploadInput{ImportingJobIDs: jobIDs, FileName: file, Destination: destination})
	require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
}

func newSessionTest(t *testing.T, conf *config.Config) (*countedSessions, *ManagerV2) {
	t.Helper()
	sessions := &countedSessions{wh: newFakeWarehouse()}
	return sessions, newHPTest(t, conf, withWarehouseSession(sessions.open)).m
}

func TestSharedSession(t *testing.T) {
	// Each case uploads to TRACKS, then makes a second upload: closed is how many times each session opened was closed.
	pages := func(t *testing.T, _ *countedSessions, m *ManagerV2) { uploadTo(t, m, testHPDestination, "PAGES", 2) }
	for _, tc := range []struct {
		name   string
		conf   *config.Config
		second func(t *testing.T, sessions *countedSessions, m *ManagerV2)
		closed []int32
	}{
		{name: "is reused across uploads", second: pages, closed: []int32{0}},
		{name: "is closed after every upload when the idle timeout is zero", conf: confWith(map[string]any{"SnowpipeStreaming.HP.sessionIdleTimeout": "0s"}), second: pages, closed: []int32{1, 1}},
		{
			name: "isn't reused once the credentials change: the session with the old ones is closed", closed: []int32{1, 0},
			second: func(t *testing.T, sessions *countedSessions, m *ManagerV2) {
				rotated := *testHPDestination
				rotated.Config = maps.Clone(testHPDestination.Config)
				rotated.Config["privateKey"] = "a rotated key"
				uploadTo(t, m, &rotated, "PAGES", 2)
				require.Equal(t, "a rotated key", sessions.opened()[1].conf.PrivateKey)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessions, m := newSessionTest(t, tc.conf)
			uploadTo(t, m, testHPDestination, "TRACKS", 1)
			tc.second(t, sessions, m)
			closed := lo.Map(sessions.opened(), func(s *countedSession, _ int) int32 { return s.closed.Load() })
			require.Equal(t, tc.closed, closed)
		})
	}

	t.Run("is closed once idle, and opened again by the next upload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const idle = 5 * time.Minute
			sessions, m := newSessionTest(t, nil)
			uploadTo(t, m, testHPDestination, "TRACKS", 1)

			time.Sleep(idle - time.Second)
			uploadTo(t, m, testHPDestination, "PAGES", 2) // a use restarts the idle time
			time.Sleep(idle - time.Second)
			synctest.Wait()
			require.Zero(t, sessions.opened()[0].closed.Load(), "not idle for long enough since its last use")

			time.Sleep(2 * time.Second)
			synctest.Wait()
			require.EqualValues(t, 1, sessions.opened()[0].closed.Load(), "closed once idle")
			m.state.sessionMu.Lock()
			require.Nil(t, m.state.session)
			m.state.sessionMu.Unlock()

			uploadTo(t, m, testHPDestination, "SCREENS", 3)
			require.Len(t, sessions.opened(), 2, "a new session once the idle one is closed")
		})
	})

	t.Run("is replaced once older than its max age, however busy", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sessions, m := newSessionTest(t, nil) // 1h by default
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

	t.Run("whose connect failed isn't reused: the next upload connects again", func(t *testing.T) {
		var connects atomic.Int32
		m := newHPTest(t, nil, withWarehouseSession(func(*destConfig) warehouseSession {
			return &snowflakeSession{namespace: "NS", connect: func(context.Context) (*snowflake.Snowflake, error) {
				connects.Add(1)
				return nil, errors.New("dial tcp: i/o timeout")
			}}
		})).m
		for i, table := range []string{"TRACKS", "PAGES"} {
			file, jobIDs := writeBatch(t, tableEvent(table, int64(i+1)))
			out := m.Upload(context.Background(), &common.AsyncUploadInput{ImportingJobIDs: jobIDs, FileName: file, Destination: testHPDestination})
			require.Equal(t, jobIDs, out.FailedJobIDs, "failed, for a retry")
		}
		require.EqualValues(t, 2, connects.Load())
	})

	t.Run("has no max age when it is zero", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sessions, m := newSessionTest(t, confWith(map[string]any{"SnowpipeStreaming.HP.sessionMaxAge": "0s", "SnowpipeStreaming.HP.sessionIdleTimeout": "24h"}))
			uploadTo(t, m, testHPDestination, "TRACKS", 1)
			time.Sleep(3 * time.Hour)
			uploadTo(t, m, testHPDestination, "PAGES", 2)
			require.Len(t, sessions.opened(), 1)
		})
	})
}

type concurrencyGate struct {
	want          int64
	inflight, max atomic.Int64
	full          chan struct{}
	once          sync.Once
}

func newConcurrencyGate(want int) *concurrencyGate {
	return &concurrencyGate{want: int64(want), full: make(chan struct{})}
}

func (g *concurrencyGate) enter() (leave func()) {
	n := g.inflight.Add(1)
	for m := g.max.Load(); n > m && !g.max.CompareAndSwap(m, n); m = g.max.Load() {
	}
	if g.want > 0 {
		if n >= g.want {
			g.once.Do(func() { close(g.full) })
		}
		select {
		case <-g.full:
		case <-time.After(5 * time.Second):
		}
	}
	return func() { g.inflight.Add(-1) }
}

func TestManagerV2UploadTables(t *testing.T) {
	tables := []string{"TRACKS", "PAGES", "SCREENS", "IDENTIFIES"}
	perTable := func(first int64) []testEvent {
		return lo.Map(tables, func(table string, i int) testEvent { return tableEvent(table, first+int64(i)) })
	}

	t.Run("a concurrency of 0 is taken as 1", func(t *testing.T) {
		h := newHPTest(t, confWith(map[string]any{
			"SnowpipeStreaming.HP.uploadConcurrency": 0, "SnowpipeStreaming.HP.prepareConcurrency": 0, "SnowpipeStreaming.HP.pollConcurrency": 0,
		}))
		done := make(chan struct{})
		var (
			b   *sentBatch
			res common.PollStatusResponse
		)
		go func() {
			defer close(done)
			b = h.send(tableEvent("TRACKS", 1), tableEvent("PAGES", 2))
			res = h.poll(b)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("an upload or poll with a concurrency of 0 never completes")
		}
		require.ElementsMatch(t, b.jobIDs, b.out.ImportingJobIDs)
		require.False(t, res.HasFailed)
	})

	t.Run("up to uploadConcurrency tables append at the same time, each on its own channel", func(t *testing.T) {
		h := newHPTest(t, confWith(map[string]any{"SnowpipeStreaming.HP.uploadConcurrency": len(tables)}))
		h.api.appendGate = newConcurrencyGate(len(tables))
		b := h.send(append(perTable(1), perTable(11)...)...)
		requireUpload(t, b.out, b.jobIDs, nil, nil)
		require.EqualValues(t, len(tables), h.api.appendGate.max.Load(), "every table's first append was in flight at once")
		require.Len(t, b.infos, len(tables))
		for i, table := range tables {
			appends := h.api.laneAppends(table, 0)
			require.Len(t, appends, 1, table)
			require.Len(t, appends[0].rows, 2, table)
			require.Equal(t, table, b.infos[i].Table, "imports keep the tables' order")
			require.Equal(t, appends[0].end, b.infos[i].Offset, table)
		}
	})

	t.Run("a failed append fails only its table, and the reopened channel is kept for the next upload", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := h.send(append(perTable(1), perTable(11)...)...)
		require.ElementsMatch(t, b.jobIDs, b.out.ImportingJobIDs)

		h.api.refuseAppendsTo("PAGES")
		b = h.send(perTable(21)...)
		requireUpload(t, b.out, []int64{21, 23, 24}, []int64{22}, nil) // only PAGES' job failed

		h.api.appendErr = nil
		opens := len(h.api.opened)
		b = h.send(perTable(31)...)
		require.ElementsMatch(t, b.jobIDs, b.out.ImportingJobIDs)
		require.Len(t, h.api.opened, opens, "no channel is opened again")
	})

	t.Run("tables above the classic path's 24 MB per batch are sent whole, across as many appends as they need", func(t *testing.T) {
		h := newHPTest(t, nil) // no line limit to raise: HP reads lines of any size
		b := h.send(lo.Times(4, func(i int) testEvent {
			return track(int64(i+1)).with("EVENT", "string", strings.Repeat("x", 10*1024*1024))
		})...)
		requireUpload(t, b.out, b.jobIDs, nil, nil) // nothing is left for the next batch
		require.Greater(t, len(h.api.laneAppends("TRACKS", 0)), 1, "split across appends")
	})

	t.Run("new tables are created at the same time, and the channels opened in parallel recorded", func(t *testing.T) {
		h := newHPTest(t, nil)
		h.wh.createGate = newConcurrencyGate(len(tables))
		b := h.send(perTable(1)...)
		requireUpload(t, b.out, b.jobIDs, nil, nil)
		require.EqualValues(t, len(tables), h.wh.createGate.max.Load())
		for _, table := range tables {
			require.NotNil(t, h.m.state.channels[firstLane(table)], table)
		}
	})

	// TRACKS and PAGES have discards, SCREENS doesn't.
	sendMisfits := func(t *testing.T, h *hpTest) *sentBatch {
		t.Helper()
		h.wh.tables["TRACKS"], h.wh.tables["PAGES"], h.wh.tables["SCREENS"] = trackSchema("COUNT", "int"), trackSchema("COUNT", "int"), trackSchema()
		misfit := func(table string, jobID int64) testEvent {
			return tableEvent(table, jobID).with("COUNT", "string", "many")
		}
		return h.send(misfit("TRACKS", 1), misfit("PAGES", 2), tableEvent("SCREENS", 3))
	}

	t.Run("every table's discards go in one send, before any rows", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := sendMisfits(t, h)
		requireUpload(t, b.out, b.jobIDs, nil, nil)
		discards := h.api.laneAppends("RUDDER_DISCARDS", 0)
		require.Len(t, discards, 1, "one append for both tables' discards")
		require.True(t, strings.HasPrefix(h.api.order[0], "RUDDER_DISCARDS"), "discards are appended before any rows: %v", h.api.order)
		require.Len(t, discards[0].rows, 2)
		require.Equal(t, "RUDDER_DISCARDS", b.infos[len(b.infos)-1].Table, "one discards import")
		require.Equal(t, 2, b.infos[len(b.infos)-1].Count)
	})

	refuseOpening := func(pipePrefix string, err error) func(api *fakeHP) {
		return func(api *fakeHP) {
			api.openErr = func(ref restapi.ChannelRef) error {
				return lo.Ternary(strings.HasPrefix(ref.Pipe, pipePrefix), err, nil)
			}
		}
	}
	for _, tc := range []struct {
		name                       string
		fail                       func(api *fakeHP)
		importing, failed, aborted []int64
		discardRows                int // that reached RUDDER_DISCARDS
	}{
		{
			name: "discards that can't be appended fail only the tables with discards", importing: []int64{3}, failed: []int64{1, 2},
			fail: func(api *fakeHP) { api.refuseAppendsTo("RUDDER_DISCARDS") },
		},
		{
			name: "a discards channel whose open would abort aborts the batch, as on classic", aborted: []int64{1, 2, 3},
			fail: refuseOpening("RUDDER_DISCARDS", &restapi.APIError{StatusCode: http.StatusForbidden, Code: "ERR_ROLE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED"}),
		},
		{
			name: "a table whose channel can't be opened sends none of its discards: they're found again on its retry", importing: []int64{2, 3}, failed: []int64{1}, discardRows: 1,
			fail: refuseOpening("TRACKS-", &restapi.APIError{StatusCode: http.StatusServiceUnavailable}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHPTest(t, nil)
			tc.fail(h.api)
			b := sendMisfits(t, h)
			requireUpload(t, b.out, tc.importing, tc.failed, tc.aborted)
			require.Empty(t, h.api.laneAppends("TRACKS", 0), "no rows sent for the failed tables")
			require.Equal(t, tc.discardRows, len(lo.FlatMap(h.api.laneAppends("RUDDER_DISCARDS", 0), func(a fakeAppend, _ int) []map[string]any { return a.rows })))
		})
	}
}

func TestManagerV2_compressionLevel(t *testing.T) {
	conf := config.New()
	m := newHPTest(t, conf).m
	for value, want := range map[string]zstd.EncoderLevel{
		"":        restapi.DefaultCompressionLevel,
		"fastest": zstd.SpeedFastest,
		"default": zstd.SpeedDefault,
		"better":  zstd.SpeedBetterCompression,
		"best":    zstd.SpeedBestCompression,
		"ultra":   restapi.DefaultCompressionLevel,
	} {
		conf.Set("SnowpipeStreaming.HP.compressionLevel", value)
		require.Equal(t, want, m.compressionLevel(), value)
	}
}

// Events as reading their batch file returns them; job IDs count up from firstJobID.
func testHPEvents(t testing.TB, table string, columns map[string]string, firstJobID int64, data []map[string]any) []*hpEvent {
	shared := testColumns(columns)
	events := make([]*hpEvent, len(data))
	for i, d := range data {
		raw, err := jsonrs.Marshal(d)
		require.NoError(t, err)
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

func newTestDataEvent(t testing.TB, jobID int64, data map[string]any) *hpEvent {
	e := testHPEvents(t, "TRACKS", nil, jobID, []map[string]any{data})[0]
	e.columns = nil
	return e
}

// testUUIDTS is the time the batches of the tests that send tables without an upload were read.
const testUUIDTS = "2026-11-03T09:00:05.000Z"

// preparedInfo returns the table of the events, prepared as Upload prepares it against the schema of the events'
// columns.
func preparedInfo(tb testing.TB, m *ManagerV2, events []*hpEvent) *uploadInfo {
	tb.Helper()
	info := &uploadInfo{tableName: "TRACKS", hpEvents: events, jobIDs: lo.Map(events, func(e *hpEvent, _ int) int64 { return e.jobID }), uuidTS: testUUIDTS}
	m.prepareEvents(info, schemaOfColumns(events))
	return info
}

func TestDuplicateIDs(t *testing.T) {
	m := newReadManager()
	// count returns the duplicate ids as the HP path, the reference and, if asked, the classic path count them (it can't
	// count JSON ids); absent leaves the id out.
	const absent = "absent"
	count := func(t *testing.T, idType string, withClassic bool, ids ...any) (got, want, classic int) {
		t.Helper()
		data := lo.Map(ids, func(id any, _ int) map[string]any {
			if id == absent {
				return map[string]any{"EVENT": "e"}
			}
			return map[string]any{"ID": id}
		})
		events := testHPEvents(t, "TRACKS", map[string]string{"ID": idType, "EVENT": "string"}, 1, data)
		info := preparedInfo(t, m, events)
		decoded := lo.Map(events, func(e *hpEvent, _ int) *event { return refDecoded(t, e, testUUIDTS) })
		if withClassic {
			classic = checkForDuplicateIDsInBatch(decoded)
		}
		refPrepare(decoded, info.rows.schema, "TRACKS", "")
		return info.rows.duplicates, refDuplicateIDs(decoded), classic
	}

	t.Run("counts as the classic path does", func(t *testing.T) {
		got, want, classic := count(t, "string", true, "a", "b", "a", "a", absent, absent, 1.0, 1.0, "1", true, true, false, nil, nil)
		require.Equal(t, 5, classic)
		require.Equal(t, 5, want)
		require.Equal(t, 5, got)
	})
	t.Run("JSON ids, which the classic path can't compare, are compared by their text or skipped", func(t *testing.T) {
		got, want, _ := count(t, "json", false, `{"k":1}`, `{"k":1}`, ` {"k":1}`, `{"k": 1}`, map[string]any{"k": 1.0}, map[string]any{"k": 1.0}, []any{1.0}, "x", "x")
		require.Equal(t, 2, want, "the same JSON text, and the string")
		require.Equal(t, want, got)
	})
	t.Run("arrays and objects in other columns are compared by their JSON text", func(t *testing.T) {
		got, want, _ := count(t, "string", false, map[string]any{"k": 1.0}, `{"k":1}`, []any{1.0}, []any{1.0})
		require.Equal(t, 2, want)
		require.Equal(t, want, got)
	})
	t.Run("no events", func(t *testing.T) {
		require.Zero(t, preparedInfo(t, m, nil).rows.duplicates)
	})
}

// newLaneTest splits tables across up to maxLanes lanes, counting 1 KB per chunk, so that a table of a few track events
// needs several, and sends each row in its own append. Tests change h.conf to change the number of lanes.
func newLaneTest(t *testing.T, maxLanes int, conf *config.Config) *hpTest {
	t.Helper()
	conf = cmp.Or(conf, config.New())
	conf.Set("SnowpipeStreaming.HP.channelsPerTable", maxLanes)
	return newHPTest(t, conf, withLaneChunkBytes(1024), withOneRowPerChunk())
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
		require.Equal(t, strconv.FormatInt(r[1], 10), info.Offset, "lane %d", k)
		require.Equal(t, int(r[1]-r[0]+1), info.Count, "lane %d", k)
	}
}

func channelIDs(infos []*importInfo) []string {
	return lo.Map(infos, func(info *importInfo, _ int) string { return info.ChannelID })
}

func TestManagerV2Lanes(t *testing.T) {
	t.Run("a table larger than a chunk is split into contiguous job ID ranges, each appended on its own lane", func(t *testing.T) {
		h := newLaneTest(t, 3, nil)
		b := h.send(append(tracks(1, 30), tableEvent("PAGES", 31), tableEvent("PAGES", 32))...)
		requireUpload(t, b.out, b.jobIDs, nil, nil)
		requireLanes(t, b.infos, "TRACKS", [][2]int64{{1, 10}, {11, 20}, {21, 30}})
		requireLanes(t, b.infos, "PAGES", [][2]int64{{31, 32}}) // fits a chunk: its first lane only
		for k, r := range [][2]int64{{1, 10}, {11, 20}, {21, 30}} {
			require.Equal(t, trackIDs(jobIDRange(r[0], r[1])...), rowIDs(h.api.laneAppends("TRACKS", k)), "lane %d sends its range, in order", k)
		}

		require.True(t, h.poll(b).InProgress)
		h.api.commit()
		requireCommitted(t, h.poll(b))
		require.Len(t, h.api.committedTracks(), 30)
	})

	t.Run("with one channel per table, a large table is sent on its one channel as before", func(t *testing.T) {
		h := newLaneTest(t, 1, nil)
		requireLanes(t, h.send(tracks(1, 30)...).infos, "TRACKS", [][2]int64{{1, 30}})
		require.Greater(t, len(h.api.laneAppends("TRACKS", 0)), 1, "several chunks, on one channel")
		require.Len(t, h.api.opened, 1)
	})

	t.Run("the destination's own setting wins", func(t *testing.T) {
		h := newLaneTest(t, 4, confWith(map[string]any{"SnowpipeStreaming.dest-1.HP.channelsPerTable": 2}))
		requireLanes(t, h.send(tracks(1, 30)...).infos, "TRACKS", [][2]int64{{1, 15}, {16, 30}})
	})

	t.Run("lanes are appended in parallel, up to uploadConcurrency", func(t *testing.T) {
		maxInFlight := func(conf *config.Config, gate *concurrencyGate) int64 {
			h := newLaneTest(t, 4, conf)
			h.api.appendGate = gate
			b := h.send(tracks(1, 40)...)
			requireUpload(t, b.out, b.jobIDs, nil, nil)
			return gate.max.Load()
		}
		require.EqualValues(t, 4, maxInFlight(nil, newConcurrencyGate(4)), "the first append of every lane was in flight at once")
		require.LessOrEqual(t, maxInFlight(confWith(map[string]any{"SnowpipeStreaming.HP.uploadConcurrency": 2}), newConcurrencyGate(0)), int64(2))
	})

	t.Run("a lane whose channel can't be opened is skipped: the table is split across the others", func(t *testing.T) {
		h := newLaneTest(t, 3, nil)
		h.api.openErr = func(ref restapi.ChannelRef) error {
			return lo.Ternary(ref.Channel == laneChannel(1), errors.New("connection reset"), nil)
		}
		b := h.send(tracks(1, 30)...)
		requireUpload(t, b.out, b.jobIDs, nil, nil)
		require.Equal(t, []string{laneChannel(0), laneChannel(2)}, channelIDs(b.infos))
		require.Equal(t, []string{"15", "30"}, lo.Map(b.infos, func(info *importInfo, _ int) string { return info.Offset }))
		require.NotContains(t, h.m.state.channels, channelKey{table: "TRACKS", channel: laneChannel(1)})
	})

	t.Run("lanes of a table settle on their own: committed, partly committed, aborted and failed", func(t *testing.T) {
		h := newLaneTest(t, 4, nil)
		b := h.send(tracks(1, 40)...)
		requireLanes(t, b.infos, "TRACKS", [][2]int64{{1, 10}, {11, 20}, {21, 30}, {31, 40}})

		h.api.commitLane(0, -1)
		lane1 := h.api.laneAppends("TRACKS", 1)
		require.Greater(t, len(lane1), 1, "lane 1 is sent in several appends")
		h.api.commitLane(1, 1) // only its first append commits
		partEnd, err := strconv.ParseInt(lane1[0].end, 10, 64)
		require.NoError(t, err)
		h.api.commitLane(2, -1)
		h.api.rejectLane(2, "25") // a row of lane 2 was rejected
		delete(h.api.channels, laneKey("TRACKS", 3))

		require.True(t, h.poll(b).InProgress, "lane 1 waits for the rest of its rows")
		h.advance(16 * time.Minute)
		res := h.poll(b)
		require.True(t, res.Complete)
		require.True(t, res.HasFailed)

		// Lane 2's jobs up to its last append with rejected rows are aborted; those appended after it landed.
		st := b.requireOutcome(t, h.m, res,
			slices.Concat(jobIDRange(1, 10), jobIDRange(11, partEnd), jobIDRange(26, 30)),
			slices.Concat(jobIDRange(partEnd+1, 20), jobIDRange(31, 40)),
			jobIDRange(21, 25))
		require.Equal(t, http.StatusOK, st.StatusCode)
		require.Contains(t, st.Metadata.AbortedReasons[21], laneChannel(2), "the reason names the lane's channel")
	})

	t.Run("after a restart, each lane is polled on its recorded channel, with one status call per pipe", func(t *testing.T) {
		h := newLaneTest(t, 3, nil)
		b := h.send(append(tracks(1, 30), tableEvent("PAGES", 31))...)
		require.Len(t, b.infos, 4)
		h.api.commit()

		// The restarted pod shares nothing with the first but the import ID, and runs with one lane per table: the
		// number of lanes isn't recorded, each import names its channel.
		h.conf.Set("SnowpipeStreaming.HP.channelsPerTable", 1)
		h.m = h.restart()
		h.api.statusCalls, h.api.opened = nil, nil
		requireCommitted(t, h.poll(b))
		require.ElementsMatch(t, []statusCall{
			{pipe: "TRACKS-STREAMING", channels: []string{laneChannel(0), laneChannel(1), laneChannel(2)}},
			{pipe: "PAGES-STREAMING", channels: []string{laneChannel(0)}},
		}, h.api.statusCalls)
		require.Empty(t, h.api.opened, "nothing reopened")
	})

	t.Run("the number of lanes can change between batches: imports in flight are polled on their recorded channels", func(t *testing.T) {
		h := newLaneTest(t, 3, nil)
		next := int64(1)
		for _, lanes := range []int{3, 5, 3, 5} {
			h.conf.Set("SnowpipeStreaming.HP.channelsPerTable", lanes)
			b := h.send(tracks(next, next+49)...)
			ranges := lo.Times(lanes, func(k int) [2]int64 { // 50 events in lanes of as many as can be, in order
				return [2]int64{next + int64(50*k/lanes), next + int64(50*(k+1)/lanes) - 1}
			})
			requireLanes(t, b.infos, "TRACKS", ranges)
			next += 50

			h.conf.Set("SnowpipeStreaming.HP.channelsPerTable", 8-lanes) // changed while the batch is in flight
			h.api.statusCalls = nil
			require.True(t, h.poll(b).InProgress)
			require.True(t, h.poll(b).InProgress, "each lane's rows are pending: neither committed nor lost")
			for _, call := range h.api.statusCalls {
				require.Equal(t, channelIDs(b.infos), call.channels)
			}
			h.api.commit()
			requireCommitted(t, h.poll(b))
		}
		require.Len(t, h.api.opened, 5, "each lane's channel is opened once, at its first use, and kept")
		require.Zero(t, h.api.dropped)
		require.Len(t, h.api.committedTracks(), 200)
	})

	t.Run("a lane reopened with the committed offset of an earlier batch waits for its own rows", func(t *testing.T) {
		h := newLaneTest(t, 2, nil)
		b := h.send(tracks(1, 20)...)
		h.api.commit()
		require.False(t, h.poll(b).HasFailed)

		// A restarted pod reopens lane 1, whose committed offset is the end of the earlier batch's range.
		h.m = h.restart()
		b = h.send(tracks(21, 40)...)
		requireLanes(t, b.infos, "TRACKS", [][2]int64{{21, 30}, {31, 40}})
		require.Equal(t, "20", h.m.state.channels[channelKey{table: "TRACKS", channel: laneChannel(1)}].committedOffset)

		require.True(t, h.poll(b).InProgress)
		require.True(t, h.poll(b).InProgress, "the old offset is neither the import's nor within it")
		h.api.commit()
		requireCommitted(t, h.poll(b))
	})

	t.Run("a rejection among retried jobs a lane got below its committed offset still aborts them", func(t *testing.T) {
		h := newLaneTest(t, 2, nil)
		b := h.send(tracks(1, 20)...)
		requireLanes(t, b.infos, "TRACKS", [][2]int64{{1, 10}, {11, 20}})
		h.api.commitLane(1, -1) // lane 1 at 20; lane 0's rows never commit
		require.True(t, h.poll(b).InProgress)
		h.advance(16 * time.Minute)
		res := h.poll(b)
		b.requireOutcome(t, h.m, res, jobIDRange(11, 20), jobIDRange(1, 10), nil)

		b = h.send(append(tracks(1, 10), tracks(21, 25)...)...)
		// Lane 1, at 20, gets retried jobs 8 to 10 and new ones 21 to 25.
		require.Equal(t, []string{"7", "25"}, lo.Map(b.infos, func(info *importInfo, _ int) string { return info.Offset }))
		require.Equal(t, []int{7, 8}, lo.Map(b.infos, func(info *importInfo, _ int) int { return info.Count }))
		h.api.commit()
		h.api.rejectLane(1, "9")
		res = h.poll(b)
		b.requireOutcome(t, h.m, res, append(append(jobIDRange(1, 7), 10), jobIDRange(21, 25)...), nil, []int64{8, 9})
	})

	t.Run("a lane no longer used is still recovered, then forgotten once idle", func(t *testing.T) {
		h := newLaneTest(t, 3, nil)
		b := h.send(tracks(1, 30)...)
		h.api.commitLane(0, -1)
		h.api.commitLane(1, -1) // lane 2's rows never commit

		h.conf.Set("SnowpipeStreaming.HP.channelsPerTable", 1)
		h.m = h.restart()
		h.api.statusCalls, h.api.opened = nil, nil
		res := h.poll(b)
		require.True(t, res.Complete)
		require.True(t, res.HasFailed)
		require.Equal(t, []string{laneChannel(2)}, lo.Map(h.api.opened, func(ref restapi.ChannelRef, _ int) string { return ref.Channel }), "only the failed lane is reopened, though one lane is used now")
		lane2 := channelKey{table: "TRACKS", channel: laneChannel(2)}
		require.Contains(t, h.m.state.channels, lane2)
		b.requireOutcome(t, h.m, res, jobIDRange(1, 20), jobIDRange(21, 30), nil)

		for jobID := range int64(laneIdleBatches + 1) {
			require.Contains(t, h.m.state.channels, lane2, "kept for laneIdleBatches uploads")
			b := h.send(track(100 + jobID))
			h.api.commit()
			require.False(t, h.poll(b).HasFailed)
		}
		require.NotContains(t, h.m.state.channels, lane2, "forgotten once unused for longer")
		require.Contains(t, h.m.state.channels, firstLane("TRACKS"), "the first lane is always kept")
	})
}

func TestManagerV2GetUploadStatsByLane(t *testing.T) {
	m := newHPTest(t, nil).m
	file, jobIDs := writeBatch(t, track(1), track(2), track(3), track(4), track(9))
	for _, tc := range []struct {
		name                          string
		params                        string
		succeeded, failed, aborted    []int64
		failedReasons, abortedReasons map[int64]string
	}{
		{
			name: "each job is settled by the import of its table whose range holds it, and a job of no lane fails",
			params: `[
				{"channelId":"dest-1-rudder-0","offset":"2","table":"TRACKS","count":2,"version":2},
				{"channelId":"dest-1-rudder-0-1","offset":"3","table":"TRACKS","failed":true,"aborted":true,"reason":"rejected","count":1,"version":2},
				{"channelId":"dest-1-rudder-0-2","offset":"4","table":"TRACKS","failed":true,"reason":"lost","count":1,"version":2}
			]`,
			succeeded: []int64{1, 2}, failed: []int64{4, 9}, aborted: []int64{3},
			failedReasons: map[int64]string{4: "lost", 9: errNoImport}, abortedReasons: map[int64]string{3: "rejected"},
		},
		{
			name:      "a job of no import fails without aborted imports too",
			params:    `[{"channelId":"dest-1-rudder-0","offset":"4","table":"TRACKS","count":4,"version":2}]`,
			succeeded: []int64{1, 2, 3, 4}, failed: []int64{9},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := uploadStats(t, m, file, jobIDs, tc.params)
			require.Equal(t, http.StatusOK, st.StatusCode)
			require.Equal(t, tc.succeeded, st.Metadata.SucceededKeys)
			require.Equal(t, tc.failed, st.Metadata.FailedKeys)
			require.Equal(t, tc.aborted, st.Metadata.AbortedKeys)
			for jobID, reason := range tc.failedReasons {
				require.Equal(t, reason, st.Metadata.FailedReasons[jobID], "job %d", jobID)
			}
			for jobID, reason := range tc.abortedReasons {
				require.Equal(t, reason, st.Metadata.AbortedReasons[jobID], "job %d", jobID)
			}
		})
	}
}

func TestSplitLanes(t *testing.T) {
	ids := func(lanes [][]*hpEvent) [][]int64 {
		return lo.Map(lanes, func(lane []*hpEvent, _ int) []int64 {
			return lo.Map(lane, func(e *hpEvent, _ int) int64 { return e.jobID })
		})
	}
	events := func(ids ...int64) []*hpEvent {
		return lo.Map(ids, func(id int64, _ int) *hpEvent { return newTestDataEvent(t, id, nil) })
	}
	require.Equal(t, [][]int64{{1, 2, 3}, {4, 5, 6}, {7, 8, 9, 10}}, ids(splitLanes(events(jobIDRange(1, 10)...), 3)))
	require.Equal(t, [][]int64{{1, 2, 3, 4}}, ids(splitLanes(events(1, 2, 3, 4), 1)))
	require.Equal(t, [][]int64{{1}, {2}}, ids(splitLanes(events(1, 2), 5)), "no more lanes than events")
	require.Equal(t, [][]int64{{1, 2, 2}, {3}}, ids(splitLanes(events(1, 2, 2, 3), 2)), "a job ID stays in one lane")
	require.Equal(t, [][]int64{{1, 1, 1, 1, 1, 1, 1}, {2, 3}}, ids(splitLanes(events(1, 1, 1, 1, 1, 1, 1, 2, 3), 3)),
		"a job ID running past the next lane's boundary")
	require.Empty(t, splitLanes(nil, 3))

	t.Run("appending to a lane never writes into the next", func(t *testing.T) {
		lanes := splitLanes(events(1, 2, 3, 4), 2)
		_ = append(lanes[0], newTestDataEvent(t, 99, nil))
		require.Equal(t, int64(3), lanes[1][0].jobID)
	})
}

func TestManagerV2_laneCount(t *testing.T) {
	m := newTestManagerV2(t, newFakeHP(), newFakeWarehouse(), stats.NOP, nil, withLaneChunkBytes(1000))
	info := func(events, rawBytes int) *uploadInfo {
		return &uploadInfo{hpEvents: make([]*hpEvent, events), rawBytes: rawBytes}
	}
	require.Equal(t, 1, m.laneCount(4, info(100, 1000), 0), "fits a chunk")
	require.Equal(t, 2, m.laneCount(4, info(100, 1001), 0))
	require.Equal(t, 4, m.laneCount(4, info(100, 10_000), 0), "at most channelsPerTable")
	require.Equal(t, 1, m.laneCount(1, info(100, 10_000), 0))
	require.Equal(t, 1, m.laneCount(4, info(1, 10_000), 0), "one event")
}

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
		// The last append's outcome is unknown and the reopen failed: rows up to offset 7 stay pending.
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
	for _, tc := range []struct {
		name     string
		info     *importInfo // nil for jobs up to 300
		rej      rejection
		rejected bool
		aborted  *failedJobIds
	}{
		{name: "nothing rejected", rej: rejection{}},
		{name: "rejected after the import", rej: rejection{rows: 1, lastOffset: "500"}},
		{name: "rejected in the last append: every job", rej: rejection{rows: 1, lastOffset: "300"}, rejected: true},
		{name: "rejected in an earlier append: the jobs up to it", rej: rejection{rows: 5, lastOffset: "200"}, rejected: true, aborted: &failedJobIds{Start: fromFirstJob, End: 200}},
		{name: "rejected before the import's first job: none of its jobs", rej: rejection{rows: 1, lastOffset: "-5"}, rejected: true, aborted: &failedJobIds{Start: fromFirstJob, End: -5}},
		{name: "unparsable offset", rej: rejection{rows: 1, lastOffset: "x"}},
		{name: "discards are never aborted", info: &importInfo{Table: discardsTable(), Offset: "3"}, rej: rejection{rows: 1, lastOffset: "2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := cmp.Or(tc.info, &importInfo{Table: "TRACKS", Offset: "300", Count: 60})
			rejected, aborted := rejectedRange(tc.rej, info)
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

// T0-T1 can't be reopened, T2-T3 commit just before their reopen, T4-T5 have nothing committed.
func TestManagerV2_recoverFailedImports(t *testing.T) {
	const concurrency = 4
	h := newHPTest(t, confWith(map[string]any{"SnowpipeStreaming.HP.pollConcurrency": concurrency}))
	b := h.send(lo.Times(6, func(i int) testEvent { return tableEvent(fmt.Sprintf("T%d", i), int64(i+1)) })...)

	opens := map[string]int{} // by pipe; openErr runs under the fake's lock
	group := func(ref restapi.ChannelRef) int { return int(ref.Pipe[1]-'0') / 2 }
	h.api.openErr = func(ref restapi.ChannelRef) error {
		opens[ref.Pipe]++
		switch group(ref) {
		case 0:
			return errors.New("connection reset")
		case 1:
			ch := h.api.channels[h.api.key(ref)]
			h.api.commitN(ch, len(ch.pending))
		}
		return nil
	}
	h.api.openGate = newConcurrencyGate(concurrency)
	h.m = h.restart()
	require.True(t, h.poll(b).InProgress, "the imports of the channels that couldn't be reopened may still commit")
	require.EqualValues(t, concurrency, h.api.openGate.max.Load(), "up to pollConcurrency reopens at a time")
	kept := lo.Map(lo.Keys(h.m.state.channels), func(key channelKey, _ int) string { return key.table })
	require.ElementsMatch(t, []string{"T2", "T3", "T4", "T5"}, kept, "channels reopened are kept; those that couldn't be are forgotten")

	// The next poll reopens the channels that couldn't be, and settles the batch.
	h.api.openErr = func(ref restapi.ChannelRef) error { opens[ref.Pipe]++; return nil }
	res := h.poll(b)
	require.True(t, res.HasFailed)
	for pipe, n := range opens {
		require.Equal(t, lo.Ternary(pipe < "T2", 2, 1), n, pipe)
	}
	failed := lo.Filter(polledImports(t, res), func(info *importInfo, _ int) bool { return info.Failed })
	require.ElementsMatch(t, []string{"T0", "T1", "T4", "T5"}, lo.Map(failed, func(info *importInfo, _ int) string { return info.Table }),
		"imports committed before their reopen succeed")
	for _, info := range failed {
		require.Nil(t, info.FailedJobIds, "%s: nothing of it committed", info.Table)
	}
}

// Unreopenable imports may still commit, so they fail only after twice the stuck threshold.
func TestManagerV2_Poll_unreadableStatuses(t *testing.T) {
	failsOnceTwiceStuck := func(t *testing.T, h *hpTest, b *sentBatch) common.PollStatusResponse {
		t.Helper()
		require.True(t, h.poll(b).InProgress, "its rows may still commit")
		h.advance(16 * time.Minute)
		require.True(t, h.poll(b).InProgress, "past the stuck threshold, still waiting")
		h.advance(15 * time.Minute)
		res := h.poll(b)
		require.False(t, res.InProgress, "past twice the stuck threshold")
		require.True(t, res.HasFailed)
		require.Empty(t, h.m.state.polled, "the batch settled")
		require.Len(t, polledImports(t, res), 1)
		return res
	}

	// unreopenable loses the channel's rows (e.g. the table was replaced), and fails its reopen with the status.
	unreopenable := func(status int) func(h *hpTest) {
		return func(h *hpTest) {
			h.api.loseUncommitted()
			h.m.state.channels[firstLane("TRACKS")].appendedOffset = ""
			h.api.openErr = func(restapi.ChannelRef) error {
				return &restapi.APIError{StatusCode: status, Code: "390144"}
			}
		}
	}
	for _, tc := range []struct {
		name     string
		setup    func(h *hpTest)
		reason   string
		noReopen bool
	}{
		{
			name: "with no client at all after a restart", reason: "creating snowflake client", noReopen: true,
			setup: func(h *hpTest) {
				h.m = h.restart(withAPIFactory(func(hpCredentials) (hpAPI, error) { return nil, errors.New("invalid key") }))
			},
		},
		{name: "with a channel whose reopen fails with status 403", setup: unreopenable(http.StatusForbidden), reason: "snowflake responded with status 403"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHPTest(t, nil)
			b := h.send(track(1))
			tc.setup(h)
			res := failsOnceTwiceStuck(t, h, b)
			require.Contains(t, res.FailedJobParameters, tc.reason)
			require.NotContains(t, res.FailedJobParameters, "secret", "identifiers only")
			if tc.noReopen {
				require.Len(t, h.api.opened, 1, "there is no client to reopen with")
			}
		})
	}
}

type recordingManager struct {
	name  string
	calls *[]string
}

func (r recordingManager) record(call string) { *r.calls = append(*r.calls, r.name+"."+call) }

func (r recordingManager) Transform(*jobsdb.JobT) (string, error) {
	r.record("Transform")
	return "", nil
}

func (r recordingManager) Upload(context.Context, *common.AsyncUploadInput) common.AsyncUploadOutput {
	r.record("Upload")
	return common.AsyncUploadOutput{}
}

func (r recordingManager) Poll(context.Context, common.AsyncPoll) common.PollStatusResponse {
	r.record("Poll")
	return common.PollStatusResponse{}
}

func (r recordingManager) GetUploadStats(common.GetUploadStatsInput) common.GetUploadStatsResponse {
	r.record("GetUploadStats")
	return common.GetUploadStatsResponse{}
}

func TestDispatcher(t *testing.T) {
	ctx := context.Background()
	const (
		dest   = "SnowpipeStreaming.dest-1.highPerformance.enabled"
		ws     = "SnowpipeStreaming.ws-1.highPerformance.enabled"
		global = "SnowpipeStreaming.highPerformance.enabled"
	)
	transform := func(d *Dispatcher) { _, _ = d.Transform(&jobsdb.JobT{}) }
	upload := func(d *Dispatcher) { d.Upload(ctx, &common.AsyncUploadInput{}) }
	for _, tc := range []struct {
		name     string
		settings map[string]any
		call     func(d *Dispatcher)
		want     string
	}{
		{name: "batch file lines are written for the classic path by default", call: transform, want: "v1.Transform"},
		{name: "batch file lines follow the flag, as uploads do", settings: map[string]any{dest: true}, call: transform, want: "v2.Transform"},
		{name: "uploads take the classic path by default", call: upload, want: "v1.Upload"},
		{name: "the destination setting selects the high-performance path", settings: map[string]any{dest: true}, call: upload, want: "v2.Upload"},
		{name: "the workspace setting wins over the global one", settings: map[string]any{global: true, ws: false}, call: upload, want: "v1.Upload"},
		{name: "the destination setting wins over the workspace one", settings: map[string]any{ws: true, dest: false}, call: upload, want: "v1.Upload"},
		// Polls follow the imports' version, not the flag.
		{name: "imports of no version are polled on the classic path", want: "v1.Poll", call: func(d *Dispatcher) {
			d.Poll(ctx, common.AsyncPoll{ImportId: `[{"channelId":"c","offset":"1","table":"T"}]`})
		}},
		{name: "imports of version 2 are polled on the high-performance path", want: "v2.Poll", call: func(d *Dispatcher) {
			d.Poll(ctx, common.AsyncPoll{ImportId: `[{"channelId":"c","offset":"1","table":"T","version":2}]`})
		}},
		{name: "upload stats of version 2 are read on the high-performance path", want: "v2.GetUploadStats", call: func(d *Dispatcher) {
			d.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: `[{"table":"T","version":2}]`})
		}},
		{name: "upload stats of no version are read on the classic path", want: "v1.GetUploadStats", call: func(d *Dispatcher) {
			d.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: `[{"table":"T"}]`})
		}},
		// The classic manager reports input it can't read.
		{name: "an import ID that isn't JSON is polled on the classic path", want: "v1.Poll", call: func(d *Dispatcher) {
			d.Poll(ctx, common.AsyncPoll{ImportId: `{not json`})
		}},
		{name: "an empty list of imports is polled on the classic path", want: "v1.Poll", call: func(d *Dispatcher) {
			d.Poll(ctx, common.AsyncPoll{ImportId: `[]`})
		}},
		{name: "imports polled after the flag was turned off still go to the high-performance path", settings: map[string]any{dest: false}, want: "v2.Poll", call: func(d *Dispatcher) {
			d.Poll(ctx, common.AsyncPoll{ImportId: `[{"channelId":"c","offset":"1","table":"T","version":2}]`})
		}},
		{name: "imports polled after the flag was turned on still go to the classic path", settings: map[string]any{dest: true}, want: "v1.Poll", call: func(d *Dispatcher) {
			d.Poll(ctx, common.AsyncPoll{ImportId: `[{"channelId":"c","offset":"1","table":"T"}]`})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, conf, calls := newRecordingDispatcher(t)
			for key, value := range tc.settings {
				conf.Set(key, value) // after the manager is built: the setting is reloadable
			}
			tc.call(d)
			require.Equal(t, []string{tc.want}, *calls)
		})
	}

	t.Run("imports of mixed versions are refused by Poll and GetUploadStats, without calling either path", func(t *testing.T) {
		d, _, calls := newRecordingDispatcher(t)
		const mixed = `[{"channelId":"c","offset":"1","table":"T"},{"channelId":"c","offset":"2","table":"U","version":2}]`
		require.Equal(t, common.PollStatusResponse{
			StatusCode: http.StatusBadRequest, Complete: true, HasFailed: true, Error: "imports of mixed versions: 0 and 2",
		}, d.Poll(ctx, common.AsyncPoll{ImportId: mixed}))
		require.Equal(t, common.GetUploadStatsResponse{
			StatusCode: http.StatusBadRequest, Error: "imports of mixed versions: 0 and 2",
		}, d.GetUploadStats(common.GetUploadStatsInput{FailedJobParameters: mixed}))
		require.Empty(t, *calls)
	})
}

func newRecordingDispatcher(t *testing.T) (*Dispatcher, *config.Config, *[]string) {
	t.Helper()
	conf := config.New()
	d, ok := NewManager(conf, logger.NOP, stats.NOP, testHPDestination).(*Dispatcher)
	require.True(t, ok)
	calls := &[]string{}
	d.v1 = recordingManager{name: "v1", calls: calls}
	d.v2 = recordingManager{name: "v2", calls: calls}
	return d, conf, calls
}

func TestNamespaceSchemaRead(t *testing.T) {
	// existing returns a manager on a warehouse that already has the batch's tables, as on a pod that restarts.
	existing := func(t *testing.T) *hpTest {
		h := newHPTest(t, nil)
		h.wh.tables["TRACKS"], h.wh.tables["PAGES"], h.wh.tables["SCREENS"] = trackSchema(), trackSchema(), trackSchema()
		return h
	}
	send := func(t *testing.T, h *hpTest, first int64) {
		t.Helper()
		b := h.send(tableEvent("TRACKS", first), tableEvent("PAGES", first+1), tableEvent("SCREENS", first+2))
		require.ElementsMatch(t, b.jobIDs, b.out.ImportingJobIDs)
	}

	t.Run("a cold pod reads the whole namespace once, and again only once the TTL expires", func(t *testing.T) {
		h := existing(t)
		send(t, h, 1)
		h.advance(50 * time.Minute)
		send(t, h, 10)
		require.Equal(t, 1, h.wh.namespaceReads)
		h.advance(20 * time.Minute)
		send(t, h, 20)
		require.Equal(t, 2, h.wh.namespaceReads)
		require.Zero(t, h.wh.columnReads, "every table came from the namespace read")
	})

	for _, tc := range []struct {
		name        string
		setup       func(wh *fakeWarehouse)
		columnReads int
	}{
		{name: "SHOW COLUMNS at its row limit", setup: func(wh *fakeWarehouse) { wh.truncateNamespace = true }, columnReads: 3},
		{name: "a namespace that can't be read", setup: func(wh *fakeWarehouse) { wh.namespaceErr = errors.New("connection reset") }, columnReads: 3},
	} {
		t.Run(tc.name+" is replaced by reading the batch's tables, cached until the TTL", func(t *testing.T) {
			h := existing(t)
			tc.setup(h.wh)
			send(t, h, 1)
			require.Equal(t, tc.columnReads, h.wh.columnReads, "each table once")
			send(t, h, 10)
			require.Equal(t, tc.columnReads, h.wh.columnReads)
			require.Equal(t, 1, h.wh.namespaceReads)
		})
	}

	t.Run("a table the namespace read didn't have is created and read on its own", func(t *testing.T) {
		h := existing(t)
		b := h.send(tableEvent("TRACKS", 1), tableEvent("SIGNUPS", 2))
		require.ElementsMatch(t, b.jobIDs, b.out.ImportingJobIDs)
		require.Contains(t, h.wh.tables, "SIGNUPS")
		require.Equal(t, 2, h.wh.columnReads, "SIGNUPS: not found, then read after creating it")
	})
}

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
	tables, err := scanShowColumnsByTable(rows)
	require.NoError(t, err)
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
		// The Iceberg table manager's types: number(10,0), number(19,0), double, varchar (also json), timestamp_ntz(6).
		`{"type":"FIXED","precision":10,"scale":0,"nullable":true}`: "int",
		`{"type":"FIXED","precision":19,"scale":0,"nullable":true}`: "int",
		`{"type":"TEXT","length":134217728,"nullable":true}`:        "string",
		`{"type":"TIMESTAMP_NTZ","precision":0,"scale":6}`:          "datetime",
		// Not mapped.
		`{"type":"GEOGRAPHY"}`: "",
		`not json`:             "",
	} {
		got, ok := normaliseShowColumnsType(in)
		require.Equal(t, want != "", ok, in)
		require.Equal(t, want, got, in)
	}
}

func TestIsObjectNotFound(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		notFound bool
	}{
		{name: "a missing object, wrapped", err: fmt.Errorf("showing columns: %w", &gosnowflake.SnowflakeError{Number: 2003, Message: "Table does not exist or not authorized."}), notFound: true},
		{name: "390201 is an authentication error", err: &gosnowflake.SnowflakeError{Number: gosnowflake.ErrObjectNotExistOrAuthorized}},
		{name: "only the typed error counts", err: errors.New("002003 does not exist or not authorized")},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.notFound, isObjectNotFound(tc.err)) })
	}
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

func TestIsAuthError(t *testing.T) {
	apiErr := func(status int, code string) error { return &restapi.APIError{StatusCode: status, Code: code} }
	for _, tc := range []struct {
		name    string
		err     error
		refused bool
	}{
		{name: "a 401 the client couldn't fix by refreshing its token", err: apiErr(http.StatusUnauthorized, ""), refused: true},
		{name: "a 403", err: apiErr(http.StatusForbidden, ""), refused: true},
		{name: "a missing schema may not be visible yet right after it was created", err: apiErr(http.StatusNotFound, restapi.CodeSchemaDoesNotExist)},
		{name: "an open in progress", err: apiErr(http.StatusConflict, restapi.CodeOpenChannelInProgress)},
		{name: "uncommitted data", err: apiErr(http.StatusBadRequest, "ERR_CHANNEL_HAS_UNCOMMITTED_DATA")},
		{name: "other 400s are retried", err: apiErr(http.StatusBadRequest, "ERR_SOMETHING")},
		{name: "a 503", err: apiErr(http.StatusServiceUnavailable, "")},
		{name: "a network error", err: errors.New("connection reset")},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.refused, isAuthError(tc.err)) })
	}
}

func TestIsConnectionRejected(t *testing.T) {
	badKey := &gosnowflake.SnowflakeError{Number: 390144, SQLState: gosnowflake.SQLStateConnectionRejected}
	// gosnowflake sets 08004 on a login failed on HTTP 429 or 500 too: the SQL state alone isn't a refusal.
	failedLogin := &gosnowflake.SnowflakeError{Number: gosnowflake.ErrFailedToAuth, SQLState: gosnowflake.SQLStateConnectionRejected}
	wrapped := func(err error) error { return fmt.Errorf("SF: snowflake alter session error : (%w)", err) }
	for _, tc := range []struct {
		name     string
		err      error
		rejected bool
	}{
		{name: "role doesn't exist", err: wrapped(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrRoleNotExist, SQLState: gosnowflake.SQLStateConnectionRejected}), rejected: true},
		{name: "database or warehouse", err: wrapped(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrObjectNotExistOrAuthorized}), rejected: true},
		{name: "login refused", err: wrapped(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrCodeFailedToConnect, SQLState: gosnowflake.SQLStateConnectionRejected}), rejected: true},
		// Authentication failures: Snowflake answers the login with HTTP 200 and success false.
		{name: "bad key", err: wrapped(badKey), rejected: true},
		{name: "an expired key-pair JWT", err: wrapped(&gosnowflake.SnowflakeError{Number: 394301, SQLState: gosnowflake.SQLStateConnectionRejected}), rejected: true},
		{name: "a public key fingerprint mismatch", err: wrapped(&gosnowflake.SnowflakeError{Number: 394304, SQLState: gosnowflake.SQLStateConnectionRejected}), rejected: true},
		{name: "a login failed on HTTP 429 or 500 is retried", err: failedLogin},
		{name: "a login failed on HTTP 502, 503 or 504 is retried", err: wrapped(&gosnowflake.SnowflakeError{Number: gosnowflake.ErrCodeServiceUnavailable, SQLState: gosnowflake.SQLStateConnectionWasNotEstablished})},
		{name: "a missing table is not a rejected connection", err: &gosnowflake.SnowflakeError{Number: 2003, SQLState: "42S02"}},
		{name: "network errors are retried", err: errors.New("dial tcp: i/o timeout")},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.rejected, isConnectionRejected(tc.err)) })
	}

	// Through a session: a bad key aborts the batch, a login failed on HTTP 429 or 5xx fails it, to be retried.
	for _, tc := range []struct {
		name     string
		loginErr error
		aborts   bool
	}{
		{name: "a session whose login is refused for a bad key aborts", loginErr: badKey, aborts: true},
		{name: "a session whose login failed on HTTP 429 or 500 fails for a retry", loginErr: failedLogin},
		{name: "a session whose login failed on HTTP 503 fails for a retry", loginErr: &gosnowflake.SnowflakeError{Number: gosnowflake.ErrCodeServiceUnavailable, SQLState: gosnowflake.SQLStateConnectionWasNotEstablished}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			session := &snowflakeSession{namespace: "NS", connect: func(context.Context) (*snowflake.Snowflake, error) {
				return nil, fmt.Errorf("setting up snowflake: %w", tc.loginErr)
			}}
			_, err := session.Columns(context.Background(), "T")
			require.Equal(t, tc.aborts, errors.Is(err, errAbort))
		})
	}

	t.Run("a failed connect is remembered for the session, so the other tables don't connect again", func(t *testing.T) {
		var connects int
		session := &snowflakeSession{namespace: "NS", connect: func(context.Context) (*snowflake.Snowflake, error) {
			connects++
			return nil, errors.New("dial tcp: i/o timeout")
		}}
		_, err := session.Columns(context.Background(), "T1")
		require.Error(t, err)
		require.Error(t, session.CreateTable(context.Background(), "T2", whutils.ModelTableSchema{"ID": "string"}))
		_, err = session.Columns(context.Background(), "T3")
		require.Error(t, err)
		require.Equal(t, 1, connects)
	})
}

func TestManagerV2Transform(t *testing.T) {
	m := newReadManager()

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
		t.Run("takes the classic path: "+tc.name, func(t *testing.T) {
			line, err := m.Transform(&jobsdb.JobT{JobID: 9, EventPayload: []byte(tc.payload)})
			old, oldErr := common.GetMarshalledData(tc.payload, 9)
			require.Equal(t, old, line)
			require.Equal(t, oldErr != nil, err != nil)
		})
	}
}

// A job's payload as the transformer produces it for Snowpipe Streaming.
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

func TestHPRows(t *testing.T) {
	t.Run("values of a column of a type we can't map are sent as they are, not discarded, as classic sends them", func(t *testing.T) {
		events := testHPEvents(t, "T", map[string]string{"G": "string", "N": "int"}, 1, []map[string]any{{"G": "POINT(1 2)", "N": 1}})
		info := &uploadInfo{tableName: "T", hpEvents: events, uuidTS: testUUIDTS}
		require.Empty(t, newReadManager().prepareEvents(info, whutils.ModelTableSchema{"G": unsupportedDataType, "N": "int"}))
		row, err := info.rows.build(nil, events[0], nil)
		require.NoError(t, err)
		require.Equal(t, `{"G":"POINT(1 2)","N":1}`, string(row))
	})

	t.Run("a discard has the event's id and received_at as converted, whatever the order of its columns", func(t *testing.T) {
		m, info := readLine(t, hpLine("T", `{"ID":"int","RECEIVED_AT":"datetime","A":"string","Z":"string"}`, `{"ID":7,"RECEIVED_AT":"2026-12-10T09:00:00.000Z","A":"x","Z":"y"}`, 1))
		discards := m.prepareEvents(info, whutils.ModelTableSchema{"ID": "string", "RECEIVED_AT": "datetime", "A": "int", "Z": "int"})
		require.Len(t, discards, 2)
		require.Equal(t, []string{"A", "Z"}, []string{discards[0].columnName, discards[1].columnName}, "in the order of their columns")
		for _, d := range discards {
			require.Equal(t, "7", d.rowID, "the id converted to the table's string column")
			require.Equal(t, "2026-12-10T09:00:00.000Z", d.receivedAt)
		}
	})

	// As on decoded events: converting it would fail on a value of no type.
	t.Run("a null value of a column of another type is neither converted nor discarded", func(t *testing.T) {
		// Between int and float: A is null, Z absent, B a bigint column that is null.
		m, info := readLine(t, hpLine("T", `{"ID":"string","RECEIVED_AT":"datetime","A":"float","B":"float","Z":"int"}`, `{"A":null,"B":null,"ID":"7","RECEIVED_AT":"2026-12-10T09:00:00.000Z"}`, 1))
		discards := m.prepareEvents(info, whutils.ModelTableSchema{"ID": "string", "RECEIVED_AT": "datetime", "A": "int", "B": "bigint", "Z": "float"})
		require.Empty(t, discards, "a null value isn't converted, so it isn't discarded")
		row, err := info.rows.build(nil, info.hpEvents[0], nil)
		require.NoError(t, err)
		require.JSONEq(t, `{"A":null,"B":null,"ID":"7","RECEIVED_AT":"2026-12-10T09:00:00.000Z"}`, string(row), "Z stays absent")
	})

	t.Run("an event with a value that can't be decoded is aborted alone: no discards, no row, a fixed error", func(t *testing.T) {
		events := testHPEvents(t, "T", map[string]string{"ID": "string", "N": "float", "S": "string"}, 1, []map[string]any{{"ID": "a"}, {"ID": "b"}})
		events[0].data = []byte(`{"ID":"a","N":1e400,"S":"x"}`)
		info := preparedInfo(t, newReadManager(), events)
		_, err := info.rows.build(nil, events[0], nil)
		require.ErrorIs(t, err, errUndecodableData)
		require.NotContains(t, err.Error(), "1e400", "a customer's value never reaches a job's error")
		row, err := info.rows.build(nil, events[1], nil)
		require.NoError(t, err)
		require.JSONEq(t, `{"ID":"b"}`, string(row))
	})
}

// The reference the HP rows are checked against: every event decoded up front, as the classic path does.

// refReadEvents reads the batch file's events as [Manager.eventsFromFile] does, uuid_ts set to uuidTS.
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
			if schema[column] == jsonDataType && e.Message.Metadata.Columns[column] == jsonDataType && jsonrs.Valid([]byte(v)) {
				e.Message.Data[column] = json.RawMessage(v)
			}
		}
	}
}

// refDiscards is [getDiscardedRecordsFromEvent], except that a null stays null, json columns aren't converted and arrays are left native for
// [refPrepareValuesHP] to prepare.
func refDiscards(e *event, schema whutils.ModelTableSchema, table, formattedTS string) []discardInfo {
	var discards []discardInfo
	for column, actualType := range e.Message.Metadata.Columns {
		expectedType, exists := schema[column]
		if !exists || actualType == expectedType || expectedType == jsonDataType {
			continue
		}
		value := e.Message.Data[column]
		if value == nil {
			continue
		}
		converted, err := slave.HandleSchemaChange(logger.NOP, expectedType, actualType, value)
		if err == nil {
			e.Message.Data[column] = converted
			continue
		}
		e.Message.Data[column] = nil
		rowID, idExists := e.Message.Data[whutils.ToProviderCase(whutils.SnowpipeStreaming, "id")]
		receivedAt, receivedAtExists := e.Message.Data[whutils.ToProviderCase(whutils.SnowpipeStreaming, "received_at")]
		if !idExists || !receivedAtExists {
			continue
		}
		discards = append(discards, discardInfo{
			tableName: table, columnName: column, columnValue: value, reason: err.Error(),
			uuidTS: formattedTS, rowID: rowID, receivedAt: receivedAt,
		})
	}
	return discards
}

// refPrepare returns the rows of a table's decoded events, nil for those that can't be marshalled, and their discards.
func refPrepare(events []*event, schema whutils.ModelTableSchema, table, formattedTS string) ([][]byte, []discardInfo) {
	var (
		rows     [][]byte
		discards []discardInfo
	)
	for _, e := range events {
		discards = append(discards, refDiscards(e, schema, table, formattedTS)...)
		refPrepareValuesHP(e, schema)
		row, err := jsonrs.Marshal(e.Message.Data)
		if err != nil {
			row = nil
		}
		rows = append(rows, row)
	}
	return rows, discards
}

// The event as classic decodes its line.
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

// Duplicate ids of a table's decoded events, counted the classic way.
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

// columns and data are raw JSON; empty leaves them out.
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

var readTime = time.Date(2026, 12, 10, 10, 0, 0, 123_000_000, time.UTC)

func newReadManager() *ManagerV2 {
	clock := func() time.Time { return readTime }
	m := &ManagerV2{base: &Manager{logger: logger.NOP}, logger: logger.NOP, now: clock}
	m.config.decodeConcurrency = config.SingleValueLoader(4)
	return m
}

// diffBatch builds each table's rows from a batch file of the lines both as the HP path does and with the reference,
// and requires the same rows (byte for byte, in order), discards (in any order), table schemas and duplicate ids.
func diffBatch(t *testing.T, lines []string, schemas map[string]whutils.ModelTableSchema) {
	t.Helper()
	path := writeFile(t, strings.Join(lines, "\n")+"\n")
	m := newReadManager()
	events, uuidTS, err := m.readBatch(path)
	require.NoError(t, err)
	require.Len(t, events, len(lines))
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
		require.Equal(t, refDuplicateIDs(refEvents), info.rows.duplicates, "duplicate ids of table %s", info.tableName)

		decoded := make(map[string]any) // reused, as lanes reuse it
		for i, e := range info.hpEvents {
			row, err := info.rows.build(nil, e, decoded)
			if wantRows[i] == nil {
				require.Error(t, err, "job %d", e.jobID)
				continue
			}
			require.NoError(t, err, "job %d", e.jobID)
			require.Equal(t, string(wantRows[i]), string(row), "row of job %d of table %s", e.jobID, info.tableName)
		}
	}
}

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

// rowCases cover every kind of value the HP path builds rows of. Their id and received_at columns are never converted:
// the reference converts columns in map order, so a discard could get them before or after (see TestHPRows).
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
			name: "empty data, and absent, null or empty columns", schema: values,
			events: []rowEvent{
				{columns: `{"S":"string"}`, data: `{}`},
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
			diffBatch(t, lines, map[string]whutils.ModelTableSchema{"T": c.schema})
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
		diffBatch(t, lines, map[string]whutils.ModelTableSchema{
			"A": {"ID": "string", "N": "int"},
			"B": {"ID": "string", "UUID_TS": "datetime"},
			"C": {"ID": "json"},
		})
	})
}

// readLine reads a batch file of the one line with a [newReadManager], and returns the manager and the line's table.
func readLine(t *testing.T, line string) (*ManagerV2, *uploadInfo) {
	t.Helper()
	m := newReadManager()
	events, uuidTS, err := m.readBatch(writeFile(t, line+"\n"))
	require.NoError(t, err)
	return m, tablesToSend(events, uuidTS)[0]
}

func TestReadBatch(t *testing.T) {
	for _, concurrency := range []int{1, 4} {
		t.Run(fmt.Sprintf("decoding on %d goroutines", concurrency), func(t *testing.T) {
			m := newReadManager()
			m.config.decodeConcurrency = config.SingleValueLoader(concurrency)
			read := func(t *testing.T, content string) ([]*hpEvent, error) {
				t.Helper()
				events, _, err := m.readBatch(writeFile(t, content))
				return events, err
			}
			t.Run("lines as a scanner splits them", func(t *testing.T) {
				events, err := read(t, hpLine("T", `{"A":"int"}`, `{"A":1}`, 1)+"\r\n"+hpLine("U", "", `{"B":2}`, 2)+"\n"+hpLine("T", `{"A":"int"}`, `{}`, 3))
				require.NoError(t, err)
				require.Len(t, events, 3)
				require.Equal(t, []int64{1, 2, 3}, lo.Map(events, func(e *hpEvent, _ int) int64 { return e.jobID }))
				require.Equal(t, []string{"T", "U", "T"}, lo.Map(events, func(e *hpEvent, _ int) string { return e.table }))
				require.Equal(t, `{"A":1}`, string(events[0].data))
				require.Equal(t, len(hpLine("T", `{"A":"int"}`, `{"A":1}`, 1))+2, events[0].lineBytes, "the line as read, its \\r\\n included")
				require.Same(t, events[0].columns, events[2].columns, "the same columns are shared")
				require.Nil(t, events[1].columns)
				require.Equal(t, `{}`, string(events[2].data))
			})
			t.Run("lines longer than a chunk, among many chunks", func(t *testing.T) {
				big := strings.Repeat("x", int(chunkBytes)+1000)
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
					require.Equal(t, len(lines[i])+1, e.lineBytes)
				}
				require.Len(t, events[7].data, len(big)+8)
			})
			t.Run("columns by name, as decoding them into a map returns them, their names shared", func(t *testing.T) {
				events, err := read(t, hpLine("T", `{"B":"string","A":"int","B":"float"}`, `{}`, 1)+"\n"+hpLine("T", `{"A":"int","C":"string"}`, `{}`, 2))
				require.NoError(t, err)
				require.Equal(t, []columnType{{name: "A", typ: "int"}, {name: "B", typ: "float"}}, events[0].columns.columns, "the last of the same name")
				require.Equal(t, []columnType{{name: "A", typ: "int"}, {name: "C", typ: "string"}}, events[1].columns.columns)
				require.Same(t, unsafe.StringData(events[0].columns.columns[0].name), unsafe.StringData(events[1].columns.columns[0].name),
					"the columns read by a decoder share their names")
			})
			t.Run("data that is absent, null or not an object fails the batch, as on classic", func(t *testing.T) {
				for _, data := range []string{`[1]`, `null`, ""} {
					_, err := read(t, hpLine("T", `{"A":"float"}`, `{"A":1}`, 1)+"\n"+hpLine("T", `{"A":"float"}`, data, 2)+"\n")
					require.Error(t, err, data)
				}
			})
			t.Run("a value out of range fails its event alone, when its row is built", func(t *testing.T) {
				events, err := read(t, hpLine("T", `{"A":"float"}`, `{"A":1e400,"B":1}`, 1)+"\n"+hpLine("T", `{"A":"float"}`, `{"A":1}`, 2)+"\n")
				require.NoError(t, err)
				rows := newHPRows(nil, "")
				_, err = rows.build(nil, events[0], nil)
				require.ErrorIs(t, err, errUndecodableData)
				for _, e := range events[1:] {
					_, err := rows.build(nil, e, nil)
					require.NoError(t, err)
				}
			})
			t.Run("a missing file or a line the classic path can't read either fails the batch", func(t *testing.T) {
				_, _, err := m.readBatch(filepath.Join(t.TempDir(), "none"))
				require.Error(t, err)
				for _, content := range []string{
					`{"message":` + "\n",
					hpLine("T", "", `{}`, 1) + "\n\n" + hpLine("T", "", `{}`, 2) + "\n", // an empty line
					hpLine("T", `{"A":1}`, `{}`, 1) + "\n",
					`{"metadata":{"job_id":1.5}}` + "\n",
					`{"message":{"metadata":{"table":1}}}` + "\n",
				} {
					_, err := read(t, content)
					require.Error(t, err, content)
				}
			})
		})
	}
}

func TestPrepareValueHP(t *testing.T) {
	for _, c := range []struct {
		name              string
		in                any
		isJSON, typedJSON bool
		want              any
	}{
		{name: "a JSON object string in a json column is sent as JSON", in: `{"a":{"b":[1,"x",null]}}`, isJSON: true, typedJSON: true, want: json.RawMessage(`{"a":{"b":[1,"x",null]}}`)},
		{name: "a JSON array string in a json column is sent as JSON", in: `[1,{"k":"v"}]`, isJSON: true, typedJSON: true, want: json.RawMessage(`[1,{"k":"v"}]`)},
		{name: "a JSON number string in a json column is sent as a number", in: `5`, isJSON: true, typedJSON: true, want: json.RawMessage(`5`)},
		{name: "a JSON string in a json column is sent as a string", in: `"abc"`, isJSON: true, typedJSON: true, want: json.RawMessage(`"abc"`)},
		{name: "text that isn't JSON in a json column stays text", in: `{"a":`, isJSON: true, typedJSON: true, want: `{"a":`},
		{name: "a string typed string in a json column stays a string, though it is a JSON number", in: `123`, isJSON: true, want: `123`},
		{name: "a string typed string in a json column stays a string, though it is a JSON boolean", in: `true`, isJSON: true, want: `true`},
		{name: "a string typed string in a json column stays a string, though it is a JSON object", in: `{"a":1}`, isJSON: true, want: `{"a":1}`},
		{name: "a JSON string in another column stays text", in: `{"a":1}`, want: `{"a":1}`},
		{name: "an array in a json column is sent as it is", in: []any{"a"}, isJSON: true, want: []any{"a"}},
		{name: "an array in another column is sent as JSON text", in: []any{"a", "b"}, want: `["a","b"]`},
		{name: "a number is sent as it is", in: 1.5, isJSON: true, want: 1.5},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, prepareValueHP(c.in, c.isJSON, c.typedJSON))
		})
	}
}

func TestManagerV2_createTable(t *testing.T) {
	m := &ManagerV2{logger: logger.NOP}
	schema := whutils.ModelTableSchema{"ID": "string"}
	t.Run("a missing schema is created, then the table", func(t *testing.T) {
		w := newFakeWarehouse()
		w.schemaMissing = true
		require.NoError(t, m.createTable(context.Background(), w, "TRACKS", schema))
		require.Equal(t, 1, w.schemasCreated)
		require.Equal(t, schema, w.tables["TRACKS"])
	})
	t.Run("any other failure doesn't create the schema; a permanent one aborts", func(t *testing.T) {
		w := newFakeWarehouse()
		w.createTableErr = &gosnowflake.SnowflakeError{Number: 3001, SQLState: "42501"}
		err := m.createTable(context.Background(), w, "TRACKS", schema)
		require.ErrorIs(t, err, errAbort)
		require.Zero(t, w.schemasCreated)
	})
}

func TestManagerV2Preflight(t *testing.T) {
	ctx := context.Background()
	dnsErr := fmt.Errorf("sending hostname request: %w", &net.DNSError{Err: "no such host", Name: "xy12345.snowflakecomputing.com", IsNotFound: true})

	for _, tc := range []struct {
		name    string
		table   string
		authErr error
		openErr error
		check   PreflightCheck // empty: passes
	}{
		{name: "the channel opens: every check passes", table: "tracks"},
		{name: "the discards table by default"},
		{name: "a refused key or role while getting the token is auth", authErr: fmt.Errorf("getting token: %w", &restapi.APIError{StatusCode: http.StatusBadRequest, RequestID: "req-1"}), check: PreflightAuth},
		{name: "a refused JWT while discovering the host is auth", authErr: fmt.Errorf("discovering ingest host: %w", &restapi.APIError{StatusCode: http.StatusUnauthorized}), check: PreflightAuth},
		{name: "a 403 while getting the token is auth, not grants", authErr: fmt.Errorf("getting token: %w", &restapi.APIError{StatusCode: http.StatusForbidden}), check: PreflightAuth},
		{name: "an unresolvable account is network", authErr: dnsErr, check: PreflightNetwork},
		{name: "a dial error is network", openErr: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, check: PreflightNetwork},
		{name: "a timeout is network", openErr: fmt.Errorf("sending request: %w", context.DeadlineExceeded), check: PreflightNetwork},
		{name: "a server error left after retries is network", openErr: &restapi.APIError{StatusCode: http.StatusServiceUnavailable}, check: PreflightNetwork},
		{name: "a 401 on the channel is auth", openErr: &restapi.APIError{StatusCode: http.StatusUnauthorized}, check: PreflightAuth},
		{name: "a 403 on the channel is grants", openErr: &restapi.APIError{StatusCode: http.StatusForbidden, Code: "ERR_ROLE_NOT_AUTHORIZED", RequestID: "req-2"}, check: PreflightGrants},
		{name: "a missing table is table", openErr: &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodeTableDoesNotExist}, check: PreflightTable},
		{name: "a missing pipe is table", openErr: &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodePipeDoesNotExist}, check: PreflightTable},
		{name: "a missing schema is table", openErr: &restapi.APIError{StatusCode: http.StatusNotFound, Code: restapi.CodeSchemaDoesNotExist}, check: PreflightTable},
		{name: "any other refusal is other", openErr: &restapi.APIError{StatusCode: http.StatusBadRequest, Code: "ERR_INVALID_REQUEST"}, check: PreflightOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHPTest(t, nil)
			h.api.authErr = tc.authErr
			h.api.openErr = func(restapi.ChannelRef) error { return tc.openErr }
			err := h.m.Preflight(ctx, tc.table)
			if tc.check == "" {
				require.NoError(t, err)
			} else {
				requirePreflightError(t, err, tc.check)
				require.ErrorContains(t, err, "pre-flight failed on "+string(tc.check))
			}
			if tc.authErr != nil {
				require.Empty(t, h.api.opened, "no channel is opened once authentication failed")
				return
			}
			table := lo.Ternary(tc.table == "", discardsTable(), "TRACKS")
			require.Equal(t, []restapi.ChannelRef{{PipeRef: restapi.DefaultPipe("DB", "RUDDER", table), Channel: "dest-1-preflight"}}, h.api.opened)
			require.Zero(t, h.api.appends, "no rows are sent")
			require.Empty(t, h.m.state.channels, "the manager's channels are left alone")
		})
	}

	t.Run("the pre-flight channel never resets a production channel", func(t *testing.T) {
		h := newHPTest(t, nil)
		b := h.send(track(1))
		requireUpload(t, b.out, b.jobIDs, nil, nil)
		opens := len(h.api.opened)

		require.NoError(t, h.m.Preflight(ctx, "tracks"))
		require.Len(t, h.api.opened, opens+1)
		require.Len(t, h.api.lane("TRACKS", 0).pending, 1, "the production channel's appended rows are kept")
		require.Contains(t, h.m.state.channels, firstLane("TRACKS"))
	})

	t.Run("a key that can't be parsed is auth", func(t *testing.T) {
		m := newTestManagerV2(t, nil, newFakeWarehouse(), stats.NOP, nil) // the real client: the fake key isn't PEM
		err := m.Preflight(ctx, "tracks")
		requirePreflightError(t, err, PreflightAuth)
		require.NotContains(t, err.Error(), "unused by the fake")
	})
}

func requirePreflightError(t *testing.T, err error, check PreflightCheck) {
	t.Helper()
	pfErr, ok := errors.AsType[*PreflightError](err)
	require.True(t, ok, "%v", err)
	require.Equal(t, check, pfErr.Check, "%v", err)
}
