package snowpipestreaming

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

var updateGolden = flag.Bool("update-golden", false, "rewrite testdata/hp_appends_golden.json from the current implementation")

// realisticTableEvents returns n track-like events of about 1 KB with varied fields, as prepareEvents leaves them:
// strings, numbers, booleans, nulls, native JSON for json columns and raw JSON for JSON strings in json columns.
// Job IDs start at firstJobID and increase by one.
func realisticTableEvents(n int, seed uint64, firstJobID int64) []*event {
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
	events := make([]*event, n)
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
			"PROPERTIES":  json.RawMessage(fmt.Sprintf(`{"sku":"SKU-%s","price":%.2f,"currency":"USD","quantity":%d,"category":%q}`, hexOf(8), r.Float64()*200, 1+r.IntN(5), paths[r.IntN(len(paths))])),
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
		events[i] = newTestDataEvent(firstJobID+int64(i), data)
	}
	return events
}

// incompressibleTableEvents returns n events whose payload is size random base64 characters: zstd shrinks them by about
// a quarter only, so a full chunk of them compresses above the 4 MB request limit.
func incompressibleTableEvents(n, size int, seed uint64, firstJobID int64) []*event {
	r := mrand.New(mrand.NewPCG(seed, ^seed))
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	events := make([]*event, n)
	for i := range events {
		b := make([]byte, size)
		for j := range b {
			b[j] = alphabet[r.IntN(len(alphabet))]
		}
		events[i] = newTestDataEvent(firstJobID+int64(i), map[string]any{"ID": "id-" + strconv.Itoa(i), "PAYLOAD": string(b)})
	}
	return events
}

func newTestDataEvent(jobID int64, data map[string]any) *event {
	e := &event{}
	e.Metadata.JobID = jobID
	e.Message.Metadata.Table = "TRACKS"
	e.Message.Data = data
	return e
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
	events      func() []*event
	failAt      int // the append that fails, from 1; 0 for none
	committed   func(appends []recordedAppend) *string
	reopenErr   error
}

func chunkScenarios() []chunkScenario {
	withUnmarshalable := func() []*event {
		events := realisticTableEvents(3000, 7, 1000)
		for _, i := range []int{0, 17, 1500, 2999} {
			events[i].Message.Data["REVENUE"] = math.NaN() // can't be encoded
		}
		return events
	}
	withOversized := func() []*event {
		events := realisticTableEvents(400, 11, 5000)
		big := incompressibleTableEvents(2, 6_000_000, 13, 0) // over 4 MB even compressed
		events[150].Message.Data["PAYLOAD"] = big[0].Message.Data["PAYLOAD"]
		events[390].Message.Data["PAYLOAD"] = big[1].Message.Data["PAYLOAD"]
		return events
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

// sendTable sends one table's events on a fresh channel, as Upload does once the table is prepared.
func sendTable(t testing.TB, m *ManagerV2, events []*event) sentRows {
	t.Helper()
	ch := &hpChannel{ref: restapi.ChannelRef{PipeRef: restapi.DefaultPipe("DB", "NS", "TRACKS"), Channel: "c"}, continuationToken: "t0"}
	info := &uploadInfo{tableName: "TRACKS", events: slices.Clone(events), jobIDs: jobIDsOf(events)}
	return m.sendRows(context.Background(), []*tableSend{newTableSend(m, info, ch)})[0]
}

// newChunkTestManager returns a manager that sends to api, compressing at most maxChunkRaw bytes per chunk attempt, or
// the configured default if maxChunkRaw is 0.
func newChunkTestManager(api hpAPI, maxChunkRaw int) *ManagerV2 {
	conf := config.New()
	conf.Set("INSTANCE_ID", "rudder-0")
	base := New(conf, logger.NOP, stats.NOP, testHPDestination)
	wh := newFakeWarehouse()
	opts := []hpOpt{
		withWarehouseSession(func(*destConfig) warehouseSession { return wh }),
		withState(newHPStates().get(testHPDestination.ID)),
	}
	if maxChunkRaw > 0 {
		opts = append(opts, withMaxChunkRawBytes(maxChunkRaw))
	}
	m := NewV2(conf, stats.NOP, testHPDestination, base, opts...)
	m.api = api
	return m
}

// newTableSend returns the send of a prepared table.
func newTableSend(m *ManagerV2, info *uploadInfo, ch *hpChannel) *tableSend {
	return &tableSend{info: info, ch: ch, log: m.tableLogger(info)}
}

func runChunkScenario(t *testing.T, sc chunkScenario) goldenOutcome {
	t.Helper()
	// A first pass with no failure tells which offsets the scenario's reopened channel reports.
	var committed *string
	if sc.committed != nil {
		probe := newRecordingAPI(t)
		sendTable(t, newChunkTestManager(probe, sc.maxChunkRaw), sc.events())
		committed = sc.committed(probe.appends)
	}
	api := newRecordingAPI(t)
	api.failAt, api.committed, api.reopenErr = sc.failAt, committed, sc.reopenErr
	sent := sendTable(t, newChunkTestManager(api, sc.maxChunkRaw), sc.events())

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
	)
	for i, a := range api.appends {
		require.NotEmpty(t, a.Rows)
		require.LessOrEqual(t, len(sentIDs)+len(a.Rows), len(toSend), "append %d holds rows that aren't to be sent", i)
		chunkEvents := toSend[len(sentIDs) : len(sentIDs)+len(a.Rows)]
		require.Equal(t, strconv.FormatInt(chunkEvents[0].Metadata.JobID, 10), a.Start, "append %d starts at its first row's job ID", i)
		require.Equal(t, strconv.FormatInt(chunkEvents[len(chunkEvents)-1].Metadata.JobID, 10), a.End, "append %d ends at its last row's job ID", i)
		for j, e := range chunkEvents {
			want, err := jsonrs.Marshal(e.Message.Data)
			require.NoError(t, err)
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
