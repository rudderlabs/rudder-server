package snowpipestreaming

import (
	"context"
	"encoding/json"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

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
		m := newTestManagerV2(t, nil, newFakeWarehouse(), stats.NOP, nil,
			withAPIFactory(func(hpCredentials) (hpAPI, error) { return api, nil }),
			withMaxChunkRawBytes(4<<10),
		)
		var events []testEvent
		for i := range 500 {
			events = append(events, track(int64(i+1)))
		}
		file, jobIDs := writeBatch(t, events...)
		out := upload(m, file, jobIDs)
		require.Len(t, out.ImportingJobIDs, len(jobIDs))
		require.Greater(t, len(api.bodies), 1, "the table is sent in several chunks")
		requireCollected(t, api.bodies, cycleEncoders, "a request body is still referenced, e.g. by the manager's state")
		require.Contains(t, m.state.channels, "TRACKS", "the state is still alive")
	})

	t.Run("the events aren't retained once their table is sent", func(t *testing.T) {
		m := newChunkTestManager(&discardingAPI{}, 4<<10)
		events := realisticTableEvents(500, 1, 1)
		pointers := make([]weak.Pointer[event], len(events))
		for i, e := range events {
			pointers[i] = weak.Make(e)
		}
		ch := &hpChannel{ref: restapi.ChannelRef{PipeRef: restapi.DefaultPipe("DB", "NS", "TRACKS"), Channel: "c"}, continuationToken: "t0"}
		info := &uploadInfo{tableName: "TRACKS", events: events, jobIDs: jobIDsOf(events)}
		res := m.sendRows(context.Background(), []*tableSend{newTableSend(m, info, ch)})
		require.Len(t, res[0].importingJobs, len(pointers))
		require.Nil(t, info.events)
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
	m := newChunkTestManager(&discardingAPI{}, 0)
	ch := &hpChannel{ref: restapi.ChannelRef{PipeRef: restapi.DefaultPipe("DB", "NS", "TRACKS"), Channel: "c"}, continuationToken: "t0"}
	events := realisticTableEvents(2000, 5, 1)
	info := &uploadInfo{tableName: "TRACKS", events: events, jobIDs: jobIDsOf(events)}
	m.sendRows(context.Background(), []*tableSend{newTableSend(m, info, ch)})
	require.InDelta(t, 0.15, ch.chunkRatio, 0.05, "about what realistic rows compress to")

	reopened, err := m.tableChannel(context.Background(), newFakeWarehouse(), &destConfig{Database: "OTHER", Namespace: "NS"}, "TRACKS", nil, ch)
	require.NoError(t, err)
	require.NotSame(t, ch, reopened)
	require.Equal(t, ch.chunkRatio, reopened.chunkRatio)
}

func TestDuplicateIDs(t *testing.T) {
	withID := func(id any) *event { return newTestDataEvent(1, map[string]any{"ID": id}) }
	noID := newTestDataEvent(2, map[string]any{"EVENT": "e"})

	t.Run("counts as the classic path does", func(t *testing.T) {
		events := []*event{
			withID("a"), withID("b"), withID("a"), withID("a"), noID, noID,
			withID(1.0), withID(1.0), withID("1"), withID(true), withID(true), withID(false), withID(nil), withID(nil),
		}
		require.Equal(t, 5, checkForDuplicateIDsInBatch(events))
		require.Equal(t, 5, duplicateIDs(events))
	})
	t.Run("JSON ids, which the classic path can't compare, are compared by their text or skipped", func(t *testing.T) {
		events := []*event{
			withID(json.RawMessage(`{"k":1}`)), withID(json.RawMessage(`{"k":1}`)), withID(`{"k":1}`),
			withID(map[string]any{"k": 1.0}), withID(map[string]any{"k": 1.0}), withID([]any{1.0}),
		}
		require.Equal(t, 1, duplicateIDs(events))
	})
	t.Run("no events", func(t *testing.T) {
		require.Zero(t, duplicateIDs(nil))
	})
}
