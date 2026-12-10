package snowpipestreaming

import (
	"bytes"
	"context"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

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
	return &hpChannel{ref: restapi.ChannelRef{PipeRef: restapi.DefaultPipe("DB", "NS", "TRACKS"), Channel: "c"}, continuationToken: "t0", committedOffset: "0"}
}

// benchSendTable does a table's share of Upload once it is prepared: duplicate detection and sending its rows. It takes
// the events over and releases each as it is sent, as Upload does.
func benchSendTable(m *ManagerV2, ch *hpChannel, events []*event) {
	info := &uploadInfo{tableName: "TRACKS", events: events, jobIDs: jobIDsOf(events)}
	m.sendRows(context.Background(), []*tableSend{newTableSend(m, info, ch)}) // counts duplicates too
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
				m := newChunkTestManager(api, 0) // the default SnowpipeStreaming.HP.maxChunkRawBytesInMB
				ch := benchChannel()
				if chState.warm {
					benchSendTable(m, ch, slices.Clone(events))
					api.appends.Store(0)
					api.bodyBytes.Store(0)
				}
				b.ReportAllocs()
				for b.Loop() {
					if !chState.warm {
						ch = benchChannel()
					}
					benchSendTable(m, ch, slices.Clone(events))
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
				m := newChunkTestManager(&discardingAPI{}, 0)
				ch := benchChannel()
				benchSendTable(m, ch, tc.events())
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
					benchSendTable(m, ch, take(&events))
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
		row, err := jsonrs.Marshal(e.Message.Data)
		if err != nil {
			b.Fatal(err)
		}
		raw.Write(row)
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
