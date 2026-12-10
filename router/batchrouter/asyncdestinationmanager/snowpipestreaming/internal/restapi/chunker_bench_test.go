package restapi

import (
	"bytes"
	"fmt"
	mrand "math/rand/v2"
	"runtime"
	"runtime/metrics"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// benchRows returns n NDJSON rows of about 1 KB: compressible ones, with the repetition of real events, or random ones,
// which zstd shrinks by about a quarter only, so that a full chunk of them must be split to fit a request.
func benchRows(n int, compressible bool, seed uint64) [][]byte {
	r := mrand.New(mrand.NewPCG(seed, ^seed))
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	random := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[r.IntN(len(alphabet))]
		}
		return string(b)
	}
	events := []string{"Product Viewed", "Order Completed", "Signed Up", "Page Viewed", "Cart Viewed", "Search Performed"}
	rows := make([][]byte, n)
	for i := range rows {
		if !compressible {
			rows[i] = fmt.Appendf(nil, `{"ID":"id-%d","PAYLOAD":%q}`, i, random(1000))
			continue
		}
		rows[i] = fmt.Appendf(nil, `{"ANONYMOUS_ID":%q,"CHANNEL":"web","CONTEXT_IP":"%d.%d.%d.%d","CONTEXT_LIBRARY_NAME":"RudderLabs JavaScript SDK",`+
			`"CONTEXT_LOCALE":"en-US","CONTEXT_PAGE_URL":"https://www.example.com/products?utm_source=google&ref=%s","CONTEXT_TRAITS":{"email":"user-%d@example.com","plan":"pro"},`+
			`"CONTEXT_USER_AGENT":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",`+
			`"EVENT":%q,"ID":%q,"ORIGINAL_TIMESTAMP":"2026-11-03T09:%02d:%02d.%03dZ","PROPERTIES":{"sku":"SKU-%s","price":%.2f,"currency":"USD","quantity":%d},`+
			`"RECEIVED_AT":"2026-11-03T09:%02d:%02d.%03dZ","REVENUE":%.2f,"SENT_AT":"2026-11-03T09:%02d:%02d.%03dZ","TIMESTAMP":"2026-11-03T09:%02d:%02d.%03dZ","USER_ID":"user-%d","UUID_TS":"2026-11-03T09:%02d:%02d.%03dZ"}`,
			random(36), r.IntN(223)+1, r.IntN(256), r.IntN(256), r.IntN(256), random(12), r.IntN(n), events[r.IntN(len(events))], random(36),
			r.IntN(60), r.IntN(60), r.IntN(1000), random(8), r.Float64()*200, 1+r.IntN(5),
			r.IntN(60), r.IntN(60), r.IntN(1000), r.Float64()*200, r.IntN(60), r.IntN(60), r.IntN(1000), r.IntN(60), r.IntN(60), r.IntN(1000), r.IntN(n), r.IntN(60), r.IntN(60), r.IntN(1000))
	}
	return rows
}

// BenchmarkChunk measures chunking and compressing 50,000 rows of about 1 KB, at most 16 MB uncompressed per chunk.
func BenchmarkChunk(b *testing.B) {
	for _, tc := range []struct {
		name         string
		compressible bool
	}{{"realistic_50k_rows", true}, {"incompressible_50k_rows", false}} {
		b.Run(tc.name, func(b *testing.B) {
			rows := benchRows(50_000, tc.compressible, 1)
			c := NewChunker(16 << 20)
			b.ReportAllocs()
			var chunks int
			for b.Loop() {
				got, _ := c.Chunk(rows)
				chunks = len(got)
			}
			b.ReportMetric(float64(chunks), "chunks")
		})
	}
}

func heapObjects() int64 {
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s)
	return int64(s[0].Value.Uint64())
}

// gcTwice frees what is unreachable, sync.Pool contents included: a pool keeps them across one GC, in its victim cache.
func gcTwice() {
	runtime.GC()
	runtime.GC()
}

// BenchmarkEncoderRetained measures the memory the package's shared zstd encoders keep for good once 8 tables, the
// default SnowpipeStreaming.HP.uploadConcurrency, were chunked in parallel, a few chunks each: what compressing costs a
// pod even when idle. The encoders are shared by the process, so only the first run of a process sees them created:
// run it alone, with -count=1, once per process.
func BenchmarkEncoderRetained(b *testing.B) {
	rows := benchRows(40_000, true, 1) // about 36 MB: several chunks per table
	gcTwice()
	before := heapObjects()
	for b.Loop() {
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				s := NewChunker(16<<20).Stream(func(c Chunk) { ReleaseBody(c.Body) }, func(int) {})
				for _, row := range rows {
					s.Add(row)
				}
				s.Flush()
			})
		}
		wg.Wait()
	}
	gcTwice()
	b.ReportMetric(float64(heapObjects()-before)/(1<<20), "retained-MB")
	runtime.KeepAlive(rows)
}

// BenchmarkEncoderConcurrency compares zstd encoder concurrencies when 8 tables, the default
// SnowpipeStreaming.HP.uploadConcurrency, each compress a full chunk (about 3.6 MB compressed) at the same time: the
// time it takes, and the memory the encoder keeps for good once done. Each slot an encoder runs a compression in keeps
// its window's history, about 8 MB at the fastest level, and an encoder hands out its slots in turn, so even one
// compression at a time ends up using them all.
func BenchmarkEncoderConcurrency(b *testing.B) {
	raw := bytes.Join(benchRows(28_000, true, 1), []byte("\n"))
	for _, n := range []int{1, 2, 4, 8, runtime.GOMAXPROCS(0)} {
		b.Run(fmt.Sprintf("concurrency=%d", n), func(b *testing.B) {
			gcTwice()
			before := heapObjects()
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(n))
			if err != nil {
				b.Fatal(err)
			}
			dsts := make([][]byte, 8)
			b.SetBytes(int64(len(raw) * len(dsts)))
			for b.Loop() {
				var wg sync.WaitGroup
				for i := range dsts {
					wg.Go(func() { dsts[i] = enc.EncodeAll(raw, dsts[i][:0]) })
				}
				wg.Wait()
			}
			b.ReportMetric(float64(len(dsts[0]))/(1<<20), "chunk-MB")
			dsts = nil
			gcTwice()
			b.ReportMetric(float64(heapObjects()-before)/(1<<20), "retained-MB")
			runtime.KeepAlive(enc)
		})
	}
}
