package restapi

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"runtime"
	"strconv"
	"testing"
	"weak"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// requireChunksCover checks that the chunks hold the rows, minus the oversized ones, whole and in order, and that no
// body exceeds maxBody.
func requireChunksCover(t *testing.T, rows [][]byte, chunks []Chunk, oversized []int, maxBody int) {
	t.Helper()
	isOversized := make(map[int]bool, len(oversized))
	for _, i := range oversized {
		isOversized[i] = true
	}
	next := 0
	for _, c := range chunks {
		for isOversized[next] {
			next++
		}
		require.Equal(t, next, c.First, "chunks are contiguous and in order")
		require.LessOrEqual(t, len(c.Body), maxBody, "no body above the limit")
		var want bytes.Buffer
		for i := c.First; i <= c.Last; i++ {
			require.False(t, isOversized[i], "an oversized row is in no chunk")
			want.Write(rows[i])
			want.WriteByte('\n')
		}
		require.Equal(t, want.Bytes(), decompress(t, c.Body))
		next = c.Last + 1
	}
	for isOversized[next] {
		next++
	}
	require.Equal(t, len(rows), next, "every row is sent or oversized")
}

func TestStream(t *testing.T) {
	t.Run("splits poorly compressible rows to fit, in order", func(t *testing.T) {
		rows := benchRows(2000, false, 3) // about 2 MB, which compresses by a quarter only
		c := &Chunker{maxRawBytes: 1 << 20, maxBodyBytes: 20_000}
		chunks, oversized := c.Chunk(rows)
		require.Empty(t, oversized)
		requireChunksCover(t, rows, chunks, oversized, 20_000)
		total := 0
		for _, ch := range chunks {
			total += len(ch.Body)
		}
		require.Greater(t, total/len(chunks), 15_000, "cut where the measured ratio says the limit falls, chunks are nearly full")
	})

	t.Run("skips oversized rows among rows that must be split", func(t *testing.T) {
		rows := benchRows(600, false, 4)
		for i, at := range []int{0, 301, 599} {
			rows[at] = bytes.Join(benchRows(40, false, uint64(10+i)), []byte(",")) // 40 KB of random data: over the limit on its own
		}
		c := &Chunker{maxRawBytes: 256 << 10, maxBodyBytes: 20_000}
		chunks, oversized := c.Chunk(rows)
		require.Equal(t, []int{0, 301, 599}, oversized)
		requireChunksCover(t, rows, chunks, oversized, 20_000)
	})

	t.Run("compressible rows are cut only at the raw size, as Chunk does", func(t *testing.T) {
		rows := benchRows(5000, true, 6)
		c := NewChunker(256 << 10)
		var streamed []Chunk
		s := c.Stream(func(ch Chunk) { streamed = append(streamed, ch) }, func(int) { t.Fatal("no row is oversized") })
		for _, row := range rows {
			s.Add(bytes.Clone(row))
		}
		s.Flush()
		requireChunksCover(t, rows, streamed, nil, maxRequestBodyBytes)
		require.Greater(t, len(streamed), 1, "several chunks, so that the cuts are compared")
		for i, ch := range streamed {
			size := 0
			for r := ch.First; r <= ch.Last; r++ {
				size += len(rows[r]) + 1
			}
			require.LessOrEqual(t, size, 256<<10)
			if i < len(streamed)-1 {
				require.Greater(t, size+len(rows[ch.Last+1])+1, 256<<10, "a chunk takes every row that fits")
			}
		}

		chunked, oversized := c.Chunk(rows)
		require.Empty(t, oversized)
		bounds := func(chunks []Chunk) [][2]int {
			out := make([][2]int, 0, len(chunks))
			for _, ch := range chunks {
				out = append(out, [2]int{ch.First, ch.Last})
			}
			return out
		}
		require.Equal(t, bounds(chunked), bounds(streamed), "the same cuts as Chunk")
	})

	t.Run("chunks are cut to fill 90% of a request at the measured ratio; only the last is smaller", func(t *testing.T) {
		// Bodies of 1 MB rather than 4, for speed: each still spans enough zstd blocks for their ratio to be steady.
		const maxBody = 1_000_000
		for _, tc := range []struct {
			name         string
			rows         int
			compressible bool
		}{{"realistic rows", 30_000, true}, {"poorly compressible rows", 8000, false}} {
			t.Run(tc.name, func(t *testing.T) {
				rows := benchRows(tc.rows, tc.compressible, 9)
				c := &Chunker{maxRawBytes: 32 << 20, maxBodyBytes: maxBody}
				var chunks []Chunk
				s := c.Stream(func(ch Chunk) { chunks = append(chunks, ch) }, func(int) { t.Fatal("no row is oversized") })
				for _, row := range rows {
					s.Add(row)
				}
				s.Flush()
				requireChunksCover(t, rows, chunks, nil, maxBody)
				require.Greater(t, len(chunks), 3)
				for _, ch := range chunks[:len(chunks)-1] {
					require.InDelta(t, splitMargin*maxBody, len(ch.Body), 0.06*maxBody, "a full chunk")
				}
				require.Equal(t, len(chunks)+1, s.compressions, "each chunk is compressed once, after the ratio is measured on the first rows")
			})
		}
	})

	t.Run("a ratio known from earlier rows cuts the first chunk to fit, and the ratio measured is kept for the next rows", func(t *testing.T) {
		const maxBody = 1_000_000
		rows := benchRows(12_000, false, 10)
		c := &Chunker{maxRawBytes: 32 << 20, maxBodyBytes: maxBody}
		var last Chunk
		first := c.Stream(func(ch Chunk) { last = ch }, func(int) {})
		for _, row := range rows[:6000] {
			first.Add(row)
		}
		first.Flush()
		ratio := first.Ratio()
		require.InDelta(t, 0.75, ratio, 0.02, "the ratio of the full chunks")
		require.Less(t, len(last.Body), maxBody/2, "and not that of the smaller last one")

		seeded := NewChunker(32<<20, WithRatio(ratio))
		seeded.maxBodyBytes = maxBody
		var chunks []Chunk
		s := seeded.Stream(func(ch Chunk) { chunks = append(chunks, ch) }, func(int) {})
		for _, row := range rows[6000:] {
			s.Add(row)
		}
		s.Flush()
		require.InDelta(t, splitMargin*maxBody, len(chunks[0].Body), 0.06*maxBody, "the first chunk is full")
		require.Equal(t, len(chunks), s.compressions, "no rows are compressed to measure their ratio, or more than fit")
	})

	t.Run("rows too large for any request are oversized, however the chunks are cut", func(t *testing.T) {
		rows := benchRows(300, false, 11)
		rows[120] = bytes.Join(benchRows(300, false, 12), []byte(",")) // about 300 KB of random data
		c := &Chunker{maxRawBytes: 32 << 20, maxBodyBytes: 100_000}
		chunks, oversized := c.Chunk(rows)
		require.Equal(t, []int{120}, oversized)
		requireChunksCover(t, rows, chunks, oversized, 100_000)
	})

	t.Run("bodies handed back for reuse don't change the chunks that follow", func(t *testing.T) {
		rows := benchRows(100, true, 7)
		c := NewChunker(8 << 10)
		var chunks []Chunk
		s := c.Stream(func(ch Chunk) {
			chunks = append(chunks, Chunk{Body: bytes.Clone(ch.Body), First: ch.First, Last: ch.Last})
			ReleaseBody(ch.Body)
		}, func(int) {})
		for _, row := range rows {
			s.Add(row)
		}
		s.Flush()
		require.Greater(t, len(chunks), 5)
		requireChunksCover(t, rows, chunks, nil, maxRequestBodyBytes)
	})
}

// TestStream_AddJSON checks that rows encoded into the stream are, byte for byte, what Marshal returns, with every JSON
// library jsonrs can be configured with: the HTML escaping, key order and number format of Marshal, a single newline
// after each row, and nothing left of a value that can't be encoded.
func TestStream_AddJSON(t *testing.T) {
	values := []any{
		map[string]any{"ID": "1", "EVENT": "clicked", "N": 1.5, "B": true, "NULL": nil},
		map[string]any{"HTML": "<script>alert('x') && 1 > 0</script>", "SEPARATORS": "a b c", "AMP": "&amp;"},
		map[string]any{"UNICODE": "héllo wörld 日本語 😀", "ESCAPES": "line\nbreak\ttab \"quoted\" back\\slash \x01", "INVALID_UTF8": "\xff\xfe"},
		map[string]any{"Z": 1.0, "A": 2.0, "M": 3.0, "a": 4.0, "_": 5.0, "10": 6.0, "9": 7.0}, // keys are sorted
		map[string]any{"BIG": 1e21, "SMALL": 1e-7, "NEG_ZERO": math.Copysign(0, -1), "MAX_SAFE": float64(1<<53 + 1), "FRACTION": 0.1, "INT": float64(42)},
		map[string]any{"NESTED": map[string]any{"b": []any{1.0, "two", nil, map[string]any{"c": false}}, "a": map[string]any{}}, "EMPTY": []any{}},
		map[string]any{"NUMBER": json.Number("12345678901234567890"), "RAW": json.RawMessage(`{"k":[1,2,{"x":"<y>"}]}`), "RAW_STRING": json.RawMessage(`"aé"`)},
		map[string]any{},
	}
	for _, lib := range []string{jsonrs.SonnetLib, jsonrs.StdLib, jsonrs.JsoniterLib} {
		t.Run(lib, func(t *testing.T) {
			j := jsonrs.NewWithLibrary(lib)
			var want bytes.Buffer
			var rows int
			s := NewChunker(1<<20).Stream(func(c Chunk) {
				require.Equal(t, want.Bytes(), decompress(t, c.Body))
				require.Equal(t, rows-1, c.Last)
			}, func(int) { t.Fatal("no row is oversized") })
			s.jsonLib = j
			add := func(v any) {
				b, err := j.Marshal(v)
				require.NoError(t, err)
				want.Write(b)
				want.WriteByte('\n')
				require.NoError(t, s.AddJSON(v))
				rows++
			}
			for _, v := range values {
				add(v)
			}
			err := s.AddJSON(map[string]any{"ID": "nan", "REVENUE": math.NaN()})
			require.Error(t, err, "NaN can't be encoded")
			_, marshalErr := j.Marshal(map[string]any{"ID": "nan", "REVENUE": math.NaN()})
			require.Error(t, marshalErr, "as Marshal can't")
			for _, v := range values { // rows after one that failed are encoded as before, and numbered without a gap
				add(v)
			}
			s.Flush()
		})
	}
}

// TestEncoderFor checks that only the encoder of the level and concurrency last asked for is kept.
func TestEncoderFor(t *testing.T) {
	maxProcs := runtime.GOMAXPROCS(0)
	weakFastest := func() weak.Pointer[zstd.Encoder] {
		fastest := encoderFor(zstd.SpeedFastest, 1)
		require.Same(t, fastest, encoderFor(zstd.SpeedFastest, 1), "shared")
		require.Same(t, fastest, encoderFor(zstd.EncoderLevel(99), 1), "an unknown level is the default one")
		return weak.Make(fastest)
	}()
	better := encoderFor(zstd.SpeedBetterCompression, 1)
	require.Equal(t, zstd.SpeedBetterCompression, sharedEncoder.level)
	runtime.GC()
	require.Nil(t, weakFastest.Value(), "the encoder of the former level is freed once unused")

	require.NotSame(t, better, encoderFor(zstd.SpeedBetterCompression, 2), "a new concurrency is a new encoder")
	encoderFor(zstd.SpeedFastest, 0)
	require.Equal(t, min(DefaultEncoderConcurrency, maxProcs), sharedEncoder.concurrency, "0 is the default concurrency")
	encoderFor(zstd.SpeedFastest, maxProcs+10)
	require.Equal(t, maxProcs, sharedEncoder.concurrency, "never more than GOMAXPROCS")
}

// TestReleaseBody checks that a released body is reused only once every request reading it closed it.
func TestReleaseBody(t *testing.T) {
	var released [][]byte
	defer func(put func([]byte)) { putBody = put }(putBody)
	putBody = func(b []byte) { released = append(released, b) }

	t.Run("released while read: reused once the last reader closes", func(t *testing.T) {
		released = nil
		body := []byte("body")
		first, retry := newBodyReader(body), newBodyReader(body)
		ReleaseBody(body)
		require.Empty(t, released)
		require.NoError(t, first.Close())
		require.NoError(t, first.Close(), "closing twice counts once")
		require.Empty(t, released)
		require.NoError(t, retry.Close())
		require.Equal(t, [][]byte{body}, released)
		_, tracked := bodiesInFlight.Load(&body[0])
		require.False(t, tracked)
	})
	t.Run("released once its readers closed: reused at once", func(t *testing.T) {
		released = nil
		body := []byte("body")
		r := newBodyReader(body)
		read, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, body, read)
		require.NoError(t, r.Close())
		require.Empty(t, released, "not released before the caller is done with it")
		ReleaseBody(body)
		require.Equal(t, [][]byte{body}, released)
	})
	t.Run("never read", func(t *testing.T) {
		released = nil
		body := []byte("body")
		ReleaseBody(body)
		require.Equal(t, [][]byte{body}, released)
	})
}

// bodyAt returns the single body the rows compress to at the given options.
func bodyAt(t *testing.T, rows [][]byte, opts ...ChunkerOpt) []byte {
	t.Helper()
	chunks, oversized := NewChunker(1<<20, opts...).Chunk(rows)
	require.Empty(t, oversized)
	require.Len(t, chunks, 1)
	requireChunksCover(t, rows, chunks, nil, maxRequestBodyBytes)
	return chunks[0].Body
}

func TestCompressionLevel(t *testing.T) {
	rows := benchRows(200, true, 8)
	for _, tc := range []struct {
		name string
		want zstd.EncoderLevel
	}{
		{name: "fastest", want: zstd.SpeedFastest},
		{name: "default", want: zstd.SpeedDefault},
		{name: "better", want: zstd.SpeedBetterCompression},
		{name: "best", want: zstd.SpeedBestCompression},
	} {
		t.Run(tc.name+" is a level chunks are compressed at", func(t *testing.T) {
			level, ok := CompressionLevel(tc.name)
			require.True(t, ok)
			require.Equal(t, tc.want, level)
			require.NotEmpty(t, bodyAt(t, rows, WithCompressionLevel(level)), "the body decompresses to the rows")
		})
	}
	for _, name := range []string{"fast", "", "FASTEST ", "3"} {
		t.Run("invalid name "+strconv.Quote(name), func(t *testing.T) {
			_, ok := CompressionLevel(name)
			require.False(t, ok, "callers fall back to the default level")
		})
	}
	t.Run("a higher level compresses smaller", func(t *testing.T) {
		fastest := bodyAt(t, rows, WithCompressionLevel(zstd.SpeedFastest))
		best := bodyAt(t, rows, WithCompressionLevel(zstd.SpeedBestCompression))
		require.Less(t, len(best), len(fastest))
	})
	t.Run("no level, or an unknown one, compresses at the default level", func(t *testing.T) {
		require.Equal(t, zstd.SpeedFastest, DefaultCompressionLevel)
		want := bodyAt(t, rows, WithCompressionLevel(DefaultCompressionLevel))
		require.Equal(t, want, bodyAt(t, rows))
		require.Equal(t, want, bodyAt(t, rows, WithCompressionLevel(zstd.EncoderLevel(99))))
	})
}
