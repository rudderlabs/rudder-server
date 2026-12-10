package restapi

import (
	"bytes"
	"fmt"
	"io"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// DefaultCompressionLevel is the zstd level chunks are compressed at unless configured otherwise. On realistic event
// rows, SpeedFastest compresses about 30% faster than SpeedDefault for the same size (BenchmarkZstdLevel: 1058 vs 817
// MB/s, ratio 0.134 vs 0.136), and its encoders hold less memory.
const DefaultCompressionLevel = zstd.SpeedFastest

// DefaultEncoderConcurrency is how many chunks the shared encoder compresses at once unless configured otherwise.
//
// Each of an encoder's slots keeps its window's history once used, 8.2 MB at the fastest level, and an encoder hands
// its slots out in turn, so even one compression at a time ends up using them all: zstd's default of one slot per CPU
// keeps 66 MB on 8 CPUs, 131 MB on 16. Compressing a chunk takes about 23 ms, a small share of sending it, which mostly
// waits for Snowflake, so tables sent in parallel seldom compress at the same time. Even when the 8 tables of the
// default SnowpipeStreaming.HP.uploadConcurrency all compress a full chunk at once, the worst case
// (BenchmarkEncoderConcurrency, 18 CPUs), 4 slots take 46 ms against 27 ms for 8 or 18, and keep 33 MB against 66 MB
// and 147 MB.
const DefaultEncoderConcurrency = 4

// sharedEncoder is the encoder of the level and concurrency last asked for, shared by every chunker: EncodeAll is safe
// for concurrent use. Only one is kept: when the configured level or concurrency changes, the encoder of the former
// ones is dropped, and its memory freed once the streams still using it are done. It is klauspost's pure-Go zstd, as
// rudder-go-kit/compress uses for its non-cgo mode; rudder-go-kit/compress itself can't be used, since it also links
// DataDog/zstd, which needs cgo, and rudder-server is built with cgo disabled.
var sharedEncoder struct {
	mu          sync.Mutex
	level       zstd.EncoderLevel
	concurrency int
	enc         *zstd.Encoder
}

// encoderFor returns the shared encoder of the level, or of [DefaultCompressionLevel] if there is no such level, which
// compresses up to concurrency chunks at once, [DefaultEncoderConcurrency] if it is not positive, and never more than
// GOMAXPROCS, which is all the CPU there is to compress with.
func encoderFor(level zstd.EncoderLevel, concurrency int) *zstd.Encoder {
	if level < zstd.SpeedFastest || level > zstd.SpeedBestCompression {
		level = DefaultCompressionLevel
	}
	if concurrency <= 0 {
		concurrency = DefaultEncoderConcurrency
	}
	concurrency = min(concurrency, runtime.GOMAXPROCS(0))
	s := &sharedEncoder
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.enc != nil && s.level == level && s.concurrency == concurrency {
		return s.enc
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(concurrency))
	if err != nil {
		panic(fmt.Errorf("creating zstd encoder: %w", err))
	}
	s.level, s.concurrency, s.enc = level, concurrency, enc
	return enc
}

// CompressionLevel returns the zstd level of the given name (fastest, default, better or best), and false if there is
// none of that name.
func CompressionLevel(name string) (zstd.EncoderLevel, bool) {
	ok, level := zstd.EncoderLevelFromString(name)
	return level, ok
}

// Chunk is a zstd-compressed NDJSON body holding the rows First..Last (inclusive) of the input.
type Chunk struct {
	Body  []byte
	First int
	Last  int
}

// Chunker splits rows into request bodies that stay under the 4 MB compressed limit, at row boundaries and in order.
type Chunker struct {
	// maxRawBytes bounds the uncompressed size of a chunk. Chunks are cut smaller, to fill a request, once the
	// compression ratio is known; chunks that still compress above the request limit are cut until they fit.
	maxRawBytes int
	// maxBodyBytes is the compressed size limit of a request body.
	maxBodyBytes int
	level        zstd.EncoderLevel // 0 for [DefaultCompressionLevel]
	concurrency  int               // of the encoder; 0 for [DefaultEncoderConcurrency]
	ratio        float64           // the compression ratio to start from; 0 if unknown
}

// ChunkerOpt configures a [Chunker].
type ChunkerOpt func(*Chunker)

// WithCompressionLevel sets the zstd level chunks are compressed at, [DefaultCompressionLevel] by default.
func WithCompressionLevel(level zstd.EncoderLevel) ChunkerOpt {
	return func(c *Chunker) { c.level = level }
}

// WithEncoderConcurrency sets how many chunks the shared encoder compresses at once, across every chunker,
// [DefaultEncoderConcurrency] by default. The encoder keeps about 8 MB per chunk it can compress at once.
func WithEncoderConcurrency(n int) ChunkerOpt {
	return func(c *Chunker) { c.concurrency = n }
}

// WithRatio sets the compression ratio, compressed over raw size, that the rows are expected to have: that of the
// chunks last sent on the same channel, see [Stream.Ratio]. The first chunk is then cut to fill a request from the
// start, rather than after compressing more rows than fit. 0, the default, means unknown.
func WithRatio(ratio float64) ChunkerOpt {
	return func(c *Chunker) { c.ratio = ratio }
}

// NewChunker returns a chunker that compresses at most maxRawBytes of NDJSON per chunk.
func NewChunker(maxRawBytes int, opts ...ChunkerOpt) *Chunker {
	c := &Chunker{maxRawBytes: maxRawBytes, maxBodyBytes: maxRequestBodyBytes}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// ChunkRawBytes returns the uncompressed size the chunks are cut at, at the compression ratio the chunker starts from:
// as much as should fill a request, within maxRawBytes, or maxRawBytes if the ratio is unknown.
func (c *Chunker) ChunkRawBytes() int {
	if c.ratio <= 0 {
		return max(1, c.maxRawBytes)
	}
	return max(1, min(c.maxRawBytes, int(float64(c.maxBodyBytes)*splitMargin/c.ratio)))
}

// Chunk returns the chunks for the given JSON-encoded rows, in order. Each row must be a single line of JSON.
// Rows that don't fit in a request even on their own are left out of every chunk, and their indexes returned as oversized.
// Every chunk is held at once: [Chunker.Stream] sends each as soon as it is complete instead.
func (c *Chunker) Chunk(rows [][]byte) (chunks []Chunk, oversized []int) {
	s := c.Stream(
		func(chunk Chunk) { chunks = append(chunks, chunk) },
		func(row int) { oversized = append(oversized, row) },
	)
	for _, row := range rows {
		s.Add(row)
	}
	s.Flush()
	return chunks, oversized
}

// Stream returns a stream that chunks rows as they are added, in order, and passes each chunk to onChunk as soon as it
// is complete, so that only the rows of about one chunk are held at a time. Rows are numbered in the order they are
// added, from 0. Rows too large for a request even on their own are passed to onOversized instead.
//
// The chunks are the ones [Chunker.Chunk] returns for the same rows. A chunk's body belongs to onChunk, which may hand
// it back with [ReleaseBody] once it is done with it.
func (c *Chunker) Stream(onChunk func(Chunk), onOversized func(row int)) *Stream {
	s := &Stream{c: c, enc: encoderFor(c.level, c.concurrency), onChunk: onChunk, onOversized: onOversized, raw: getBuffer(&rawBuffers)}
	if c.ratio > 0 {
		s.ratio, s.ratioSample = c.ratio, ratioSampleBytes
	}
	return s
}

// Stream chunks rows as they are added. See [Chunker.Stream].
type Stream struct {
	c           *Chunker
	enc         *zstd.Encoder
	onChunk     func(Chunk)
	onOversized func(row int)

	raw   []byte // the pending rows, each followed by a newline
	ends  []int  // the end of each pending row in raw
	first int    // the number of the first pending row
	// ratio is the compression ratio, compressed over raw size, of the rows compressed last, to tell how many rows a
	// chunk fits before compressing them. Zero until known. ratioSample is the raw size it was measured on, at most
	// ratioSampleBytes: a smaller chunk, such as the last of a table, doesn't replace a ratio measured on more.
	ratio       float64
	ratioSample int

	json         jsonrs.Encoder    // writes rows into raw; created on first use
	jsonLib      jsonrs.Marshaller // the JSON library rows are encoded with; nil for jsonrs.Default
	expectedRows int               // the rows the stream is expected to get in all, to size raw; 0 if unknown
	encodeTook   time.Duration
	compressions int // how many times rows were compressed, to send or to measure their ratio, for tests
}

// ExpectRows tells the stream how many rows it is going to get in all, so that it can size its buffer from the size
// of the first rows, rather than grow it bit by bit.
func (s *Stream) ExpectRows(n int) { s.expectedRows = n }

// Add adds a row, a single line of JSON. It is copied: the caller may reuse it.
func (s *Stream) Add(row []byte) {
	s.grow(len(row) + 1)
	s.raw = append(append(s.raw, row...), '\n')
	s.added()
}

// AddJSON adds the JSON encoding of v as a row, the bytes jsonrs.Marshal returns for it, but encoded straight into the
// stream's buffer rather than allocated row by row. If v can't be encoded, nothing is added and the error is returned.
func (s *Stream) AddJSON(v any) error {
	start := time.Now()
	defer func() { s.encodeTook += time.Since(start) }()
	if s.json == nil {
		lib := s.jsonLib
		if lib == nil {
			lib = jsonrs.Default
		}
		s.json = lib.NewEncoder(rawWriter{s})
		s.json.SetEscapeHTML(true) // as Marshal does; some libraries' encoders don't by default
	}
	mark := len(s.raw)
	if err := s.json.Encode(v); err != nil {
		s.raw = s.raw[:mark] // a library may have written part of the row
		s.json = nil         // and keep the error, or the rest of the row, for the next one, as jsoniter's does
		return err
	}
	// Some libraries' encoders end the value with a newline, as encoding/json's does, and others don't. JSON as Marshal
	// encodes it never ends with one: a newline can only be in a string, escaped.
	if len(s.raw) == mark || s.raw[len(s.raw)-1] != '\n' {
		s.grow(1)
		s.raw = append(s.raw, '\n')
	}
	s.added()
	return nil
}

// EncodeTime returns the time [Stream.AddJSON] spent encoding rows, compressing and sending aside.
func (s *Stream) EncodeTime() time.Duration { return s.encodeTook }

// Ratio returns the compression ratio, compressed over raw size, measured on the stream's rows, for the next rows of
// the same kind to start from: see [WithRatio]. 0 if no row was compressed.
func (s *Stream) Ratio() float64 { return s.ratio }

// rawWriter appends what the JSON encoder writes to the stream's pending rows.
type rawWriter struct{ s *Stream }

func (w rawWriter) Write(p []byte) (int, error) {
	w.s.grow(len(p))
	w.s.raw = append(w.s.raw, p...)
	return len(p), nil
}

// added takes the row just written to raw into account, and sends the chunks the pending rows make, if any.
func (s *Stream) added() {
	s.ends = append(s.ends, len(s.raw))
	if s.ratio == 0 && s.c.maxRawBytes > ratioSampleBytes && len(s.raw) >= ratioSampleBytes {
		s.sampleRatio()
	}
	if len(s.raw) > s.window() {
		s.drain(false)
	}
}

// Flush sends the pending rows. The stream can't be used afterwards.
func (s *Stream) Flush() {
	s.drain(true)
	putBuffer(&rawBuffers, s.raw, 2*s.c.maxRawBytes)
	s.raw, s.ends = nil, nil
}

// splitMargin is the share of the request limit that a chunk cut by estimate aims for: rows compress a little worse in
// smaller chunks than the ratio measured on larger ones.
const splitMargin = 0.9

// ratioSampleBytes is how many raw bytes of rows tell their compression ratio well enough to cut chunks by it. Until
// a ratio is known, the first rows of this size are compressed to measure it, so that the first chunk is cut to fill
// a request rather than compressed at the largest size only to find that it is too large, or that it is small.
const ratioSampleBytes = 1 << 20

// window returns the raw size of the chunks to cut: as much as should compress to splitMargin of the request limit at
// the known ratio, within maxRawBytes.
func (s *Stream) window() int {
	if s.ratio <= 0 {
		return s.c.maxRawBytes
	}
	return max(1, min(s.c.maxRawBytes, s.budget(s.ratio)))
}

// budget returns the raw size that should compress to splitMargin of the request limit at the given ratio.
func (s *Stream) budget(ratio float64) int {
	return int(float64(s.c.maxBodyBytes) * splitMargin / ratio)
}

// sampleRatio measures the compression ratio of the pending rows.
func (s *Stream) sampleRatio() {
	size := len(s.raw)
	body := s.enc.EncodeAll(s.raw, s.bodyBuffer(size))
	s.compressions++
	s.measured(float64(len(body))/float64(size), size)
	ReleaseBody(body)
}

// measured records the compression ratio of rows of the given raw size, if it tells the ratio of the chunks to come
// at least as well as the one known: if measured on half a chunk or more, or on enough rows, or on more than the one
// known. The small last chunk of a table doesn't replace the ratio of its full chunks.
func (s *Stream) measured(ratio float64, size int) {
	if size >= s.window()/2 || size >= ratioSampleBytes || size >= s.ratioSample {
		s.ratio, s.ratioSample = ratio, min(size, ratioSampleBytes)
	}
}

// drain sends the pending rows in chunks of the window's size, in order, while there are more of them than fit in one;
// all of them if final. Rows left over, too few for a full chunk, wait for the next rows rather than being sent as a
// small chunk: only the final drain sends a smaller one.
//
// A chunk that compresses above the request limit, as rows compress worse than the ratio predicts, is cut where the
// ratio just measured says the limit falls, less a margin, and compressed again, until it fits; the rows cut off are
// left pending. A single row that doesn't fit is oversized.
func (s *Stream) drain(final bool) {
	lo, n := 0, len(s.ends)
	for lo < n && (final || s.rawSize(lo, n-1) > s.window()) {
		lo = s.send(lo, s.prefix(lo, n-1, s.window()))
	}
	// Keep the rows left over, at the start of raw.
	from := s.start(lo)
	s.raw = s.raw[:copy(s.raw, s.raw[from:])]
	for i := lo; i < n; i++ {
		s.ends[i-lo] = s.ends[i] - from
	}
	s.ends = s.ends[:n-lo]
	s.first += lo
}

// send compresses the pending rows lo..hi, cutting off the last ones until they fit in a request, and passes them to
// onChunk, or to onOversized if row lo doesn't fit on its own. It returns the first row it didn't send.
func (s *Stream) send(lo, hi int) int {
	for {
		size := s.rawSize(lo, hi)
		body := s.enc.EncodeAll(s.raw[s.start(lo):s.ends[hi]], s.bodyBuffer(size))
		s.compressions++
		ratio := float64(len(body)) / float64(size)
		s.measured(ratio, size)
		if len(body) <= s.c.maxBodyBytes {
			s.onChunk(Chunk{Body: body, First: s.first + lo, Last: s.first + hi})
			return hi + 1
		}
		ReleaseBody(body)
		if lo == hi {
			s.onOversized(s.first + lo)
			return hi + 1
		}
		hi = s.prefix(lo, hi-1, s.budget(ratio))
	}
}

// start returns where the i-th pending row starts in raw.
func (s *Stream) start(i int) int {
	if i == 0 {
		return 0
	}
	return s.ends[i-1]
}

// rawSize returns the size of the pending rows lo..hi, newlines included.
func (s *Stream) rawSize(lo, hi int) int { return s.ends[hi] - s.start(lo) }

// prefix returns the last of the pending rows lo..maxHi that, from lo, are within budget raw bytes; lo if even it alone
// isn't.
func (s *Stream) prefix(lo, maxHi, budget int) int {
	from := s.start(lo)
	// The first row past lo whose end is beyond the budget; the one before it is the last within it.
	past := lo + 1 + sort.Search(maxHi-lo, func(i int) bool { return s.ends[lo+1+i]-from > budget })
	return past - 1
}

// grow makes room in raw for n more bytes. Rather than by the small steps of append, which copies the rows over and
// over and leaves the old buffers to the GC, raw grows at once to the size the pending rows are expected to reach: a
// chunk's window, and the row that ends it, or the rows still to come if fewer. Until the ratio is known, that is only
// enough to measure it.
func (s *Stream) grow(n int) {
	need := len(s.raw) + n
	if need <= cap(s.raw) {
		return
	}
	limit := 2 * ratioSampleBytes
	if s.ratio > 0 || s.c.maxRawBytes <= ratioSampleBytes {
		limit = s.window() + s.window()/16
	}
	size := limit
	if s.expectedRows > 0 {
		rows := len(s.ends) + 1 // the pending rows, with the one being written
		left := max(0, s.expectedRows-s.first-rows)
		size = min(size, need+left*(need/rows))
	}
	// At least doubling, within the limit, in case the rows to come are larger than those so far.
	raw := make([]byte, len(s.raw), max(need, size, min(2*cap(s.raw), limit)))
	copy(raw, s.raw)
	s.raw = raw
}

// bodyBuffer returns a buffer for the compressed body of size raw bytes, from the pool or sized for the body expected.
func (s *Stream) bodyBuffer(size int) []byte {
	if b := getBuffer(&bodyBuffers); b != nil {
		return b
	}
	expected := size
	if s.ratio > 0 {
		expected = int(float64(size)*s.ratio*1.1) + 1<<10
	}
	return make([]byte, 0, min(expected, s.c.maxBodyBytes+s.c.maxBodyBytes/16))
}

// rawBuffers and bodyBuffers hold the buffers of chunks that were sent, for the next ones: a table needs one of each
// at a time, and their sizes are the same from one chunk to the next.
var rawBuffers, bodyBuffers sync.Pool

func getBuffer(pool *sync.Pool) []byte {
	if b, ok := pool.Get().(*[]byte); ok {
		return (*b)[:0]
	}
	return nil
}

// putBuffer keeps b for reuse, unless it grew larger than maxCap for a row out of the ordinary.
func putBuffer(pool *sync.Pool, b []byte, maxCap int) {
	if cap(b) == 0 || cap(b) > maxCap {
		return
	}
	pool.Put(&b)
}

// maxPooledBodyBytes bounds the bodies kept for reuse: a body grows above the request limit only when its rows
// compress worse than expected, and is then cut, so a larger one is out of the ordinary.
const maxPooledBodyBytes = 2 * maxRequestBodyBytes

// putBody keeps a body for reuse. A variable, so that tests can tell when bodies are released.
var putBody = func(body []byte) { putBuffer(&bodyBuffers, body, maxPooledBodyBytes) }

// ReleaseBody hands back the body of a chunk for reuse once the caller is done with it, e.g. once its append returned,
// whether it failed or not: a request may still be reading it, as net/http may read a request's body after the request
// returned, but then it is reused only once every request reading it closed it.
func ReleaseBody(body []byte) {
	if len(body) > 0 {
		if v, ok := bodiesInFlight.Load(&body[0]); ok {
			r := v.(*bodyReaders)
			r.mu.Lock()
			if !r.done {
				r.released = true // the last reader to close releases it
				r.mu.Unlock()
				return
			}
			r.mu.Unlock()
		}
	}
	putBody(body)
}

// bodiesInFlight holds the readers of each body that requests may still read, by the address of the body's first byte.
var bodiesInFlight sync.Map // *byte -> *bodyReaders

// bodyReaders counts the open readers of a body that requests read.
type bodyReaders struct {
	mu       sync.Mutex
	body     []byte
	open     int
	done     bool // every reader closed: no longer in bodiesInFlight
	released bool // released while readers were open: the last to close releases it
}

// newBodyReader returns a reader of the body for a request to send, one per attempt: [ReleaseBody] doesn't reuse the
// body until every such reader is closed, as net/http closes a request's body once it is done reading it.
func newBodyReader(body []byte) io.ReadCloser {
	if len(body) == 0 {
		return io.NopCloser(bytes.NewReader(body))
	}
	for {
		v, _ := bodiesInFlight.LoadOrStore(&body[0], &bodyReaders{body: body})
		r := v.(*bodyReaders)
		r.mu.Lock()
		if r.done { // its last reader just closed: start anew
			r.mu.Unlock()
			continue
		}
		r.open++
		r.mu.Unlock()
		return &trackedReader{Reader: bytes.NewReader(body), readers: r}
	}
}

// trackedReader reads a body, and counts as one of its readers until it is closed. Its Len tells retryablehttp the
// request's content length.
type trackedReader struct {
	*bytes.Reader
	readers *bodyReaders
	once    sync.Once
}

func (t *trackedReader) Close() error {
	t.once.Do(func() {
		r := t.readers
		r.mu.Lock()
		r.open--
		release := false
		if r.open == 0 {
			r.done = true
			bodiesInFlight.CompareAndDelete(&r.body[0], r)
			release = r.released
		}
		r.mu.Unlock()
		if release {
			putBody(r.body)
		}
	})
	return nil
}
