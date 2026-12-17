package restapi

import (
	"bytes"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
)

const (
	// About 30% faster than SpeedDefault on event rows, for about the same size.
	DefaultCompressionLevel = zstd.SpeedFastest

	initialBodyBytes = int(64 * bytesize.KB)

	zstdBlockSize     = int(128 * bytesize.KB) // the most a streaming encoder holds back
	zstdFrameOverhead = 32                     // frame headers and checksum
	// Rows repeat within a few KB, so a 1 MB window compresses as well as the default with less memory.
	zstdWindowSize         = int(bytesize.MB)
	zstdEncoderConcurrency = 1 // a stream compresses one chunk at a time: no encoder goroutines
)

var newline = []byte{'\n'}

type Chunk struct {
	Body     []byte // the request body: its rows as zstd-compressed NDJSON
	FirstRow int    // index of its first row in the input, inclusive
	LastRow  int    // index of its last row, inclusive
	RawBytes int    // Body's size uncompressed, newlines included
}

// Errs towards fewer, fuller lanes: event rows compress to about 0.13 at [DefaultCompressionLevel].
const unmeasuredRatio = 0.125

// About how many uncompressed bytes fill a request at the given ratio, or at [unmeasuredRatio] if 0.
func ChunkRawBytes(ratio float64) int {
	if ratio <= 0 {
		ratio = unmeasuredRatio
	}
	return max(1, int(float64(maxRequestBodyBytes)/ratio))
}

// Stream cuts rows into chunks that fit a request, holding one at a time. A row too large even alone goes to
// onOversized: only a single-row chunk can exceed the limit.
type Stream struct {
	level        zstd.EncoderLevel
	maxBodyBytes int
	onChunk      func(Chunk)
	onOversized  func(int)

	enc     *zstd.Encoder
	body    *bytes.Buffer // the open chunk's compressed rows; nil if none is open
	chunk   Chunk         // the open chunk, but for Body, set when it closes
	nextRow int           // the next row's index: rows are numbered from 0 across chunks
	pending int           // uncompressed bytes the encoder may not have written to body yet

	rawSent, bodySent int // for [Stream.Ratio]
}

func NewStream(level zstd.EncoderLevel, onChunk func(Chunk), onOversized func(int)) (*Stream, error) {
	enc, err := getEncoder(level)
	if err != nil {
		return nil, err
	}
	return &Stream{level: level, maxBodyBytes: maxRequestBodyBytes, onChunk: onChunk, onOversized: onOversized, enc: enc}, nil
}

// Add copies the row, so the caller may reuse it.
func (s *Stream) Add(row []byte) {
	n := len(row) + 1
	if s.body != nil && !s.fits(n) {
		s.close()
	}
	if s.body == nil {
		s.body = bytes.NewBuffer(make([]byte, 0, min(s.maxBodyBytes, initialBodyBytes)))
		s.enc.Reset(s.body)
		s.chunk = Chunk{FirstRow: s.nextRow}
	}
	_, _ = s.enc.Write(row) // writes to a bytes.Buffer can't fail
	_, _ = s.enc.Write(newline)
	s.chunk.LastRow = s.nextRow
	s.chunk.RawBytes += n
	s.pending = min(s.pending+n, zstdBlockSize)
	s.nextRow++
}

// Flush sends the last chunk and releases the encoder: the stream can't be used after.
func (s *Stream) Flush() {
	if s.body != nil {
		s.close()
	}
	putEncoder(s.level, s.enc)
	s.enc = nil
}

func (s *Stream) fits(n int) bool {
	room := s.maxBodyBytes - zstdFrameOverhead
	if s.body.Len()+maxCompressedSize(s.pending+n) <= room {
		return true
	}
	if s.pending > 0 {
		_ = s.enc.Flush() // so that body tells the chunk's size
		s.pending = 0
	}
	return s.body.Len()+maxCompressedSize(n) <= room
}

// maxCompressedSize: zstd stores an incompressible block as is, with a 3-byte header.
func maxCompressedSize(n int) int { return n + 3*(n/zstdBlockSize+1) }

func (s *Stream) close() {
	_ = s.enc.Close()
	chunk := s.chunk
	chunk.Body = s.body.Bytes()
	s.body, s.chunk, s.pending = nil, Chunk{}, 0
	if len(chunk.Body) > s.maxBodyBytes { // only a single row: other chunks were checked before each row joined
		s.onOversized(chunk.FirstRow)
		return
	}
	s.rawSent, s.bodySent = s.rawSent+chunk.RawBytes, s.bodySent+len(chunk.Body)
	s.onChunk(chunk)
}

// Compressed over raw size of the chunks sent; 0 if none was.
func (s *Stream) Ratio() float64 {
	if s.rawSent == 0 {
		return 0
	}
	return float64(s.bodySent) / float64(s.rawSent)
}

// One pool per level: an encoder's level is fixed when it's created. Not rudder-go-kit/compress: it compresses
// whole buffers only, and a chunk is cut as rows stream in.
var encoders [zstd.SpeedBestCompression + 1]sync.Pool

func getEncoder(level zstd.EncoderLevel) (*zstd.Encoder, error) {
	if enc, ok := encoders[level].Get().(*zstd.Encoder); ok {
		return enc, nil
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(zstdEncoderConcurrency), zstd.WithWindowSize(zstdWindowSize))
	if err != nil {
		return nil, fmt.Errorf("creating zstd encoder: %w", err)
	}
	return enc, nil
}

func putEncoder(level zstd.EncoderLevel, enc *zstd.Encoder) {
	enc.Reset(io.Discard) // drop the reference to the chunk's body
	encoders[level].Put(enc)
}
