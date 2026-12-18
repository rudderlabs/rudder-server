package restapi

import (
	"bytes"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
)

// About 30% faster than SpeedDefault on event rows, for about the same size.
const DefaultCompressionLevel = zstd.SpeedFastest

// Most a streaming encoder holds back, plus frame headers and checksum.
const (
	zstdBlockSize     = int(128 * bytesize.KB)
	zstdFrameOverhead = 32
)

// maxCompressedSize: zstd stores an incompressible block as is, with a 3-byte header.
func maxCompressedSize(n int) int { return n + 3*(n/zstdBlockSize+1) }

// Pure-Go zstd, not rudder-go-kit/compress, which links cgo DataDog/zstd.
var encoders [zstd.SpeedBestCompression + 1]sync.Pool

func getEncoder(level zstd.EncoderLevel, w io.Writer) (*zstd.Encoder, error) {
	if enc, ok := encoders[level].Get().(*zstd.Encoder); ok {
		enc.Reset(w)
		return enc, nil
	}
	// A 1 MB window: rows repeat within a few KB, so it compresses as well as the default with less memory.
	enc, err := zstd.NewWriter(w, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(int(bytesize.MB)))
	if err != nil {
		return nil, fmt.Errorf("creating zstd encoder: %w", err)
	}
	return enc, nil
}

func putEncoder(level zstd.EncoderLevel, enc *zstd.Encoder) {
	enc.Reset(io.Discard) // drop the reference to the chunk's body
	encoders[level].Put(enc)
}

func CompressionLevel(name string) (zstd.EncoderLevel, bool) {
	ok, level := zstd.EncoderLevelFromString(name)
	return level, ok
}

// First and Last are inclusive row numbers.
type Chunk struct {
	Body     []byte
	First    int
	Last     int
	RawBytes int // uncompressed, newlines included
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

// Only one chunk is held at a time; rows too large even alone go to onOversized.
func NewStream(level zstd.EncoderLevel, onChunk func(Chunk), onOversized func(row int)) *Stream {
	if level < zstd.SpeedFastest || level > zstd.SpeedBestCompression {
		level = DefaultCompressionLevel
	}
	return &Stream{level: level, maxBodyBytes: maxRequestBodyBytes, onChunk: onChunk, onOversized: onOversized}
}

// Only a single-row chunk can exceed the limit: that row is oversized.
type Stream struct {
	// MaxRows is for tests; 0 for no limit.
	MaxRows int

	level        zstd.EncoderLevel
	maxBodyBytes int
	onChunk      func(Chunk)
	onOversized  func(row int)

	enc     *zstd.Encoder // nil if no chunk is open
	body    *bytes.Buffer
	first   int
	next    int
	raw     int
	pending int   // of raw, the bytes the encoder may hold back
	err     error // the first error: later rows are dropped, and Flush returns it

	rawSent, bodySent int // for [Stream.Ratio]
}

var newline = []byte{'\n'}

// Add copies the row, so the caller may reuse it.
func (s *Stream) Add(row []byte) {
	if s.err != nil {
		return
	}
	n := len(row) + 1
	if s.enc != nil && !s.fits(n) {
		s.close()
	}
	if s.enc == nil {
		s.body = bytes.NewBuffer(make([]byte, 0, min(s.maxBodyBytes, int(64*bytesize.KB))))
		if s.enc, s.err = getEncoder(s.level, s.body); s.err != nil {
			s.body = nil
			return
		}
		s.first = s.next
	}
	_, _ = s.enc.Write(row) // writes to a bytes.Buffer can't fail
	_, _ = s.enc.Write(newline)
	s.raw += n
	s.pending = min(s.pending+n, zstdBlockSize)
	s.next++
}

func (s *Stream) fits(n int) bool {
	if s.MaxRows > 0 && s.next-s.first >= s.MaxRows {
		return false
	}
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

func (s *Stream) close() {
	_ = s.enc.Close()
	putEncoder(s.level, s.enc)
	body, raw := s.body.Bytes(), s.raw
	s.enc, s.body, s.raw, s.pending = nil, nil, 0, 0
	if len(body) > s.maxBodyBytes { // only a single row: other chunks were checked before each row joined
		s.onOversized(s.first)
		return
	}
	s.rawSent, s.bodySent = s.rawSent+raw, s.bodySent+len(body)
	s.onChunk(Chunk{Body: body, First: s.first, Last: s.next - 1, RawBytes: raw})
}

// Compressed over raw size of the chunks sent; 0 if none was.
func (s *Stream) Ratio() float64 {
	if s.rawSent == 0 {
		return 0
	}
	return float64(s.bodySent) / float64(s.rawSent)
}

// Rows added after the first error were neither chunked nor reported oversized: the caller must fail them.
func (s *Stream) Flush() error {
	if s.enc != nil {
		s.close()
	}
	return s.err
}
