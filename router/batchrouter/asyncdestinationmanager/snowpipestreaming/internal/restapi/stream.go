package restapi

import (
	"bytes"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// DefaultCompressionLevel is the zstd level chunks are compressed at unless configured otherwise: on realistic event
// rows, SpeedFastest compresses about 30% faster than SpeedDefault for about the same size.
const DefaultCompressionLevel = zstd.SpeedFastest

// zstdBlockSize is the most input a streaming zstd encoder holds back before compressing it into a block, and
// zstdFrameOverhead bounds the bytes a frame adds besides its blocks: its header, the last block's header and the
// checksum.
const (
	zstdBlockSize     = int(128 * bytesize.KB)
	zstdFrameOverhead = 32
)

// maxCompressedSize bounds the compressed size of n bytes: zstd stores a block that doesn't compress as is, with a
// 3-byte header.
func maxCompressedSize(n int) int { return n + 3*(n/zstdBlockSize+1) }

// encoders holds the streaming encoders of finished chunks, by level, for the next ones. Each compresses one chunk at
// a time, so there are as many as the chunks compressed at once. It is klauspost's pure-Go zstd, as
// rudder-go-kit/compress uses for its non-cgo mode; rudder-go-kit/compress itself can't be used, since it also links
// DataDog/zstd, which needs cgo, and rudder-server is built with cgo disabled.
var encoders [zstd.SpeedBestCompression + 1]sync.Pool

func getEncoder(level zstd.EncoderLevel, w io.Writer) (*zstd.Encoder, error) {
	if enc, ok := encoders[level].Get().(*zstd.Encoder); ok {
		enc.Reset(w)
		return enc, nil
	}
	// One block at a time, as it is written: no goroutine, and at most one block held back. A 1 MB window rather than
	// the default 8 MB: event rows repeat within a few KB, so they compress as well, and 8 tables chunking at once
	// peak at about 200 MB rather than 315 MB.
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

// CompressionLevel returns the zstd level of the given name (fastest, default, better or best), and false if there is
// none of that name.
func CompressionLevel(name string) (zstd.EncoderLevel, bool) {
	ok, level := zstd.EncoderLevelFromString(name)
	return level, ok
}

// Chunk is a zstd-compressed NDJSON body holding the rows First..Last (inclusive) of the input.
type Chunk struct {
	Body     []byte
	First    int
	Last     int
	RawBytes int // the uncompressed size of its rows, newlines included
}

// NewStream returns a stream that compresses rows at the given level as they are added, in order, and passes each
// chunk to onChunk as soon as it is complete, so that only one compressed chunk is held at a time. Rows are numbered
// in the order they are added, from 0. Rows too large for a request even on their own are passed to onOversized
// instead. An unknown level means [DefaultCompressionLevel].
func NewStream(level zstd.EncoderLevel, onChunk func(Chunk), onOversized func(row int)) *Stream {
	if level < zstd.SpeedFastest || level > zstd.SpeedBestCompression {
		level = DefaultCompressionLevel
	}
	return &Stream{level: level, maxBodyBytes: maxRequestBodyBytes, onChunk: onChunk, onOversized: onOversized}
}

// Stream splits rows into request bodies that stay under the 4 MB compressed limit, at row boundaries and in order,
// compressing them as they are added. See [NewStream].
//
// Rows are written into a streaming zstd encoder, which compresses them a block at a time. A row joins the open chunk
// only if the chunk is sure to stay within the limit with it: what the encoder wrote so far, plus the most the rows it
// holds back and the row could compress to. When that isn't sure, the encoder is flushed to tell the exact size, and
// the chunk is closed if the row still might not fit. Only a chunk of a single row can end up above the limit: that
// row is oversized.
type Stream struct {
	// MaxRows is how many rows a chunk holds at most, for tests that need small chunks; 0, the default, for no limit.
	MaxRows int

	level        zstd.EncoderLevel // the level rows are compressed at
	maxBodyBytes int               // the compressed size limit of a request body
	onChunk      func(Chunk)
	onOversized  func(row int)

	enc     *zstd.Encoder // the open chunk's encoder, nil if no chunk is open
	body    *bytes.Buffer // the open chunk's compressed bytes so far
	first   int           // the number of the open chunk's first row
	next    int           // the number of the next row
	raw     int           // the open chunk's uncompressed bytes
	pending int           // of raw, the bytes the encoder may hold back, not yet in body
	err     error         // the first error: rows added after it are dropped, and Flush returns it

	json    jsonrs.Encoder    // encodes rows into scratch; created on first use
	jsonLib jsonrs.Marshaller // the JSON library rows are encoded with; nil for jsonrs.Default
	scratch bytes.Buffer
}

var newline = []byte{'\n'}

// Add adds a row, a single line of JSON. It is copied: the caller may reuse it. Once the stream has an error (see
// [Stream.Flush]), rows are dropped.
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

// fits tells whether a row of n bytes, newline included, can join the open chunk.
func (s *Stream) fits(n int) bool {
	if s.MaxRows > 0 && s.next-s.first >= s.MaxRows {
		return false
	}
	room := s.maxBodyBytes - zstdFrameOverhead
	if s.body.Len()+maxCompressedSize(s.pending+n) <= room {
		return true
	}
	if s.pending > 0 {
		_ = s.enc.Flush() // compresses what it held back, so that body tells the chunk's size
		s.pending = 0
	}
	return s.body.Len()+maxCompressedSize(n) <= room
}

// close ends the open chunk and passes it on.
func (s *Stream) close() {
	_ = s.enc.Close()
	putEncoder(s.level, s.enc)
	body, raw := s.body.Bytes(), s.raw
	s.enc, s.body, s.raw, s.pending = nil, nil, 0, 0
	if len(body) > s.maxBodyBytes { // a single row: any other chunk was checked to fit before each row joined it
		s.onOversized(s.first)
		return
	}
	s.onChunk(Chunk{Body: body, First: s.first, Last: s.next - 1, RawBytes: raw})
}

// AddJSON adds the JSON encoding of v as a row, the bytes jsonrs.Marshal returns for it. If v can't be encoded,
// nothing is added and the error is returned.
func (s *Stream) AddJSON(v any) error {
	if s.json == nil {
		lib := s.jsonLib
		if lib == nil {
			lib = jsonrs.Default
		}
		s.json = lib.NewEncoder(&s.scratch)
		s.json.SetEscapeHTML(true) // as Marshal does; some libraries' encoders don't by default
	}
	s.scratch.Reset()
	if err := s.json.Encode(v); err != nil {
		s.json = nil // a library may keep the error, or the rest of the row, for the next one, as jsoniter's does
		return err
	}
	// Some libraries' encoders end the value with a newline, as encoding/json's does, and others don't. JSON as Marshal
	// encodes it never ends with one: a newline can only be in a string, escaped.
	s.Add(bytes.TrimSuffix(s.scratch.Bytes(), newline))
	return nil
}

// Flush sends the open chunk, if any. A row added afterwards starts a new chunk. It returns the stream's first error:
// rows added after it were neither chunked nor reported oversized, so the caller must fail them. Only a zstd encoder
// that couldn't be created causes one.
func (s *Stream) Flush() error {
	if s.enc != nil {
		s.close()
	}
	return s.err
}
