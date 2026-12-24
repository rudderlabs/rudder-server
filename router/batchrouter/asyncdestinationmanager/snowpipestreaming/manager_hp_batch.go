package snowpipestreaming

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/utils/misc"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const chunkBytes = 4 * bytesize.MB

// Data stays raw until its row is built: decoded, it would take several times the memory.
type hpEvent struct {
	data      json.RawMessage // as stored: an object, checked when read
	columns   *hpColumns      // nil when absent or null
	table     string
	jobID     int64
	lineBytes int // see [uploadInfo.rawBytes]
}

// Shared by events with the same columns, as a list with interned names: a batch can have hundreds of thousands.
type hpColumns struct {
	columns []columnType
}

type columnType struct{ name, typ string }

// Data stays raw, so a line parses or fails as on the classic path.
type hpEventLine struct {
	Message struct {
		Metadata struct {
			Table   string          `json:"table"`
			Columns json.RawMessage `json:"columns"`
		} `json:"metadata"`
		Data json.RawMessage `json:"data"`
	} `json:"message"`
	Metadata struct {
		JobID int64 `json:"job_id"`
	}
}

type lineDecoder struct {
	line hpEventLine
	// shared holds columns by their JSON (string -> *hpColumns) across decoders; the first to store a set wins.
	shared  *sync.Map
	local   map[string]*hpColumns
	names   map[string]string // see [lineDecoder.intern]
	decoded map[string]string // reused
}

// Unlike classic, a long line doesn't fail the batch.
func (m *ManagerV2) readBatch(fileName string) ([]*hpEvent, string, error) {
	file, err := os.Open(fileName)
	if err != nil {
		return nil, "", fmt.Errorf("opening file %s: %w", fileName, err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return nil, "", fmt.Errorf("reading file %s: %w", fileName, err)
	}
	uuidTS := m.now().Format(misc.RFC3339Milli)

	parts := make([][]*hpEvent, info.Size()/chunkBytes+1) // every chunk but the last holds at least chunkBytes
	columns := &sync.Map{}                                // shared by the chunks' decoders
	r := bufio.NewReader(file)
	var g errgroup.Group
	g.SetLimit(concurrencyLimit(m.config.decodeConcurrency))
	for i := 0; ; i++ {
		chunk, readErr := readChunk(r)
		if len(chunk) > 0 {
			g.Go(func() (err error) {
				parts[i], err = newLineDecoder(columns).decodeAll(chunk)
				return err
			})
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			_ = g.Wait()
			return nil, "", fmt.Errorf("reading file %s: %w", fileName, readErr)
		}
	}
	if err := g.Wait(); err != nil {
		return nil, "", err
	}
	return slices.Concat(parts...), uuidTS, nil
}

// readChunk reads chunkBytes, then the rest of the line it ends in. It returns io.EOF with the file's last chunk.
func readChunk(r *bufio.Reader) ([]byte, error) {
	chunk := make([]byte, chunkBytes, chunkBytes+chunkBytes/4) // room for the rest of the line
	n, err := io.ReadFull(r, chunk)
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return chunk[:n], io.EOF
	case err != nil:
		return nil, err
	}
	rest, err := r.ReadBytes('\n')
	return append(chunk, rest...), err
}

func newLineDecoder(shared *sync.Map) *lineDecoder {
	return &lineDecoder{shared: shared, local: make(map[string]*hpColumns), names: make(map[string]string)}
}

// A line's \r\n needs no trimming: JSON allows trailing whitespace.
func (d *lineDecoder) decodeAll(part []byte) ([]*hpEvent, error) {
	var events []*hpEvent
	for line := range bytes.Lines(part) {
		e, err := d.decode(line)
		if err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, nil
}

func (d *lineDecoder) decode(line []byte) (*hpEvent, error) {
	d.line.Message.Metadata.Table = ""
	d.line.Message.Metadata.Columns = d.line.Message.Metadata.Columns[:0] // reused: only read until it is looked up
	d.line.Message.Data = nil                                             // a fresh copy per event
	d.line.Metadata.JobID = 0
	if err := jsonrs.Unmarshal(line, &d.line); err != nil {
		return nil, fmt.Errorf("decoding event: %w", err)
	}
	e := &hpEvent{table: d.line.Message.Metadata.Table, jobID: d.line.Metadata.JobID, data: d.line.Message.Data, lineBytes: len(line)}
	// As classic, data that isn't an object fails the batch: the transformer always sends one.
	if data := bytes.TrimSpace(e.data); len(data) == 0 || data[0] != '{' {
		return nil, fmt.Errorf("decoding event of job %d: message.data isn't an object", e.jobID)
	}
	if columns := bytes.TrimSpace(d.line.Message.Metadata.Columns); len(columns) > 0 && string(columns) != "null" {
		var err error
		if e.columns, err = d.columns(columns); err != nil {
			return nil, fmt.Errorf("decoding event columns: %w", err)
		}
	}
	return e, nil
}

func (d *lineDecoder) columns(raw []byte) (*hpColumns, error) {
	if c, ok := d.local[string(raw)]; ok {
		return c, nil
	}
	key := string(raw)
	c, ok := d.shared.Load(key)
	if !ok {
		decoded, err := d.decodeColumns(raw)
		if err != nil {
			return nil, err
		}
		c, _ = d.shared.LoadOrStore(key, decoded)
	}
	d.local[key] = c.(*hpColumns)
	return d.local[key], nil
}

// Keeps the last of duplicate names, as decoding into a map does.
func (d *lineDecoder) decodeColumns(raw []byte) (*hpColumns, error) {
	if d.decoded == nil {
		d.decoded = make(map[string]string)
	}
	clear(d.decoded)
	if err := jsonrs.Unmarshal(raw, &d.decoded); err != nil {
		return nil, err
	}
	c := &hpColumns{columns: make([]columnType, 0, len(d.decoded))}
	for name, typ := range d.decoded {
		c.columns = append(c.columns, columnType{name: d.intern(name), typ: d.intern(typ)})
	}
	slices.SortFunc(c.columns, func(a, b columnType) int { return strings.Compare(a.name, b.name) })
	return c, nil
}

// Columns share their names and types rather than each holding a copy.
func (d *lineDecoder) intern(s string) string {
	if kept, ok := d.names[s]; ok {
		return kept
	}
	d.names[s] = s
	return s
}

// Each column's type comes from the first event that has it, as in [schemaFromEvents].
func schemaOfColumns(events []*hpEvent) whutils.ModelTableSchema {
	schema := make(whutils.ModelTableSchema)
	var last *hpColumns
	for _, e := range events {
		if e.columns == nil || e.columns == last {
			continue
		}
		last = e.columns
		for _, c := range e.columns.columns {
			if _, ok := schema[c.name]; !ok {
				schema[c.name] = c.typ
			}
		}
	}
	return schema
}

// Job ID order makes each append's offsets its first and last job ID; table order keeps uploads deterministic.
func tablesToSend(events []*hpEvent, uuidTS string) []*uploadInfo {
	grouped := lo.GroupBy(events, func(e *hpEvent) string { return e.table })
	for _, tableEvents := range grouped {
		slices.SortStableFunc(tableEvents, func(a, b *hpEvent) int { return cmp.Compare(a.jobID, b.jobID) })
	}
	infos := lo.MapToSlice(grouped, func(table string, tableEvents []*hpEvent) *uploadInfo {
		return &uploadInfo{
			tableName:    table,
			hpEvents:     tableEvents,
			jobIDs:       lo.Map(tableEvents, func(e *hpEvent, _ int) int64 { return e.jobID }),
			eventsSchema: schemaOfColumns(tableEvents),
			latestJobID:  tableEvents[len(tableEvents)-1].jobID,
			rawBytes:     lo.SumBy(tableEvents, func(e *hpEvent) int { return e.lineBytes }),
			uuidTS:       uuidTS,
		}
	})
	slices.SortFunc(infos, func(a, b *uploadInfo) int { return cmp.Compare(a.latestJobID, b.latestJobID) })
	return infos
}

func (c *hpColumns) typeOf(name string) string {
	if c == nil {
		return ""
	}
	i, ok := slices.BinarySearchFunc(c.columns, name, func(col columnType, name string) int { return strings.Compare(col.name, name) })
	if !ok {
		return ""
	}
	return c.columns[i].typ
}
