package snowpipestreaming

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/utils/misc"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// Data stays raw until its row is built: decoded, it would take several times the memory.
type hpEvent struct {
	data      json.RawMessage // nil when absent or null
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

const readBlockBytes = 16 << 20

// Unlike classic, a long line doesn't fail the batch; an undecodable one does.
func (m *ManagerV2) readBatch(fileName string, eventsCount int) ([]*hpEvent, string, error) {
	file, err := os.Open(fileName)
	if err != nil {
		return nil, "", fmt.Errorf("opening file %s: %w", fileName, err)
	}
	defer func() { _ = file.Close() }()
	uuidTS := m.base.Now().Format(misc.RFC3339Milli)

	events := make([]*hpEvent, 0, eventsCount)
	decoders := make([]*lineDecoder, runtime.GOMAXPROCS(0))
	columns := &sync.Map{}
	for i := range decoders {
		decoders[i] = &lineDecoder{shared: columns, local: make(map[string]*hpColumns), names: make(map[string]string)}
	}
	buf := make([]byte, readBlockBytes)
	pending := 0 // bytes of a partial line at the start of buf
	for {
		n, readErr := io.ReadFull(file, buf[pending:])
		end := pending + n
		eof := errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF)
		if readErr != nil && !eof {
			return nil, "", fmt.Errorf("reading file %s: %w", fileName, readErr)
		}
		cut := end // end of the last whole line
		if !eof {
			cut = bytes.LastIndexByte(buf[:end], '\n') + 1
			if cut == 0 {
				buf = append(buf[:end], make([]byte, len(buf))...)
				pending = end
				continue
			}
		}
		if events, err = decodeLines(events, buf[:cut], decoders); err != nil {
			return nil, "", err
		}
		if eof {
			return events, uuidTS, nil
		}
		pending = copy(buf, buf[cut:end])
	}
}

func decodeLines(events []*hpEvent, block []byte, decoders []*lineDecoder) ([]*hpEvent, error) {
	parts := make([][]*hpEvent, len(decoders))
	var g errgroup.Group
	start := 0
	for i, d := range decoders {
		end := len(block)
		if i < len(decoders)-1 {
			end = max(start, len(block)*(i+1)/len(decoders))
			if j := bytes.IndexByte(block[end:], '\n'); j >= 0 {
				end += j + 1
			} else {
				end = len(block)
			}
		}
		part := block[start:end]
		start = end
		if len(part) == 0 {
			continue
		}
		g.Go(func() error {
			var err error
			parts[i], err = d.decodeAll(part)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	for _, part := range parts {
		events = append(events, part...)
	}
	return events, nil
}

type lineDecoder struct {
	line hpEventLine
	// shared holds columns by their JSON (string -> *hpColumns) across decoders; the first to store a set wins.
	shared  *sync.Map
	local   map[string]*hpColumns
	names   map[string]string // see [lineDecoder.intern]
	decoded map[string]string // reused
}

// Splits as a line scanner does: by \n, dropping a preceding \r.
func (d *lineDecoder) decodeAll(part []byte) ([]*hpEvent, error) {
	events := make([]*hpEvent, 0, bytes.Count(part, []byte{'\n'})+1)
	for line := range bytes.Lines(part) {
		e, err := d.decode(bytes.TrimSuffix(bytes.TrimSuffix(line, []byte{'\n'}), []byte{'\r'}))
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
	e := &hpEvent{table: d.line.Message.Metadata.Table, jobID: d.line.Metadata.JobID, lineBytes: len(line)}
	if data := bytes.TrimSpace(d.line.Message.Data); len(data) > 0 && string(data) != "null" {
		if data[0] != '{' {
			return nil, fmt.Errorf("decoding event: %w", errDataNotObject)
		}
		e.data = d.line.Message.Data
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
