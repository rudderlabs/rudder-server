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

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/utils/misc"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// Data stays raw until [decodeData], so a line parses or fails as on the classic path.
type hpEventLine struct {
	Message struct {
		Metadata struct {
			Table   string            `json:"table"`
			Columns map[string]string `json:"columns"`
		} `json:"metadata"`
		Data json.RawMessage `json:"data"`
	} `json:"message"`
	Metadata struct {
		JobID int64 `json:"job_id"`
	}
}

const readBlockBytes = 16 << 20

// Unlike classic, a long line doesn't fail the batch; an undecodable data value aborts only its event.
func (m *ManagerV2) readBatch(fileName string, eventsCount int) ([]*event, error) {
	file, err := os.Open(fileName)
	if err != nil {
		return nil, fmt.Errorf("opening file %s: %w", fileName, err)
	}
	defer func() { _ = file.Close() }()
	uuidTS := m.base.Now().Format(misc.RFC3339Milli)

	events := make([]*event, 0, eventsCount)
	decoders := make([]*lineDecoder, runtime.GOMAXPROCS(0))
	for i := range decoders {
		decoders[i] = &lineDecoder{uuidTS: uuidTS}
	}
	buf := make([]byte, readBlockBytes)
	pending := 0 // bytes of a partial line at the start of buf
	for {
		n, readErr := io.ReadFull(file, buf[pending:])
		end := pending + n
		eof := errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF)
		if readErr != nil && !eof {
			return nil, fmt.Errorf("reading file %s: %w", fileName, readErr)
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
			return nil, err
		}
		if eof {
			return events, nil
		}
		pending = copy(buf, buf[cut:end])
	}
}

func decodeLines(events []*event, block []byte, decoders []*lineDecoder) ([]*event, error) {
	parts := make([][]*event, len(decoders))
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
	line   hpEventLine
	uuidTS string
}

// Splits as a line scanner does: by \n, dropping a preceding \r.
func (d *lineDecoder) decodeAll(part []byte) ([]*event, error) {
	events := make([]*event, 0, bytes.Count(part, []byte{'\n'})+1)
	for line := range bytes.Lines(part) {
		e, err := d.decode(bytes.TrimSuffix(bytes.TrimSuffix(line, []byte{'\n'}), []byte{'\r'}))
		if err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, nil
}

func (d *lineDecoder) decode(line []byte) (*event, error) {
	d.line.Message.Metadata.Table = ""
	d.line.Message.Metadata.Columns = nil         // kept by the event
	d.line.Message.Data = d.line.Message.Data[:0] // reused: only read until it is decoded
	d.line.Metadata.JobID = 0
	if err := jsonrs.Unmarshal(line, &d.line); err != nil {
		return nil, fmt.Errorf("decoding event: %w", err)
	}
	e := &event{}
	e.Message.Metadata.Table = d.line.Message.Metadata.Table
	e.Message.Metadata.Columns = d.line.Message.Metadata.Columns
	e.Metadata.JobID = d.line.Metadata.JobID
	if data := bytes.TrimSpace(d.line.Message.Data); len(data) > 0 && string(data) != "null" {
		if data[0] != '{' {
			return nil, fmt.Errorf("decoding event: %w", errDataNotObject)
		}
		e.Message.Data, e.dataErr = decodeData(data)
	}
	if e.dataErr == nil {
		if _, ok := e.Message.Metadata.Columns[whutils.ToProviderCase(whutils.SnowpipeStreaming, "uuid_ts")]; ok && e.Message.Data == nil {
			e.Message.Data = make(map[string]any, 1) // absent data, which uuid_ts is set in
		}
		e.setUUIDTimestamp(d.uuidTS)
	}
	return e, nil
}

// Job ID order makes each append's offsets its first and last job ID; table order keeps uploads deterministic.
func tablesToSend(events []*event) []*uploadInfo {
	grouped := lo.GroupBy(events, func(e *event) string { return e.Message.Metadata.Table })
	for _, tableEvents := range grouped {
		slices.SortStableFunc(tableEvents, func(a, b *event) int { return cmp.Compare(a.Metadata.JobID, b.Metadata.JobID) })
	}
	infos := lo.MapToSlice(grouped, func(table string, tableEvents []*event) *uploadInfo {
		return &uploadInfo{
			tableName:    table,
			events:       tableEvents,
			jobIDs:       jobIDsOf(tableEvents),
			eventsSchema: schemaFromEvents(tableEvents),
			latestJobID:  tableEvents[len(tableEvents)-1].Metadata.JobID,
		}
	})
	slices.SortFunc(infos, func(a, b *uploadInfo) int { return cmp.Compare(a.latestJobID, b.latestJobID) })
	return infos
}
