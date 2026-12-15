package snowpipestreaming

import (
	"bufio"
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/utils/misc"
)

const chunkBytes = 4 * bytesize.MB

// Unlike classic, a long line doesn't fail the batch.
func (m *ManagerV2) readBatch(fileName string) ([]*event, error) {
	file, err := os.Open(fileName)
	if err != nil {
		return nil, fmt.Errorf("opening file %s: %w", fileName, err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("reading file %s: %w", fileName, err)
	}
	uuidTS := m.now().Format(misc.RFC3339Milli)

	parts := make([][]*event, info.Size()/chunkBytes+1) // every chunk but the last holds at least chunkBytes
	r := bufio.NewReader(file)
	var g errgroup.Group
	g.SetLimit(concurrencyLimit(m.config.decodeConcurrency))
	for i := 0; ; i++ {
		chunk, readErr := readChunk(r)
		if len(chunk) > 0 {
			g.Go(func() (err error) {
				parts[i], err = decodeAll(chunk, uuidTS)
				return err
			})
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			_ = g.Wait()
			return nil, fmt.Errorf("reading file %s: %w", fileName, readErr)
		}
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return slices.Concat(parts...), nil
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

// A line's \r\n needs no trimming: JSON allows trailing whitespace.
func decodeAll(part []byte, uuidTS string) ([]*event, error) {
	var events []*event
	for line := range bytes.Lines(part) {
		e, err := decodeEvent(line, uuidTS)
		if err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, nil
}

// As classic, a line that can't be decoded fails the batch. Data must be an object: null would leave no map for uuid_ts.
func decodeEvent(raw []byte, uuidTS string) (*event, error) {
	var e event
	if err := jsonrs.Unmarshal(raw, &e); err != nil {
		return nil, fmt.Errorf("decoding event: %w", err)
	}
	if e.Message.Data == nil {
		return nil, fmt.Errorf("decoding event of job %d: message.data is missing", e.Metadata.JobID)
	}
	e.setUUIDTimestamp(uuidTS)
	return &e, nil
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
