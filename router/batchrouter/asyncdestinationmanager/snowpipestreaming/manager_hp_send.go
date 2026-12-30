package snowpipestreaming

import (
	"context"
	"fmt"
	"strconv"

	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

// rowChunker cuts rows into append requests.
type rowChunker interface {
	Add(row []byte)
	Flush()
	Ratio() float64
}

type laneSend struct {
	table  *preparedTable
	lane   int
	ch     *hpChannel
	events []*hpEvent
	log    logger.Logger
}

func lanesOf(sends []*preparedTable) []*laneSend {
	var lanes []*laneSend
	for _, send := range sends {
		chs := send.lanes
		parts := splitLanes(send.info.hpEvents, len(chs))
		for k, events := range parts {
			chs[k].startBelow(events[0].jobID)
			lane := &laneSend{table: send, lane: k, ch: chs[k], events: events, log: send.log}
			if len(parts) > 1 {
				lane.log = send.log.Withn(logger.NewIntField("lane", int64(k)), logger.NewStringField("channel", chs[k].ref.Channel))
			}
			lanes = append(lanes, lane)
		}
	}
	return lanes
}

// sendRows sends each lane as its own stream of appends, up to uploadConcurrency at a time. Lanes share nothing.
func (m *ManagerV2) sendRows(ctx context.Context, sends []*preparedTable) []sentRows {
	lanes := lanesOf(sends)
	concurrency := concurrencyLimit(m.config.uploadConcurrency)
	results := make([]sentRows, len(lanes))
	var g errgroup.Group
	g.SetLimit(concurrency)
	for i, lane := range lanes {
		g.Go(func() error {
			res, reopened := m.appendRows(ctx, lane.ch, lane.table.info, lane.events, lane.log)
			lane.events = nil // each event was released as it was sent
			lane.log.Debugn("Sent events", logger.NewIntField("importing", int64(len(res.importingJobs))))
			results[i] = sentRows{tableResult: res, table: lane.table.info.tableName, reopened: reopened}
			return nil
		})
	}
	_ = g.Wait()
	for _, send := range sends {
		send.info.hpEvents = nil
		m.stats.tableLanes.Observe(float64(len(send.lanes)))
	}
	return results
}

// Events are released as their rows are built. After a failed append the rest is still chunked, so rows to abort are
// aborted rather than retried.
func (m *ManagerV2) appendRows(ctx context.Context, ch *hpChannel, info *uploadInfo, events []*hpEvent, log logger.Logger) (res tableResult, reopened *hpChannel) {
	table := info.tableName
	var (
		jobIDs                   = make([]int64, 0, len(events)) // by row number
		sent                     []restapi.Chunk                 // without their bodies
		appendErr                error
		oversized, unmarshalable []int64
		marshalErr               error
		row                      []byte
		decoded                  = make(map[string]any)
	)
	onChunk := func(chunk restapi.Chunk) {
		if appendErr != nil {
			res.failedJobs = append(res.failedJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		err := m.appendChunk(ctx, ch, chunk, jobIDs[chunk.FirstRow], jobIDs[chunk.LastRow])
		sent = append(sent, restapi.Chunk{FirstRow: chunk.FirstRow, LastRow: chunk.LastRow})
		if err == nil {
			res.importingJobs = append(res.importingJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		log.Warnn("Failed to append rows, reopening the channel", logger.NewIntField("chunk", int64(len(sent)-1)), obskit.Error(err))
		appendErr = err
		res.importingJobs, res.failedJobs, reopened = m.settleFailedAppend(ctx, ch, table, sent, len(sent)-1, jobIDs, log)
		res.failedReason = err.Error()
	}
	stream, err := m.newStream(onChunk, func(row int) { oversized = append(oversized, jobIDs[row]) })
	if err != nil {
		res.failedJobs = lo.Map(events, func(e *hpEvent, _ int) int64 { return e.jobID })
		res.failedReason = fmt.Sprintf("chunking rows: %v", err)
		return res, nil
	}
	for i, e := range events {
		events[i] = nil
		var err error
		row, err = info.rows.build(row[:0], e, decoded)
		if err != nil {
			unmarshalable, marshalErr = append(unmarshalable, e.jobID), err
			continue
		}
		// The job ID goes first: adding a row too large to wait for others sends it right away.
		jobIDs = append(jobIDs, e.jobID)
		stream.Add(row)
	}
	stream.Flush()
	if ratio := stream.Ratio(); ratio > 0 {
		ch.chunkRatio = ratio
	}
	if reopened != nil {
		reopened.chunkRatio = ch.chunkRatio
	}
	if len(oversized) > 0 {
		res.abort(oversized, "some events were aborted because they exceed the 4 MB request limit even when compressed")
	}
	if len(unmarshalable) > 0 {
		res.abort(unmarshalable, fmt.Sprintf("marshalling event: %v", marshalErr))
	}
	if n := len(res.importingJobs); n > 0 {
		res.imported = m.newImportInfo(ch, table, res.importingJobs[n-1], n)
		res.imported.StartOffset = strconv.FormatInt(res.importingJobs[0], 10)
	}
	return res, reopened
}

func (m *ManagerV2) appendChunk(ctx context.Context, ch *hpChannel, chunk restapi.Chunk, start, end int64) (err error) {
	defer m.stats.apiTimer("append_rows", &err)()
	m.stats.requestBodySize.Observe(float64(len(chunk.Body)))
	endOffset := strconv.FormatInt(end, 10)
	res, err := m.api.AppendRows(ctx, ch.ref, restapi.AppendRowsRequest{
		ContinuationToken: ch.continuationToken,
		StartOffsetToken:  strconv.FormatInt(start, 10),
		EndOffsetToken:    endOffset,
		Body:              chunk.Body,
		RawBytes:          chunk.RawBytes,
	})
	if err != nil {
		return err
	}
	ch.continuationToken = res.NextContinuationToken
	ch.appendedOffset = endOffset
	return nil
}

func chunkRows(c restapi.Chunk, jobIDs []int64) []int64 {
	return jobIDs[c.FirstRow : c.LastRow+1]
}

// The failed append may have landed: reopen, import chunks up to the committed offset, fail the rest.
func (m *ManagerV2) settleFailedAppend(ctx context.Context, ch *hpChannel, table string, chunks []restapi.Chunk, failed int, jobIDs []int64, log logger.Logger) (importing, failedJobs []int64, reopened *hpChannel) {
	// The table may have been dropped or replaced: read its columns again next time.
	m.forgetTableSchema(ch.ref.Schema, table)
	if failed > 0 {
		// Wait for the chunks accepted before the failure, so the reopen doesn't discard them.
		m.awaitPendingCommits(ctx, ch.ref, []string{
			strconv.FormatInt(jobIDs[chunks[failed-1].LastRow], 10),
			strconv.FormatInt(jobIDs[chunks[failed].LastRow], 10),
		})
	}
	reopened, err := m.openChannel(ctx, ch.ref, ch)
	if err != nil {
		log.Warnn("Failed to reopen channel after a failed append, its rows are left for poll to settle", obskit.Error(err))
		ch.isBroken = true
		return chunkJobIDs(chunks[:failed+1], jobIDs), nil, nil
	}

	landed := -1
	// Unchanged, none of the chunks landed. Each append commits whole, at its own offset, so match it exactly.
	if committed := reopened.committedOffset; committed != ch.committedOffset {
		for i := failed; i >= 0; i-- {
			if strconv.FormatInt(jobIDs[chunks[i].LastRow], 10) == committed {
				landed = i
				break
			}
		}
	}
	return chunkJobIDs(chunks[:landed+1], jobIDs), chunkJobIDs(chunks[landed+1:], jobIDs), reopened
}

func chunkJobIDs(chunks []restapi.Chunk, jobIDs []int64) []int64 {
	return lo.FlatMap(chunks, func(c restapi.Chunk, _ int) []int64 { return chunkRows(c, jobIDs) })
}

func newStreamChunker(level zstd.EncoderLevel, onChunk func(restapi.Chunk), onOversized func(int)) (rowChunker, error) {
	s, err := restapi.NewStream(level, onChunk, onOversized)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (m *ManagerV2) newStream(onChunk func(restapi.Chunk), onOversized func(int)) (rowChunker, error) {
	return m.newChunker(m.compressionLevel(), onChunk, onOversized)
}

// An unknown level name falls back to the default, like an unset one.
func (m *ManagerV2) compressionLevel() zstd.EncoderLevel {
	if ok, level := zstd.EncoderLevelFromString(m.config.compressionLevel.Load()); ok {
		return level
	}
	return restapi.DefaultCompressionLevel
}

func (m *ManagerV2) newImportInfo(ch *hpChannel, table string, last int64, count int) *importInfo {
	return &importInfo{
		ChannelID: ch.ref.Channel,
		Offset:    strconv.FormatInt(last, 10),
		Table:     table,
		Count:     count,
		Version:   versionHP,
	}
}
