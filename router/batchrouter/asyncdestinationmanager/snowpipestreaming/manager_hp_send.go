package snowpipestreaming

import (
	"context"
	"fmt"
	"strconv"

	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

// sendRows sends each table as its own stream of appends, up to uploadConcurrency at a time. Tables share nothing.
func (m *ManagerV2) sendRows(ctx context.Context, sends []*preparedTable) []sentRows {
	results := make([]sentRows, len(sends))
	var g errgroup.Group
	g.SetLimit(concurrencyLimit(m.config.uploadConcurrency))
	for i, send := range sends {
		g.Go(func() error {
			res, reopened := m.appendRows(ctx, send.ch, send.info.tableName, send.info.events, send.log)
			send.info.events = nil // each event was released as it was sent
			send.log().Debugn("Sent events", logger.NewIntField("importing", int64(len(res.importingJobs))))
			results[i] = sentRows{tableResult: res, table: send.info.tableName, reopened: reopened}
			return nil
		})
	}
	_ = g.Wait()
	return results
}

// Events are released once marshalled, so about one chunk is held at a time. After a failed append the rest is
// still chunked, so rows to abort are aborted rather than retried.
func (m *ManagerV2) appendRows(ctx context.Context, ch *hpChannel, table string, events []*event, log func() logger.Logger) (res tableResult, reopened *hpChannel) {
	var (
		jobIDs                   = make([]int64, 0, len(events)) // by row number
		handled                  int                             // rows passed to onChunk or onOversized
		sent                     []restapi.Chunk                 // without their bodies
		appendErr                error
		oversized, unmarshalable []int64
		marshalErr               error
	)
	onChunk := func(chunk restapi.Chunk) {
		handled = chunk.Last + 1
		if appendErr != nil {
			res.failedJobs = append(res.failedJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		err := m.appendChunk(ctx, ch, chunk, jobIDs[chunk.First], jobIDs[chunk.Last])
		sent = append(sent, restapi.Chunk{First: chunk.First, Last: chunk.Last})
		if err == nil {
			res.importingJobs = append(res.importingJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		warnAPIError(log(), "Failed to append rows, reopening the channel", err, logger.NewIntField("chunk", int64(len(sent)-1)))
		appendErr = err
		res.importingJobs, res.failedJobs, reopened = m.settleFailedAppend(ctx, ch, table, sent, len(sent)-1, jobIDs, log())
		res.failedReason = err.Error()
	}
	stream := m.newStream(onChunk, func(row int) {
		handled = row + 1
		oversized = append(oversized, jobIDs[row])
	})
	for i, e := range events {
		events[i] = nil
		if e.dataErr != nil {
			unmarshalable, marshalErr = append(unmarshalable, e.Metadata.JobID), e.dataErr
			continue
		}
		// The job ID goes first: adding a row too large to wait for others sends it right away.
		jobIDs = append(jobIDs, e.Metadata.JobID)
		row, err := jsonrs.Marshal(e.Message.Data)
		if err != nil {
			jobIDs = jobIDs[:len(jobIDs)-1]
			unmarshalable, marshalErr = append(unmarshalable, e.Metadata.JobID), err
			continue
		}
		stream.Add(row)
	}
	if err := stream.Flush(); err != nil { // the rows not chunked are retried
		res.failedJobs = append(res.failedJobs, jobIDs[handled:]...)
		res.failedReason = fmt.Sprintf("chunking rows: %v", err)
	}
	if len(oversized) > 0 {
		res.abort(oversized, "some events were aborted because they exceed the 4 MB request limit even when compressed")
	}
	if len(unmarshalable) > 0 {
		res.abort(unmarshalable, fmt.Sprintf("marshalling event: %v", marshalErr))
	}
	if n := len(res.importingJobs); n > 0 {
		res.imported = m.newImportInfo(ch, table, res.importingJobs[n-1], n)
	}
	return res, reopened
}

func (m *ManagerV2) newStream(onChunk func(restapi.Chunk), onOversized func(row int)) *restapi.Stream {
	s := restapi.NewStream(m.compressionLevel(), onChunk, onOversized)
	s.MaxRows = m.maxChunkRows
	return s
}

func (m *ManagerV2) compressionLevel() zstd.EncoderLevel {
	name := m.config.compressionLevel.Load()
	level, ok := restapi.CompressionLevel(name)
	if !ok {
		level = restapi.DefaultCompressionLevel
		m.invalidLevelMu.Lock()
		if m.invalidLevelWarned != name {
			m.invalidLevelWarned = name
			m.logger.Warnn("Invalid SnowpipeStreaming.HP.compressionLevel, compressing at the default level instead",
				logger.NewStringField("compressionLevel", name),
				logger.NewStringField("defaultLevel", restapi.DefaultCompressionLevel.String()),
			)
		}
		m.invalidLevelMu.Unlock()
	}
	return level
}

// The failed append may have landed: reopen, import chunks up to the committed offset, fail the rest.
func (m *ManagerV2) settleFailedAppend(ctx context.Context, ch *hpChannel, table string, chunks []restapi.Chunk, failed int, jobIDs []int64, log logger.Logger) (importing, failedJobs []int64, reopened *hpChannel) {
	// The table may have been dropped or replaced: read its columns again next time.
	m.forgetTableSchema(ch.ref.Schema, table)
	if failed > 0 {
		// Wait for the chunks accepted before the failure, so the reopen doesn't discard them.
		m.awaitPendingCommits(ctx, ch.ref, []string{
			strconv.FormatInt(jobIDs[chunks[failed-1].Last], 10),
			strconv.FormatInt(jobIDs[chunks[failed].Last], 10),
		})
	}
	reopened, err := m.openChannel(ctx, ch.ref)
	if err != nil {
		warnAPIError(log, "Failed to reopen channel after a failed append, its rows are left for poll to settle", err)
		ch.isBroken = true
		return chunkJobIDs(chunks[:failed+1], jobIDs), nil, nil
	}

	landed := -1
	if committed := reopened.committedOffset; committed != ch.committedOffset {
		for i := failed; i >= 0; i-- {
			if strconv.FormatInt(jobIDs[chunks[i].Last], 10) == committed {
				landed = i
				break
			}
		}
	}
	return chunkJobIDs(chunks[:landed+1], jobIDs), chunkJobIDs(chunks[landed+1:], jobIDs), reopened
}

func chunkRows(c restapi.Chunk, jobIDs []int64) []int64 {
	return jobIDs[c.First : c.Last+1]
}

func (m *ManagerV2) newImportInfo(ch *hpChannel, table string, last int64, count int) *importInfo {
	return &importInfo{
		ChannelID: ch.ref.Channel,
		Offset:    strconv.FormatInt(last, 10),
		Table:     table,
		Count:     count,
		Version:   versionHP,
		Schema:    ch.ref.Schema,
		Database:  ch.ref.Database,
	}
}

func chunkJobIDs(chunks []restapi.Chunk, jobIDs []int64) []int64 {
	return lo.FlatMap(chunks, func(c restapi.Chunk, _ int) []int64 { return chunkRows(c, jobIDs) })
}
