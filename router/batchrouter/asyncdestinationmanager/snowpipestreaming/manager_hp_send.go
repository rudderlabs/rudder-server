package snowpipestreaming

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

type laneSend struct {
	table  *preparedTable
	lane   int
	ch     *hpChannel
	events []*hpEvent
	log    func() logger.Logger
}

func lanesOf(sends []*preparedTable) []*laneSend {
	var lanes []*laneSend
	for _, send := range sends {
		chs := send.lanes
		parts := splitLanes(send.info.hpEvents, len(chs))
		for k, events := range parts {
			lane := &laneSend{table: send, lane: k, ch: chs[k], events: events, log: send.log}
			if len(parts) > 1 {
				lane.log = sync.OnceValue(func() logger.Logger {
					return send.log().Withn(logger.NewIntField("lane", int64(k)), logger.NewStringField("channel", chs[k].ref.Channel))
				})
			}
			lanes = append(lanes, lane)
		}
	}
	return lanes
}

// sendRows sends each lane as its own stream of appends, up to uploadConcurrency at a time. Lanes share nothing.
// Duplicates are counted first, before any event is released.
func (m *ManagerV2) sendRows(ctx context.Context, sends []*preparedTable) []sentRows {
	lanes := lanesOf(sends)
	concurrency := concurrencyLimit(m.config.uploadConcurrency)
	var g errgroup.Group
	g.SetLimit(concurrency)
	for _, send := range sends {
		g.Go(func() error {
			m.countDuplicates(send.log, send.info, lo.Filter(lanes, func(l *laneSend, _ int) bool { return l.table == send }))
			return nil
		})
	}
	_ = g.Wait()

	results := make([]sentRows, len(lanes))
	g = errgroup.Group{}
	g.SetLimit(concurrency)
	for i, lane := range lanes {
		g.Go(func() error {
			res, reopened := m.appendRows(ctx, lane.ch, lane.table.info, lane.events, lane.log)
			lane.events = nil // each event was released as it was sent
			lane.log().Debugn("Sent events", logger.NewIntField("importing", int64(len(res.importingJobs))))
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

// Events are released once their row is built, so about one chunk is held at a time. After a failed append the rest
// is still chunked, so rows to abort are aborted rather than retried.
func (m *ManagerV2) appendRows(ctx context.Context, ch *hpChannel, info *uploadInfo, events []*hpEvent, log func() logger.Logger) (res tableResult, reopened *hpChannel) {
	table := info.tableName
	var (
		jobIDs                   = make([]int64, 0, len(events)) // by row number
		handled                  int                             // rows passed to onChunk or onOversized
		sent                     []restapi.Chunk                 // without their bodies
		appendErr                error
		oversized, unmarshalable []int64
		marshalErr               error
		appendTook, buildTook    time.Duration
		row                      []byte
		decoded                  = make(map[string]any)
	)
	start := time.Now()
	onChunk := func(chunk restapi.Chunk) {
		handled = chunk.Last + 1
		if appendErr != nil {
			res.failedJobs = append(res.failedJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		appendStart := time.Now()
		err := m.appendChunk(ctx, ch, chunk, jobIDs[chunk.First], jobIDs[chunk.Last])
		sent = append(sent, restapi.Chunk{First: chunk.First, Last: chunk.Last})
		if err == nil {
			appendTook += time.Since(appendStart)
			res.importingJobs = append(res.importingJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		warnAPIError(log(), "Failed to append rows, reopening the channel", err, logger.NewIntField("chunk", int64(len(sent)-1)))
		appendErr = err
		res.importingJobs, res.failedJobs, reopened = m.settleFailedAppend(ctx, ch, table, sent, len(sent)-1, jobIDs, log())
		res.failedReason = err.Error()
		appendTook += time.Since(appendStart)
	}
	stream := m.newStream(onChunk, func(row int) {
		handled = row + 1
		oversized = append(oversized, jobIDs[row])
	})
	for i, e := range events {
		events[i] = nil
		buildStart := time.Now()
		var err error
		row, err = info.rows.build(row[:0], e, decoded)
		buildTook += time.Since(buildStart)
		if err != nil {
			unmarshalable, marshalErr = append(unmarshalable, e.jobID), err
			continue
		}
		// The job ID goes first: adding a row too large to wait for others sends it right away.
		jobIDs = append(jobIDs, e.jobID)
		stream.Add(row)
	}
	if err := stream.Flush(); err != nil { // the rows not chunked are retried
		res.failedJobs = append(res.failedJobs, jobIDs[handled:]...)
		res.failedReason = fmt.Sprintf("chunking rows: %v", err)
	}
	if ratio := stream.Ratio(); ratio > 0 {
		ch.chunkRatio = ratio
	}
	if reopened != nil {
		reopened.chunkRatio = ch.chunkRatio
	}
	m.stats.tableStep("marshal").SendTiming(buildTook)
	m.stats.tableStep("chunk").SendTiming(time.Since(start) - buildTook - appendTook)
	m.stats.tableStep("append").SendTiming(appendTook)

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

// countDuplicates only counts likely duplicates: repeated job IDs, and job IDs at or below the lane's committed offset,
// which doesn't prove they landed.
func (m *ManagerV2) countDuplicates(log func() logger.Logger, info *uploadInfo, lanes []*laneSend) {
	if info.tableName == whutils.ToProviderCase(whutils.SnowpipeStreaming, whutils.UsersTable) {
		return
	}
	report := func(n int, reason string, counter stats.Counter) {
		if n > 0 {
			log().Warnn("Duplicate ids found in the events", logger.NewIntField("duplicateEvents", int64(n)), logger.NewStringField("reason", reason))
			counter.Count(n)
		}
	}
	report(info.rows.duplicates, "batch", m.stats.duplicateEventsInBatch)
	var n int
	for _, lane := range lanes {
		committed, err := strconv.ParseInt(lane.ch.committedOffset, 10, 64)
		if err != nil {
			continue
		}
		n += lo.CountBy(lane.events, func(e *hpEvent) bool { return e.jobID >= 0 && e.jobID <= committed })
	}
	report(n, "offset", m.stats.duplicateEventsDueToOffset)
}
