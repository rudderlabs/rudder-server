package snowpipestreaming

import (
	"context"
	"fmt"
	"slices"

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

type reopening struct {
	ref        restapi.ChannelRef
	table      string
	imports    []*importInfo
	ch         *hpChannel
	err        error
	lastStatus *restapi.ChannelStatus
	skipped    bool // recovery ran out of time before reopening the channel
}

// Reopening stops retried jobs from also committing later; the committed offset at reopen is final. Returns the
// imports left for the next poll: unreopened, or past recoveryTimeout. Started reopens aren't cancelled.
func (m *ManagerV2) recoverFailedImports(ctx context.Context, database string, failed []*importInfo) (deferred []*importInfo) {
	reopenings := m.channelsToReopen(database, failed)
	budget, cancel := context.WithTimeout(ctx, m.config.recoveryTimeout.Load())
	defer cancel()
	var g errgroup.Group
	g.SetLimit(concurrencyLimit(m.config.pollConcurrency))
	for _, r := range reopenings {
		g.Go(func() error {
			select {
			case <-budget.Done():
				r.skipped = true
				return nil
			default:
			}
			// Wait so the reopen doesn't discard rows about to land.
			r.lastStatus = m.awaitPendingCommits(budget, r.ref, lo.Map(r.imports, func(info *importInfo, _ int) string { return info.Offset }))
			r.ch, r.err = m.openChannel(ctx, r.ref)
			return nil
		})
	}
	_ = g.Wait()
	for _, r := range reopenings {
		if r.skipped {
			deferred = append(deferred, r.imports...)
			continue
		}
		// Rejections counted while waiting still abort, except after a restart.
		previous := m.channelFor(r.imports[0])
		if r.lastStatus != nil && previous != nil {
			m.recordRowErrors(m.logger.Withn(logger.NewStringField("table", r.table), logger.NewStringField("channel", r.ref.Channel)), previous, r.lastStatus)
		}
		if !m.recordReopening(r, previous) {
			deferred = append(deferred, r.imports...)
		}
	}
	return deferred
}

// Columns are forgotten: the channels are invalid or gone, maybe with their tables.
func (m *ManagerV2) channelsToReopen(database string, failed []*importInfo) []*reopening {
	var reopenings []*reopening
	byRef := make(map[restapi.ChannelRef]*reopening)
	for _, info := range failed {
		if info.Aborted && info.FailedJobIds == nil {
			continue // its rows committed: nothing to recover, and the abort stands
		}
		if info.settled {
			continue // settled by an earlier poll of the batch
		}
		m.forgetTableSchema(info.Schema, info.Table)
		ref := restapi.ChannelRef{PipeRef: pipeOf(info, database), Channel: info.ChannelID}
		r, ok := byRef[ref]
		if !ok {
			r = &reopening{ref: ref, table: info.Table}
			byRef[ref] = r
			reopenings = append(reopenings, r)
		}
		if !slices.Contains(r.imports, info) { // an import can be listed twice
			r.imports = append(r.imports, info)
		}
	}
	return reopenings
}

// A failed reopen sends imports back in progress, unless the table is gone or recovery timed out. previous is the
// channel before the reopen, nil if unknown.
func (m *ManagerV2) recordReopening(r *reopening, previous *hpChannel) bool {
	log := m.logger.Withn(logger.NewStringField("table", r.table), logger.NewStringField("channel", r.ref.Channel))
	if r.err != nil {
		warnAPIError(log, "Failed to reopen channel of failed import", r.err, logger.NewIntField("imports", int64(len(r.imports))))
		m.recordChannel(r.table, r.ref.Channel, nil, r.err)
		if isTableGone(r.err) {
			return true
		}
		if m.recoveryTimedOut() {
			log.Warnn("Failing imports whose channel can't be reopened", obskit.Error(r.err))
			for _, info := range r.imports {
				info.settled = true
				info.Reason = fmt.Sprintf("%s; reopening channel %s of table %s: %v", info.Reason, r.ref.Channel, r.table, r.err)
			}
			return true
		}
		for _, info := range r.imports {
			m.requeue(info)
		}
		return false
	}
	if previous != nil {
		// Reopening undoes neither the channel's rejections nor how compressible its rows are.
		r.ch.rejectedRows, r.ch.lastRejectedOffset = previous.rejectedRows, previous.lastRejectedOffset
		r.ch.chunkRatio = previous.chunkRatio
	}
	m.recordChannel(r.table, r.ref.Channel, r.ch, nil)

	for _, info := range r.imports {
		info.settled = true
		state, failedRange, _ := resolveImport(r.ch.committedOffset, "", info.Offset)
		switch state {
		case importCommitted:
			clearFailure(info)
			if m.abortIfRejected(log, r.ch.rejection(), info) {
				continue
			}
			log.Infon("Import committed before its channel was reopened", logger.NewStringField("committedOffset", r.ch.committedOffset))
		case importFailed:
			info.Aborted, info.AbortedJobIds, info.FailedJobIds = false, nil, failedRange
			m.abortIfRejectedCommitted(log, r.ch.rejection(), info, failedRange)
		}
	}
	return true
}

// Without a client nothing discards uncommitted rows, so the batch waits for [ManagerV2.recoveryTimedOut].
// canReopen is false when the imports' channels can't be reopened: no API, or no database to reopen them in.
func (m *ManagerV2) failAll(ctx context.Context, infos []*importInfo, err error, canReopen bool) common.PollStatusResponse {
	if !canReopen && !m.recoveryTimedOut() {
		m.logger.Warnn("Can't check or reopen the imports' channels, polling again", obskit.Error(err))
		m.startPollingTimer()
		return common.PollStatusResponse{InProgress: true}
	}
	m.logger.Warnn("Failing all imports", obskit.Error(err))
	for _, info := range infos {
		if _, done := m.state.polled[importKey(info)]; !done {
			m.markFailed(info, nil, err.Error())
		}
	}
	if !canReopen {
		return m.finishBatch(lo.Map(infos, func(info *importInfo, _ int) *importInfo { return m.state.polled[importKey(info)] }))
	}
	return m.settle(ctx, "", infos) // each import records its database
}

// Assumes accepted rows commit or drop well within 2x the stuck threshold; if not, failing them could duplicate.
func (m *ManagerV2) recoveryTimedOut() bool {
	start := m.state.pollingStartTime
	return !start.IsZero() && m.now().Sub(start) > 2*m.config.stuckPipelineTime.Load()
}
