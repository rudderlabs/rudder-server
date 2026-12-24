package snowpipestreaming

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// At most one append in flight per channel; one channel per table lane.
type hpChannel struct {
	ref               restapi.ChannelRef
	usedInBatch       int64     // the last upload ([hpState.batches]) that used it: idle lanes are forgotten
	continuationToken string    // replaced after every call: a stale one is rejected and the channel reopened
	appendedOffset    string    // empty after an open, which discards uncommitted rows
	appendedAt        time.Time // when appendedOffset was accepted, to time its commit
	committedOffset   string
	rowsErrorBaseline int64
	// Counted since the last upload: errors can show up after the import commits.
	rejectedRows       int64
	lastRejectedOffset string
	uploadStartOffset  string // committed when the upload started: rejections at or below it are earlier batches'
	isBroken           bool
	chunkRatio         float64 // compressed over raw size of the last rows sent, to size lanes; 0 if unknown
}

// Uploads an extra lane can go unused before its channel is forgotten; the first lane is kept.
const laneIdleBatches = 10

// The first lane keeps the table's channel name from before lanes.
func (m *ManagerV2) laneName(k int) string {
	if k == 0 {
		return m.channelName
	}
	return m.channelName + "-" + strconv.Itoa(k)
}

// As many lanes as chunks the table is expected to need, at most maxLanes.
func (m *ManagerV2) laneCount(maxLanes int, info *uploadInfo, ratio float64) int {
	if maxLanes <= 1 || len(info.hpEvents) < 2 {
		return 1
	}
	chunkBytes := m.chunkRawBytes(ratio)
	chunks := (info.rawBytes + chunkBytes - 1) / chunkBytes
	return max(1, min(maxLanes, chunks, len(info.hpEvents)))
}

// Contiguous job ID ranges, so no two lanes' imports overlap; events of one job ID stay together.
func splitLanes(events []*hpEvent, n int) [][]*hpEvent {
	n = max(1, min(n, len(events)))
	lanes := make([][]*hpEvent, 0, n)
	start := 0
	for k := range n {
		end := max(start, len(events)*(k+1)/n)
		for end > start && end < len(events) && events[end].jobID == events[end-1].jobID {
			end++
		}
		lanes = append(lanes, events[start:end:end])
		start = end
	}
	return slices.DeleteFunc(lanes, func(lane []*hpEvent) bool { return len(lane) == 0 })
}

// A table needs extra lanes only while it is large.
func (m *ManagerV2) pruneLanes() {
	for key, ch := range m.state.channels {
		if key.channel != m.channelName && m.state.batches-ch.usedInBatch > laneIdleBatches {
			delete(m.state.channels, key)
		}
	}
}

type channelStatusError struct {
	channel, code string
}

// An offset that doesn't parse counts as this upload's: aborting is safer than reporting rejected rows as landed.
func (ch *hpChannel) fromEarlierUpload(lastRejectedOffset string) bool {
	rejected, err := strconv.ParseInt(lastRejectedOffset, 10, 64)
	if err != nil {
		return false
	}
	uploadStart, err := strconv.ParseInt(ch.uploadStartOffset, 10, 64)
	return err == nil && rejected <= uploadStart
}

// Lanes split jobs by position, so a lane can get retried jobs below its committed offset.
func (ch *hpChannel) startBelow(firstJobID int64) {
	if start, err := strconv.ParseInt(ch.uploadStartOffset, 10, 64); err == nil && firstJobID <= start {
		ch.uploadStartOffset = strconv.FormatInt(firstJobID-1, 10)
	}
}

// New columns don't need a reopen, unlike the classic path. Not recorded here: lanes are prepared in parallel.
func (m *ManagerV2) laneChannel(ctx context.Context, session warehouseSession, destConf *destConfig, table, name string, eventSchema whutils.ModelTableSchema, existing *hpChannel) (*hpChannel, error) {
	if existing != nil && !existing.isBroken {
		return existing, nil
	}
	ref := restapi.ChannelRef{PipeRef: restapi.DefaultPipe(destConf.Database, destConf.Namespace, table), Channel: name}
	ch, err := m.openChannel(ctx, ref, nil)
	if isTableGone(err) {
		// Dropped or replaced since its schema was cached, or not visible to the role: read and create it, then try once
		// more. Still missing fails the batch for a retry.
		m.logger.Infon("Table missing on channel open, recreating it", logger.NewStringField("table", table), obskit.Error(err))
		m.forgetTableSchema(destConf.Namespace, table)
		if _, err := m.ensureSchema(ctx, session, destConf.Namespace, table, eventSchema); err != nil {
			return nil, err
		}
		ch, err = m.openChannel(ctx, ref, nil)
	}
	if isAuthError(err) {
		return nil, fmt.Errorf("%w: %w", errAbort, err)
	}
	if err == nil && existing != nil {
		ch.chunkRatio = existing.chunkRatio
	}
	return ch, err
}

// prev, if set, is the channel this reopens.
func (m *ManagerV2) openChannel(ctx context.Context, ref restapi.ChannelRef, prev *hpChannel) (_ *hpChannel, err error) {
	defer m.stats.apiTimer("open_channel", &err)()
	res, err := m.api.OpenChannel(ctx, ref)
	if err != nil {
		return nil, err
	}
	if !res.ChannelStatus.Healthy() {
		return nil, &channelStatusError{channel: ref.Channel, code: res.ChannelStatus.ChannelStatusCode}
	}
	log := m.logger.Withn(logger.NewStringField("pipe", ref.Pipe), logger.NewStringField("channel", ref.Channel))
	log.Debugn("Opened channel", logger.NewStringField("committedOffset", res.ChannelStatus.CommittedOffset()))
	ch := &hpChannel{
		ref:               ref,
		continuationToken: res.NextContinuationToken,
		committedOffset:   res.ChannelStatus.CommittedOffset(),
		rowsErrorBaseline: res.ChannelStatus.RowsErrorCount,
		uploadStartOffset: res.ChannelStatus.CommittedOffset(),
	}
	if prev != nil {
		// A reopen mustn't lose the upload's rejections, or rejected rows are reported as landed.
		ch.uploadStartOffset = prev.uploadStartOffset // else this upload's committed rows look like an earlier one's
		// Snowflake keeps rows_error_count across a reopen: the old baseline counts rows rejected since the last read.
		ch.rowsErrorBaseline, ch.rejectedRows, ch.lastRejectedOffset = prev.rowsErrorBaseline, prev.rejectedRows, prev.lastRejectedOffset
		m.recordRowErrors(log, ch, &res.ChannelStatus) // recovery settles the import right after, with no later read
	}
	return ch, nil
}

func (e *channelStatusError) Error() string {
	return fmt.Sprintf("channel %s opened with status %s", e.channel, e.code)
}

func (m *ManagerV2) recordChannel(table, name string, ch *hpChannel, err error) {
	key := channelKey{table: table, channel: name}
	if err != nil || ch == nil {
		delete(m.state.channels, key)
		return
	}
	ch.usedInBatch = m.state.batches
	m.state.channels[key] = ch
}

func lastOffset(ch *hpChannel) int64 {
	last := int64(math.MinInt64)
	for _, o := range []string{ch.appendedOffset, ch.committedOffset} {
		if v, err := strconv.ParseInt(o, 10, 64); err == nil && v > last {
			last = v
		}
	}
	return last
}

func (m *ManagerV2) channelStatuses(ctx context.Context, pipe restapi.PipeRef, channels []string) (_ map[string]restapi.ChannelStatus, err error) {
	defer m.stats.apiTimer("bulk_channel_status", &err)()
	statuses, err := m.api.BulkChannelStatus(ctx, pipe, channels)
	if isTableGone(err) {
		// Uncommitted rows of a dropped table are gone, though Snowflake may accept appends briefly after a drop.
		return map[string]restapi.ChannelStatus{}, nil
	}
	if err != nil {
		return nil, err
	}
	return statuses, nil
}

func (m *ManagerV2) channelFor(info *importInfo) *hpChannel {
	return m.state.channels[importKey(info)]
}

func (ch *hpChannel) rejection() rejection {
	return rejection{rows: ch.rejectedRows, lastOffset: ch.lastRejectedOffset}
}

// awaitPendingCommits waits until the committed offset is one of offsets, up to pendingCommitWait, as Snowflake asks
// before a reopen. It gives up once the channel is gone, unhealthy or unreadable.
func (m *ManagerV2) awaitPendingCommits(ctx context.Context, ref restapi.ChannelRef, offsets []string) {
	limit := m.config.pendingCommitWait.Load()
	if limit <= 0 || len(offsets) == 0 {
		return
	}
	start := time.Now()
	outcome := "timeout"
	defer func() { m.stats.pendingCommitWait(outcome).Since(start) }()
	interval := max(m.config.pendingCommitPoll.Load(), minPendingCommitPoll)
	for {
		statuses, err := m.channelStatuses(ctx, ref.PipeRef, []string{ref.Channel})
		if err != nil {
			outcome = "status_error"
			return
		}
		status, ok := statuses[ref.Channel]
		switch {
		case !ok:
			outcome = "channel_gone"
			return
		case !status.Healthy():
			outcome = "unhealthy"
			return
		case slices.Contains(offsets, status.CommittedOffset()):
			outcome = "committed"
			return
		case time.Since(start)+interval > limit:
			return
		}
		select {
		case <-ctx.Done():
			outcome = "cancelled"
			return
		case <-time.After(interval):
		}
	}
}

const minPendingCommitPoll = 100 * time.Millisecond
