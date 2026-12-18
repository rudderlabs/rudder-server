package snowpipestreaming

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// At most one append in flight per channel; one channel per table lane.
type hpChannel struct {
	ref         restapi.ChannelRef
	usedInBatch int64 // the last upload ([hpState.batches]) that used it: idle lanes are forgotten
	// continuationToken is replaced after every call: Snowflake rejects a stale one, which reopens the channel.
	continuationToken string
	// appendedOffset is empty after an open, which discards uncommitted rows.
	appendedOffset    string
	appendedAt        time.Time // when appendedOffset was accepted, to time its commit
	committedOffset   string
	rowsErrorBaseline int64
	// Counted since the last upload: errors can show up after the import commits.
	rejectedRows       int64
	lastRejectedOffset string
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
	chunkBytes := restapi.ChunkRawBytes(ratio)
	if m.laneChunkBytes > 0 {
		chunkBytes = m.laneChunkBytes
	}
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

func (ch *hpChannel) writesTo(database, schema string) bool {
	return ch.ref.Database == database && ch.ref.Schema == schema
}

// New columns don't need a reopen, unlike the classic path, as TestManagerV2Integration's new column subtest shows.
// The channel isn't recorded here, so tables can be prepared in parallel.
func (m *ManagerV2) laneChannel(ctx context.Context, session warehouseSession, destConf *destConfig, table, name string, eventSchema whutils.ModelTableSchema, existing *hpChannel) (*hpChannel, error) {
	if existing != nil && !existing.isBroken && existing.writesTo(destConf.Database, destConf.Namespace) {
		return existing, nil
	}
	ref := restapi.ChannelRef{PipeRef: restapi.DefaultPipe(destConf.Database, destConf.Namespace, table), Channel: name}
	ch, err := m.openChannel(ctx, ref)
	if isTableGone(err) {
		// The table was dropped after its schema was cached: recreate it and try once more.
		m.logger.Infon("Table missing on channel open, recreating it", logger.NewStringField("table", table), obskit.Error(err))
		m.forgetTableSchema(destConf.Namespace, table)
		if _, err := m.ensureSchema(ctx, session, destConf.Namespace, table, eventSchema); err != nil {
			return nil, err
		}
		ch, err = m.openChannel(ctx, ref)
	}
	if err != nil {
		if isChannelOpenRefused(err) {
			return nil, fmt.Errorf("%w: %w", errAbort, err)
		}
		return nil, err
	}
	if existing != nil {
		ch.chunkRatio = existing.chunkRatio
	}
	return ch, nil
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

func (m *ManagerV2) openChannel(ctx context.Context, ref restapi.ChannelRef) (*hpChannel, error) {
	defer m.stats.apiTimer("open_channel")()
	res, err := m.api.OpenChannel(ctx, ref)
	if err != nil {
		return nil, err
	}
	if !res.ChannelStatus.Healthy() {
		return nil, &channelStatusError{channel: ref.Channel, code: res.ChannelStatus.ChannelStatusCode}
	}
	m.logger.Infon("Opened channel",
		logger.NewStringField("pipe", ref.Pipe),
		logger.NewStringField("channel", ref.Channel),
		logger.NewStringField("committedOffset", res.ChannelStatus.CommittedOffset()),
	)
	return &hpChannel{
		ref:               ref,
		continuationToken: res.NextContinuationToken,
		committedOffset:   res.ChannelStatus.CommittedOffset(),
		rowsErrorBaseline: res.ChannelStatus.RowsErrorCount,
	}, nil
}

type channelStatusError struct {
	channel, code string
}

func (e *channelStatusError) Error() string {
	return fmt.Sprintf("channel %s opened with status %s", e.channel, e.code)
}

func (m *ManagerV2) appendChunk(ctx context.Context, ch *hpChannel, chunk restapi.Chunk, start, end int64) error {
	defer m.stats.apiTimer("append_rows")()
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
	m.stats.uncompressedBytes.Count(chunk.RawBytes) // HP bills per uncompressed GB
	ch.continuationToken = res.NextContinuationToken
	ch.appendedOffset, ch.appendedAt = endOffset, time.Now()
	return nil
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

func (m *ManagerV2) channelStatuses(ctx context.Context, pipe restapi.PipeRef, channels []string) (map[string]restapi.ChannelStatus, error) {
	defer m.stats.apiTimer("bulk_channel_status")()
	statuses, err := m.api.BulkChannelStatus(ctx, pipe, channels)
	if isTableGone(err) {
		// Uncommitted rows of a dropped table are gone; we observed Snowflake still accepting appends briefly after a drop.
		return map[string]restapi.ChannelStatus{}, nil
	}
	if err != nil {
		return nil, err
	}
	return statuses, nil
}

func (m *ManagerV2) channelFor(info *importInfo) *hpChannel {
	ch, ok := m.state.channels[importKey(info)]
	if !ok || ch.ref.Channel != info.ChannelID || !ch.writesTo(lo.CoalesceOrEmpty(info.Database, ch.ref.Database), info.Schema) {
		return nil
	}
	return ch
}

func (ch *hpChannel) rejection() rejection {
	return rejection{rows: ch.rejectedRows, lastOffset: ch.lastRejectedOffset}
}

// awaitPendingCommits waits until the committed offset is one of offsets, up to pendingCommitWait, as Snowflake asks
// before a reopen. It gives up once the channel is gone, unhealthy or unreadable, and returns the last status read.
func (m *ManagerV2) awaitPendingCommits(ctx context.Context, ref restapi.ChannelRef, offsets []string) (last *restapi.ChannelStatus) {
	limit := m.config.pendingCommitWait.Load()
	if limit <= 0 || len(offsets) == 0 {
		return nil
	}
	start := time.Now()
	outcome := "timeout"
	defer func() { m.stats.pendingCommitWait(outcome).Since(start) }()
	interval := max(m.config.pendingCommitPoll.Load(), minPendingCommitPoll)
	for {
		statuses, err := m.channelStatuses(ctx, ref.PipeRef, []string{ref.Channel})
		if err != nil {
			outcome = "status_error"
			return last
		}
		status, ok := statuses[ref.Channel]
		if ok {
			last = &status
		}
		switch {
		case !ok:
			outcome = "channel_gone"
			return last
		case !status.Healthy():
			outcome = "unhealthy"
			return last
		case slices.Contains(offsets, status.CommittedOffset()):
			outcome = "committed"
			return last
		case time.Since(start)+interval > limit:
			return last
		}
		select {
		case <-ctx.Done():
			outcome = "cancelled"
			return last
		case <-time.After(interval):
		}
	}
}

const minPendingCommitPoll = 100 * time.Millisecond
