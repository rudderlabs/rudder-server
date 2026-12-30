package snowpipestreaming

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	"github.com/rudderlabs/rudder-server/utils/misc"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

type tableResult struct {
	imported      *importInfo
	importingJobs []int64
	failedJobs    []int64
	failedReason  string
	abortedJobs   []int64
	abortReason   string
}

type sentRows struct {
	tableResult
	table    string
	reopened *hpChannel
}

type uploadResult struct {
	out         common.AsyncUploadOutput
	importInfos []*importInfo
	discards    *importInfo // one import for every table's discards
}

type preparedTable struct {
	info     *uploadInfo
	log      logger.Logger
	discards []discardInfo
	chErr    error // opening the first lane failed: its channel is forgotten
	failed   *tableResult
	// existingLanes is read before tables are prepared in parallel.
	existingLanes []*hpChannel
	// lanes are the channels the rows are sent on, the first lane first. unopenedLanes are forgotten.
	lanes         []*hpChannel
	unopenedLanes []string
}

func (r *tableResult) abort(jobIDs []int64, reason string) {
	r.abortedJobs = append(r.abortedJobs, jobIDs...)
	if r.abortReason == "" {
		r.abortReason = reason
	}
}

func (u *uploadResult) add(res tableResult) {
	u.out.ImportingJobIDs = append(u.out.ImportingJobIDs, res.importingJobs...)
	if res.imported != nil {
		u.importInfos = append(u.importInfos, res.imported)
		u.setJobTable(res.importingJobs, res.imported.Table)
	}
	u.out.FailedJobIDs = append(u.out.FailedJobIDs, res.failedJobs...)
	if u.out.FailedReason == "" && len(res.failedJobs) > 0 {
		u.out.FailedReason = res.failedReason
	}
	u.out.AbortJobIDs = append(u.out.AbortJobIDs, res.abortedJobs...)
	if u.out.AbortReason == "" && len(res.abortedJobs) > 0 {
		u.out.AbortReason = res.abortReason
	}
}

func (u *uploadResult) setJobTable(jobIDs []int64, table string) {
	params, err := jsonrs.Marshal(jobImportingParameters{Table: table})
	if err != nil || len(jobIDs) == 0 {
		return // can't happen; GetUploadStats falls back to the payload
	}
	if u.out.JobImportingParameters == nil {
		u.out.JobImportingParameters = make(map[int64]json.RawMessage)
	}
	for _, jobID := range jobIDs {
		u.out.JobImportingParameters[jobID] = params
	}
}

func (u *uploadResult) output(destinationID string) (common.AsyncUploadOutput, error) {
	importInfos := u.importInfos
	if u.discards != nil {
		importInfos = append(importInfos, u.discards)
	}
	if len(importInfos) > 0 {
		params, err := jsonrs.Marshal(common.ImportParameters{ImportId: importInfos, ImportCount: len(u.out.ImportingJobIDs)})
		if err != nil {
			return common.AsyncUploadOutput{}, fmt.Errorf("marshalling import id: %w", err)
		}
		u.out.ImportingParameters = json.RawMessage(params)
	}
	u.out.ImportingCount = len(u.out.ImportingJobIDs)
	u.out.FailedCount = len(u.out.FailedJobIDs)
	u.out.AbortCount = len(u.out.AbortJobIDs)
	u.out.DestinationID = destinationID
	return u.out, nil
}

// Tables are prepared in parallel; then all discards go in one stream, then the rows. A table needing more than one
// chunk is split into lanes.
func (m *ManagerV2) Upload(ctx context.Context, asyncDest *common.AsyncUploadInput) common.AsyncUploadOutput {
	// The previous batch has settled, but its rejections are kept until now so that a repeated poll still aborts.
	for _, ch := range m.state.channels {
		ch.rejectedRows, ch.lastRejectedOffset, ch.uploadStartOffset = 0, "", ch.committedOffset
	}
	// A stale entry from a poll that exited early would pass this batch's import of the same table as settled.
	m.resetPolling()
	m.state.batches++
	m.pruneLanes()
	maxLanes := max(1, m.config.channelsPerTable.Load())
	m.logger.Infon("Uploading data to snowpipe streaming destination")
	start := time.Now()
	defer func() { m.stats.uploadStep("total").Since(start) }()

	ctx = context.WithoutCancel(ctx) // an append cut off by shutdown may still land: a retry would duplicate it

	var destConf destConfig
	if err := destConf.Decode(asyncDest.Destination.Config); err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("decoding destination config: %w", err).Error())
	}
	if err := m.ensureAPI(&destConf); err != nil {
		m.logger.Warnn("Failed to create snowflake client", obskit.Error(err))
		return m.abortJobs(asyncDest, err.Error())
	}
	steps := newStepTimer(m.stats.uploadStep)
	events, uuidTS, err := m.readBatch(asyncDest.FileName)
	if err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("reading events from file: %w", err).Error())
	}
	steps.done("read_events")

	var (
		result uploadResult
		ready  []*preparedTable
	)
	session := m.acquireSession(ctx, &destConf)
	defer m.releaseSession(ctx, session)

	infos := tablesToSend(events, uuidTS)
	m.stats.uploadTables.Observe(float64(len(infos)))
	steps.done("group_tables")
	m.readNamespace(ctx, session, destConf.Namespace)
	steps.done("read_namespace")

	for _, prep := range m.prepareTables(ctx, session, &destConf, infos, maxLanes) {
		if prep.chErr != nil {
			m.recordChannel(prep.info.tableName, m.channelName, nil, prep.chErr)
		}
		for _, ch := range prep.lanes {
			m.recordChannel(prep.info.tableName, ch.ref.Channel, ch, nil)
		}
		for _, name := range prep.unopenedLanes {
			m.recordChannel(prep.info.tableName, name, nil, nil) // opened again at its next use
		}
		if prep.failed != nil {
			result.add(*prep.failed)
			continue
		}
		ready = append(ready, prep)
	}
	steps.done("prepare_tables")
	ready, err = m.sendAllDiscards(ctx, session, &destConf, ready, &result)
	if err != nil {
		m.logger.Warnn("Failed to send discards", obskit.Error(err))
		return m.abortJobs(asyncDest, err.Error())
	}
	steps.done("send_discards")
	for _, sent := range m.sendRows(ctx, ready) {
		if sent.reopened != nil {
			m.recordChannel(sent.table, sent.reopened.ref.Channel, sent.reopened, nil)
		}
		result.add(sent.tableResult)
	}
	steps.done("send_rows")

	out, err := result.output(asyncDest.Destination.ID)
	if err != nil {
		return m.abortJobs(asyncDest, err.Error())
	}
	m.stats.jobsImporting.Count(out.ImportingCount)
	m.stats.jobsFailed.Count(out.FailedCount)
	m.stats.jobsAborted.Count(out.AbortCount)
	fields := []logger.Field{
		logger.NewIntField("importing", int64(out.ImportingCount)),
		logger.NewIntField("failed", int64(out.FailedCount)),
		logger.NewIntField("aborted", int64(out.AbortCount)),
	}
	if out.FailedCount == 0 && out.AbortCount == 0 {
		m.logger.Infon("Uploaded data to snowpipe streaming destination", fields...)
		return out
	}
	// One line for all tables, with the first reason of each kind.
	m.logger.Warnn("Uploaded data to snowpipe streaming destination, some jobs failed or were aborted", append(fields,
		logger.NewStringField("failedReason", out.FailedReason),
		logger.NewStringField("abortReason", out.AbortReason),
	)...)
	return out
}

func (m *ManagerV2) abortJobs(asyncDest *common.AsyncUploadInput, reason string) common.AsyncUploadOutput {
	m.stats.jobsAborted.Count(len(asyncDest.ImportingJobIDs))
	return common.AsyncUploadOutput{
		AbortJobIDs:   asyncDest.ImportingJobIDs,
		AbortCount:    len(asyncDest.ImportingJobIDs),
		AbortReason:   reason,
		DestinationID: asyncDest.Destination.ID,
	}
}

// Only reads the channels: Upload records them afterwards with [ManagerV2.recordChannel].
func (m *ManagerV2) prepareTables(ctx context.Context, session warehouseSession, destConf *destConfig, infos []*uploadInfo, maxLanes int) []*preparedTable {
	prepared := lo.Map(infos, func(info *uploadInfo, _ int) *preparedTable {
		lanes := make([]*hpChannel, maxLanes)
		for k := range lanes {
			lanes[k] = m.state.channels[channelKey{table: info.tableName, channel: m.laneName(k)}]
		}
		return &preparedTable{info: info, log: m.tableLogger(info), existingLanes: lanes}
	})
	var g errgroup.Group
	g.SetLimit(concurrencyLimit(m.config.prepareConcurrency))
	for _, prep := range prepared {
		g.Go(func() error {
			m.prepareTable(ctx, session, destConf, prep)
			return nil
		})
	}
	_ = g.Wait() // every outcome is in prepared
	return prepared
}

func (m *ManagerV2) prepareTable(ctx context.Context, session warehouseSession, destConf *destConfig, prep *preparedTable) {
	info := prep.info
	steps := newStepTimer(m.stats.tableStep)
	schema, err := m.ensureSchema(ctx, session, destConf.Namespace, info.tableName, info.eventsSchema)
	steps.done("ensure_schema")
	if err != nil {
		prep.failed = failedTable(prep.log, info, fmt.Errorf("preparing table %s: %w", info.tableName, err))
		return
	}
	prep.discards = m.prepareEvents(info, schema)
	steps.done("prepare_events")
	ch, err := m.laneChannel(ctx, session, destConf, info.tableName, m.channelName, info.eventsSchema, prep.existingLanes[0])
	steps.done("channel")
	if err != nil {
		prep.chErr = err
		prep.failed = failedTable(prep.log, info, err) // the error names the table's pipe
		return
	}
	prep.lanes = []*hpChannel{ch}
	if lanes := m.laneCount(len(prep.existingLanes), info, ch.chunkRatio); lanes > 1 {
		m.openLanes(ctx, session, destConf, prep, lanes)
		steps.done("lanes")
	}
}

// openLanes skips lanes that can't be opened: the rows are split across the others.
func (m *ManagerV2) openLanes(ctx context.Context, session warehouseSession, destConf *destConfig, prep *preparedTable, lanes int) {
	info, first := prep.info, prep.lanes[0]
	for k := 1; k < lanes; k++ {
		name := m.laneName(k)
		ch, err := m.laneChannel(ctx, session, destConf, info.tableName, name, info.eventsSchema, prep.existingLanes[k])
		if err != nil {
			prep.log.Warnn("Failed to open a lane's channel, sending the table on its other lanes",
				logger.NewIntField("lane", int64(k)),
				logger.NewStringField("channel", name),
				obskit.Error(err),
			)
			prep.unopenedLanes = append(prep.unopenedLanes, name)
			continue
		}
		if ch.chunkRatio == 0 {
			ch.chunkRatio = first.chunkRatio
		}
		prep.lanes = append(prep.lanes, ch)
	}
}

func (m *ManagerV2) tableLogger(info *uploadInfo) logger.Logger {
	return m.logger.Withn(
		append([]logger.Field{
			logger.NewStringField("table", info.tableName),
			logger.NewIntField("events", int64(len(info.hpEvents))),
		}, jobIDRangeFields(info.jobIDs)...)...,
	)
}

func failedTable(log logger.Logger, info *uploadInfo, err error) *tableResult {
	log.Debugn("Failed to send events", obskit.Error(err)) // Upload warns once for all tables
	if errors.Is(err, errAbort) {
		return &tableResult{abortedJobs: info.jobIDs, abortReason: err.Error()}
	}
	return &tableResult{failedJobs: info.jobIDs, failedReason: err.Error()}
}

// Values that don't match the table's columns become discards; duplicate ids are counted.
func (m *ManagerV2) prepareEvents(info *uploadInfo, schema whutils.ModelTableSchema) []discardInfo {
	formattedTS := m.now().Format(misc.RFC3339Milli)
	info.rows = newHPRows(typedColumns(schema), info.uuidTS)
	ids := newIDSet(len(info.hpEvents))
	var discards []discardInfo
	for _, e := range info.hpEvents {
		discards = append(discards, info.rows.prepareEvent(m.logger, e, ids, info.tableName, formattedTS)...)
	}
	return discards
}

// Discards go first so a retry duplicates discards rather than rows.
func (m *ManagerV2) sendAllDiscards(ctx context.Context, session warehouseSession, destConf *destConfig, prepared []*preparedTable, result *uploadResult) ([]*preparedTable, error) {
	var discards []discardInfo
	for _, prep := range prepared {
		discards = append(discards, prep.discards...)
	}
	if len(discards) == 0 {
		return prepared, nil
	}
	imported, err := m.sendDiscards(ctx, session, destConf, discards)
	switch {
	case errors.Is(err, errAbort): // refused credentials or role: the whole batch is aborted, as classic does
		return nil, fmt.Errorf("sending discards: %w", err)
	case err != nil:
		prepared = lo.Filter(prepared, func(prep *preparedTable, _ int) bool {
			if len(prep.discards) == 0 {
				return true
			}
			err := fmt.Errorf("sending discards for %s: %w", prep.info.tableName, err)
			prep.log.Debugn("Failed to send events", obskit.Error(err))
			// Failed, not aborted: the error is the discards table's, not these events'.
			result.add(tableResult{failedJobs: prep.info.jobIDs, failedReason: err.Error()})
			return false
		})
	default:
		result.discards = imported
	}
	return prepared, nil
}

// No job belongs to the discards table, so its offsets are the channel's own sequence.
func (m *ManagerV2) sendDiscards(ctx context.Context, session warehouseSession, destConf *destConfig, discards []discardInfo) (*importInfo, error) {
	table := discardsTable()
	if _, err := m.ensureSchema(ctx, session, destConf.Namespace, table, discardsSchema()); err != nil {
		return nil, fmt.Errorf("preparing discards table: %w", err)
	}
	ch, err := m.laneChannel(ctx, session, destConf, table, m.channelName, discardsSchema(), m.state.channels[channelKey{table: table, channel: m.channelName}])
	m.recordChannel(table, m.channelName, ch, err)
	if err != nil {
		return nil, fmt.Errorf("opening discards channel: %w", err)
	}
	var (
		chunks        []restapi.Chunk
		oversizedRows []int
	)
	stream, err := m.newStream(func(c restapi.Chunk) { chunks = append(chunks, c) }, func(row int) { oversizedRows = append(oversizedRows, row) })
	if err != nil {
		return nil, fmt.Errorf("chunking discards: %w", err)
	}
	for _, discard := range discards {
		row, err := jsonrs.Marshal(discardRowHPOf(discard))
		if err != nil {
			return nil, fmt.Errorf("marshalling discard: %w", err)
		}
		stream.Add(row)
	}
	stream.Flush()
	if len(oversizedRows) > 0 { // dropped, not failed: no job owns a discard, so nothing would retry it
		m.logger.Warnn("Dropping discards too large to send", logger.NewIntField("count", int64(len(oversizedRows))))
	}
	last := int64(0)
	for _, chunk := range chunks {
		offset := max(lastOffset(ch)+1, 1)
		err := m.appendChunk(ctx, ch, chunk, offset, offset)
		if err != nil {
			ch.isBroken = true
			return nil, err
		}
		last = offset
	}
	count := len(discards) - len(oversizedRows)
	if count == 0 {
		return nil, nil //nolint:nilnil // every discard was oversized: nothing to import
	}
	m.stats.discards.Count(count)
	return m.newImportInfo(ch, table, last, count), nil
}
