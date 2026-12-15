package snowpipestreaming

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/warehouse/slave"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

type tableResult struct {
	imported      *importInfo
	discards      *importInfo
	importingJobs []int64
	failedJobs    []int64
	failedReason  string
	abortedJobs   []int64
	abortReason   string
}

func (r *tableResult) abort(jobIDs []int64, reason string) {
	r.abortedJobs = append(r.abortedJobs, jobIDs...)
	if r.abortReason == "" {
		r.abortReason = reason
	}
}

type uploadResult struct {
	out         common.AsyncUploadOutput
	importInfos []*importInfo
	discards    *importInfo // one import for every table's discards
}

func (u *uploadResult) add(res tableResult) {
	u.out.ImportingJobIDs = append(u.out.ImportingJobIDs, res.importingJobs...)
	if res.imported != nil {
		u.importInfos = append(u.importInfos, res.imported)
		u.setJobTable(res.importingJobs, res.imported.Table)
	}
	if res.discards != nil {
		if u.discards == nil {
			u.discards = res.discards
		} else {
			u.discards.Count += res.discards.Count
			u.discards.Offset = res.discards.Offset
		}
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

// Tables are prepared in parallel; then all discards go in one stream, then the rows.
func (m *ManagerV2) Upload(_ context.Context, asyncDest *common.AsyncUploadInput) common.AsyncUploadOutput {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	// The previous batch has settled, but its rejections are kept until now so that a repeated poll still aborts.
	for _, ch := range m.state.channels {
		ch.rejectedRows, ch.lastRejectedOffset = 0, ""
	}
	// A stale entry from a poll that exited early would pass this batch's import of the same table as settled.
	m.resetPolling()
	m.logger.Infon("Uploading data to snowpipe streaming destination")

	// Not the manager's context: cancelling in-flight requests leaves outcomes unknown, duplicating on retry.
	ctx := context.Background()

	var destConf destConfig
	if err := destConf.Decode(asyncDest.Destination.Config); err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("decoding destination config: %w", err).Error())
	}
	if err := m.ensureAPI(&destConf); err != nil {
		m.logger.Warnn("Failed to create snowflake client", obskit.Error(err))
		return m.abortJobs(asyncDest, err.Error())
	}
	events, err := m.readBatch(asyncDest.FileName, len(asyncDest.ImportingJobIDs))
	if err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("reading events from file: %w", err).Error())
	}

	session := m.acquireSession(ctx, &destConf)
	defer m.releaseSession(ctx, session) // before the state is unlocked

	infos := tablesToSend(events)
	m.readNamespace(ctx, session, destConf.Namespace, append(lo.Map(infos, func(info *uploadInfo, _ int) string { return info.tableName }), discardsTable()))

	var (
		result uploadResult
		ready  []*preparedTable
	)
	for _, prep := range m.prepareTables(ctx, session, &destConf, infos) {
		if prep.ch != nil || prep.chErr != nil {
			m.recordChannel(prep.info.tableName, m.channelName, prep.ch, prep.chErr)
		}
		if prep.failed != nil {
			result.add(*prep.failed)
			continue
		}
		ready = append(ready, prep)
	}
	ready = m.sendAllDiscards(ctx, session, &destConf, ready, &result)
	for _, sent := range m.sendRows(ctx, ready) {
		if sent.reopened != nil {
			m.recordChannel(sent.table, sent.reopened.ref.Channel, sent.reopened, nil)
		}
		result.add(sent.tableResult)
	}

	out, err := result.output(asyncDest.Destination.ID)
	if err != nil {
		return m.abortJobs(asyncDest, err.Error())
	}
	m.stats.jobsImporting.Count(out.ImportingCount)
	m.stats.jobsFailed.Count(out.FailedCount)
	m.stats.jobsAborted.Count(out.AbortCount)
	m.logger.Infon("Uploaded data to snowpipe streaming destination",
		logger.NewIntField("importing", int64(out.ImportingCount)),
		logger.NewIntField("failed", int64(out.FailedCount)),
		logger.NewIntField("aborted", int64(out.AbortCount)),
	)
	return out
}

type sentRows struct {
	tableResult
	table    string
	reopened *hpChannel
}

type preparedTable struct {
	info     *uploadInfo
	log      func() logger.Logger
	discards []discardInfo
	existing *hpChannel // read before the tables are prepared in parallel
	ch       *hpChannel
	chErr    error // opening failed: the channel is forgotten
	failed   *tableResult
}

func (m *ManagerV2) prepareTables(ctx context.Context, session warehouseSession, destConf *destConfig, infos []*uploadInfo) []*preparedTable {
	prepared := make([]*preparedTable, len(infos))
	for i, info := range infos {
		prepared[i] = &preparedTable{info: info, existing: m.state.channels[channelKey{table: info.tableName, channel: m.channelName}]}
	}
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

// Lazy: most tables log once, when sent.
func (m *ManagerV2) tableLogger(info *uploadInfo) func() logger.Logger {
	events, jobIDs := len(info.events), info.jobIDs // read now: the events are released while sending
	return sync.OnceValue(func() logger.Logger {
		return m.logger.Withn(
			append([]logger.Field{
				logger.NewStringField("table", info.tableName),
				logger.NewIntField("events", int64(events)),
			}, jobIDRangeFields(jobIDs)...)...,
		)
	})
}

func (m *ManagerV2) prepareTable(ctx context.Context, session warehouseSession, destConf *destConfig, prep *preparedTable) {
	info := prep.info
	prep.log = m.tableLogger(info)
	schema, err := m.ensureSchema(ctx, session, destConf.Namespace, info.tableName, info.eventsSchema)
	if err != nil {
		prep.failed = failedTable(prep.log(), info, fmt.Errorf("preparing table %s: %w", info.tableName, err))
		return
	}
	prep.discards = m.prepareEvents(info, schema)
	prep.ch, prep.chErr = m.tableChannel(ctx, session, destConf, info.tableName, info.eventsSchema, prep.existing)
	if prep.chErr != nil {
		prep.failed = failedTable(prep.log(), info, prep.chErr) // the error names the table's pipe
	}
}

// Discards go first so a retry duplicates discards rather than rows.
func (m *ManagerV2) sendAllDiscards(ctx context.Context, session warehouseSession, destConf *destConfig, prepared []*preparedTable, result *uploadResult) []*preparedTable {
	var discards []discardInfo
	for _, prep := range prepared {
		discards = append(discards, prep.discards...)
	}
	if len(discards) == 0 {
		return prepared
	}
	imported, sent, err := m.sendDiscards(ctx, session, destConf, discards)
	if err != nil {
		return lo.Filter(prepared, func(prep *preparedTable, _ int) bool {
			if len(prep.discards) == 0 {
				return true
			}
			err := fmt.Errorf("sending discards for %s: %w", prep.info.tableName, err)
			warnAPIError(prep.log(), "Failed to send events", err)
			result.add(tableResult{failedJobs: prep.info.jobIDs, failedReason: err.Error()})
			return false
		})
	}
	if sent {
		result.add(tableResult{discards: imported})
	}
	return prepared
}

func failedTable(log logger.Logger, info *uploadInfo, err error) *tableResult {
	warnAPIError(log, "Failed to send events", err)
	if errors.Is(err, errAbort) {
		return &tableResult{abortedJobs: info.jobIDs, abortReason: err.Error()}
	}
	return &tableResult{failedJobs: info.jobIDs, failedReason: err.Error()}
}

// Undecodable events are left as is, to be aborted when the table is sent.
func (m *ManagerV2) prepareEvents(info *uploadInfo, schema whutils.ModelTableSchema) []discardInfo {
	formattedTS := m.now().Format(misc.RFC3339Milli)
	schema = typedColumns(schema)
	var discards []discardInfo
	for _, e := range info.events {
		if e.dataErr != nil {
			continue
		}
		if e.Message.Data == nil && convertsColumns(e, schema) {
			e.Message.Data = make(map[string]any) // absent data, which converted values are set in
		}
		discards = append(discards, discardsOf(m.logger, e, schema, info.tableName, formattedTS)...)
		prepareValuesHP(e, schema)
	}
	return discards
}

// Classic's rules (getDiscardedRecordsFromEvent), except that a null stays null and slices aren't marshalled: HP stores them as text.
func discardsOf(log logger.Logger, e *event, schema whutils.ModelTableSchema, table, formattedTS string) []discardInfo {
	var discards []discardInfo
	for column, actual := range e.Message.Metadata.Columns {
		expected, ok := schema[column]
		value := e.Message.Data[column]
		if !ok || actual == expected || value == nil {
			continue
		}
		converted, err := slave.HandleSchemaChange(log, expected, actual, value)
		if err == nil {
			e.Message.Data[column] = converted
			continue
		}
		e.Message.Data[column] = nil
		rowID, idExists := e.Message.Data[whutils.ToProviderCase(whutils.SnowpipeStreaming, "id")]
		receivedAt, receivedAtExists := e.Message.Data[whutils.ToProviderCase(whutils.SnowpipeStreaming, "received_at")]
		if idExists && receivedAtExists {
			discards = append(discards, discardInfo{
				tableName: table, columnName: column, columnValue: value, reason: err.Error(),
				uuidTS: formattedTS, rowID: rowID, receivedAt: receivedAt,
			})
		}
	}
	return discards
}

func convertsColumns(e *event, schema whutils.ModelTableSchema) bool {
	for column, actual := range e.Message.Metadata.Columns {
		if expected, ok := schema[column]; ok && actual != expected {
			return true
		}
	}
	return false
}

// No job belongs to the discards table, so its offsets are the channel's own sequence.
func (m *ManagerV2) sendDiscards(ctx context.Context, session warehouseSession, destConf *destConfig, discards []discardInfo) (imported *importInfo, sent bool, err error) {
	table := discardsTable()
	if _, err := m.ensureSchema(ctx, session, destConf.Namespace, table, discardsSchema()); err != nil {
		return nil, false, fmt.Errorf("preparing discards table: %w", err)
	}
	ch, err := m.tableChannel(ctx, session, destConf, table, discardsSchema(), m.state.channels[channelKey{table: table, channel: m.channelName}])
	m.recordChannel(table, m.channelName, ch, err)
	if err != nil {
		return nil, false, fmt.Errorf("opening discards channel: %w", err)
	}
	var (
		chunks        []restapi.Chunk
		oversizedRows []int
	)
	stream := m.newStream(func(c restapi.Chunk) { chunks = append(chunks, c) }, func(row int) { oversizedRows = append(oversizedRows, row) })
	for _, discard := range discards {
		row, err := jsonrs.Marshal(discardRowHPOf(discard))
		if err != nil {
			return nil, false, fmt.Errorf("marshalling discard: %w", err)
		}
		stream.Add(row)
	}
	if err := stream.Flush(); err != nil {
		return nil, false, fmt.Errorf("chunking discards: %w", err)
	}
	if len(oversizedRows) > 0 {
		m.logger.Warnn("Dropping discards too large to send", logger.NewIntField("count", int64(len(oversizedRows))))
	}
	last := int64(0)
	for _, chunk := range chunks {
		offset := max(lastOffset(ch)+1, 1) // every append gets its own offset
		err := m.appendChunk(ctx, ch, chunk, offset, offset)
		if err != nil {
			ch.isBroken = true
			return nil, false, err
		}
		last = offset
	}
	count := len(discards) - len(oversizedRows)
	if count == 0 {
		return nil, false, nil
	}
	m.stats.discards.Count(count)
	return m.newImportInfo(ch, table, last, count), true, nil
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
