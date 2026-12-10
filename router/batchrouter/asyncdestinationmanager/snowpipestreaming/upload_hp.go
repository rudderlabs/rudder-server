package snowpipestreaming

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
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

// tableResult is the outcome of sending one table's events.
type tableResult struct {
	imported      *importInfo
	discards      *importInfo
	importingJobs []int64
	failedJobs    []int64
	failedReason  string
	abortedJobs   []int64
	abortReason   string
}

// abort adds aborted jobs, keeping the first reason.
func (r *tableResult) abort(jobIDs []int64, reason string) {
	r.abortedJobs = append(r.abortedJobs, jobIDs...)
	if r.abortReason == "" {
		r.abortReason = reason
	}
}

// uploadResult accumulates the outcome of an upload, table by table.
type uploadResult struct {
	out         common.AsyncUploadOutput
	importInfos []*importInfo
	discards    *importInfo // a single import for the discards of every table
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
	u.fail(res.failedJobs, res.failedReason)
	u.abort(res.abortedJobs, res.abortReason)
}

// setJobTable records each importing job's table, which the batch router stores in the job's importing status, so that
// GetUploadStats can map the job to its import without the job's payload.
func (u *uploadResult) setJobTable(jobIDs []int64, table string) {
	params, err := jsonrs.Marshal(jobImportingParameters{Table: table})
	if err != nil || len(jobIDs) == 0 {
		return // can't happen for a struct of one string; GetUploadStats falls back to the payload
	}
	if u.out.JobImportingParameters == nil {
		u.out.JobImportingParameters = make(map[int64]json.RawMessage)
	}
	for _, jobID := range jobIDs {
		u.out.JobImportingParameters[jobID] = params
	}
}

// fail adds failed jobs, keeping the first reason.
func (u *uploadResult) fail(jobIDs []int64, reason string) {
	u.out.FailedJobIDs = append(u.out.FailedJobIDs, jobIDs...)
	if u.out.FailedReason == "" && len(jobIDs) > 0 {
		u.out.FailedReason = reason
	}
}

// abort adds aborted jobs, keeping the first reason.
func (u *uploadResult) abort(jobIDs []int64, reason string) {
	u.out.AbortJobIDs = append(u.out.AbortJobIDs, jobIDs...)
	if u.out.AbortReason == "" && len(jobIDs) > 0 {
		u.out.AbortReason = reason
	}
}

// output returns the upload's output, with the imports to poll as its importing parameters.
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

// Upload sends the batch to Snowflake, one channel per table, and returns the jobs to poll:
//  1. The namespace's columns are read at once, when the cache is cold or expired.
//  2. Tables are prepared in parallel, prepareConcurrency at a time: missing tables and columns are created, discards
//     detected, channels opened. The schema cache and SQL session are locked; channels are recorded afterwards.
//  3. Channels are recorded, and every table's discards are sent together, in one stream of appends on the one
//     discards channel, before any rows.
//  4. Rows are appended in parallel, uploadConcurrency tables at a time, each table on its own channel.
func (m *ManagerV2) Upload(_ context.Context, asyncDest *common.AsyncDestinationStruct) common.AsyncUploadOutput {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	// batchrouter uploads only once the previous batch settled, so its rejections no longer matter. They are kept until
	// now rather than cleared when it settled, so that a poll repeated after that (e.g. when writing the jobs' statuses
	// failed) still aborts the imports with rejected rows.
	for _, ch := range m.state.channels {
		clearRejections(ch)
	}
	// Likewise its polling state, which a poll that exited early (e.g. on an import ID it couldn't read) may have left:
	// a stale entry would pass the new batch's import of the same table as already settled.
	m.resetPolling()
	m.logger.Infon("Uploading data to snowpipe streaming destination")
	start := time.Now()
	defer func() { m.stats.uploadStep("total").Since(start) }()

	// Not the manager's context: cancelling requests in flight leaves their outcome unknown, causing duplicates on retry.
	// Request timeouts still bound every call.
	ctx := context.Background()

	var destConf destConfig
	if err := destConf.Decode(asyncDest.Destination.Config); err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("decoding destination config: %w", err).Error())
	}
	if err := m.ensureAPI(&destConf); err != nil {
		m.logger.Warnn("Failed to create snowflake client", obskit.Error(err))
		return m.abortJobs(asyncDest, err.Error())
	}
	steps := newStepTimer(m.stats.uploadStep)
	events, err := m.readBatch(asyncDest.FileName, asyncDest.Count)
	if err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("reading events from file: %w", err).Error())
	}
	steps.done("read_events")

	session := m.acquireSession(ctx, &destConf)
	defer m.releaseSession(ctx, session) // before the state is unlocked

	infos := tablesToSend(events)
	m.stats.uploadTables.Observe(float64(len(infos)))
	steps.done("group_tables")
	m.readNamespace(ctx, session, destConf.Namespace, append(lo.Map(infos, func(info *uploadInfo, _ int) string { return info.tableName }), discardsTable()))
	steps.done("read_namespace")

	var (
		result uploadResult
		sends  []*tableSend
	)
	var ready []*preparedTable
	for _, prep := range m.prepareTables(ctx, session, &destConf, infos) {
		if prep.ch != nil || prep.chErr != nil {
			m.recordChannel(prep.info.tableName, prep.ch, prep.chErr)
		}
		if prep.failed != nil {
			result.add(*prep.failed)
			continue
		}
		ready = append(ready, prep)
	}
	steps.done("prepare_tables")
	ready = m.sendAllDiscards(ctx, session, &destConf, ready, &result)
	steps.done("send_discards")
	for _, prep := range ready {
		sends = append(sends, &tableSend{info: prep.info, ch: prep.ch, log: prep.log})
	}
	for _, sent := range m.sendRows(ctx, sends) {
		if sent.reopened != nil {
			m.state.channels[sent.table] = sent.reopened
		}
		result.add(sent.tableResult)
	}
	steps.done("send_rows")

	out, err := result.output(asyncDest.Destination.ID)
	if err != nil {
		return m.abortJobs(asyncDest, err.Error())
	}
	m.stats.jobs.importing.Count(out.ImportingCount)
	m.stats.jobs.failed.Count(out.FailedCount)
	m.stats.jobs.aborted.Count(out.AbortCount)
	m.logger.Infon("Uploaded data to snowpipe streaming destination",
		logger.NewIntField("importing", int64(out.ImportingCount)),
		logger.NewIntField("failed", int64(out.FailedCount)),
		logger.NewIntField("aborted", int64(out.AbortCount)),
	)
	return out
}

// readBatch reads the batch file's events, without measuring their data, which only the classic path's request size
// limit needs.
func (m *ManagerV2) readBatch(fileName string, count int) ([]*event, error) {
	return m.base.readEvents(fileName, count, wholeFileLines, false)
}

// wholeFileLines lets the batch file's lines be as long as the file itself. Unlike the classic path, whose per-line
// limit (SnowpipeStreaming.maxBufferCapacity) fails the whole batch, a single large event never stops the others: an
// event too large for any request is aborted alone when its table is sent.
func wholeFileLines(file *os.File) (int, error) {
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	return int(info.Size()) + 1, nil
}

// tablesToSend groups the events by table, in job ID order, so that each append's offsets are its first and last job
// ID. Each table is sent whole, however large, across as many appends as it needs: unlike the classic path, whose single
// insert per table is capped at SnowpipeStreaming.maxInsertRequestSizeBytes, nothing waits for the next batch. Tables
// come in ascending latest job ID, so that uploads are deterministic.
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

// tableSend is a table whose rows are ready to be appended to its channel.
type tableSend struct {
	info *uploadInfo
	ch   *hpChannel
	log  func() logger.Logger
}

// sentRows is the outcome of appending one table's rows, and the channel reopened along the way, if any.
type sentRows struct {
	tableResult
	table    string
	reopened *hpChannel
}

// preparedTable is a table whose schema, discards and channel were prepared, or the reason it can't be sent.
type preparedTable struct {
	info     *uploadInfo
	log      func() logger.Logger // see [ManagerV2.tableLogger]
	discards []discardInfo
	existing *hpChannel // the channel the table had before preparing, to tell whether it changed
	ch       *hpChannel
	chErr    error // opening the channel failed: it is forgotten
	failed   *tableResult
}

// prepareTables prepares the tables in parallel, prepareConcurrency at a time, and returns them in their order.
// Each only reads the pod's channels; Upload records them afterwards with [ManagerV2.recordChannel].
func (m *ManagerV2) prepareTables(ctx context.Context, session warehouseSession, destConf *destConfig, infos []*uploadInfo) []*preparedTable {
	prepared := make([]*preparedTable, len(infos))
	for i, info := range infos {
		prepared[i] = &preparedTable{info: info, existing: m.state.channels[info.tableName]}
	}
	var g errgroup.Group
	g.SetLimit(m.config.prepareConcurrency.Load())
	for _, prep := range prepared {
		g.Go(func() error {
			m.prepareTable(ctx, session, destConf, prep)
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: every outcome is in prepared
	return prepared
}

// tableLogger returns the table's logger, built on first use: most tables log once, when sent, and none while prepared.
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

// prepareTable makes sure the table has all the events' columns, detects their discards and opens the table's channel.
func (m *ManagerV2) prepareTable(ctx context.Context, session warehouseSession, destConf *destConfig, prep *preparedTable) {
	info := prep.info
	prep.log = m.tableLogger(info)
	steps := newStepTimer(m.stats.tableStep)
	schema, err := m.ensureSchema(ctx, session, destConf.Namespace, info.tableName, info.eventsSchema)
	steps.done("ensure_schema")
	if err != nil {
		res := failedTable(prep.log(), info, fmt.Errorf("preparing table %s: %w", info.tableName, err))
		prep.failed = &res
		return
	}
	prep.discards = m.prepareEvents(info, schema)
	steps.done("prepare_events")
	prep.ch, prep.chErr = m.tableChannel(ctx, session, destConf, info.tableName, info.eventsSchema, prep.existing)
	steps.done("channel")
	if prep.chErr != nil {
		res := failedTable(prep.log(), info, prep.chErr) // the error names the table's pipe
		prep.failed = &res
	}
}

// sendAllDiscards sends every prepared table's discards together, before any rows: as on the classic path, if rows
// then fail, the retry duplicates discards rather than rows. The discards were detected in parallel while preparing;
// they share one discards channel, whose appends go one at a time, so one stream for all tables is the fastest way to
// send them. If it fails, the tables that had discards fail; the others are returned, ready to send.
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
			result.add(failedTable(prep.log(), prep.info, fmt.Errorf("sending discards for %s: %w", prep.info.tableName, err)))
			return false
		})
	}
	if sent {
		result.add(tableResult{discards: imported})
	}
	return prepared
}

// sendRows appends each table's rows to its channel, up to uploadConcurrency tables at a time, and returns their
// outcomes in the tables' order. Each table only touches its own channel, so nothing is shared between them. Each
// table's likely duplicates are counted first, in parallel too.
func (m *ManagerV2) sendRows(ctx context.Context, sends []*tableSend) []sentRows {
	results := make([]sentRows, len(sends))
	var (
		g           errgroup.Group
		mu          sync.Mutex
		slowest     time.Duration
		slowestRows int
	)
	g.SetLimit(m.config.uploadConcurrency.Load())
	for i, send := range sends {
		g.Go(func() error {
			start := time.Now()
			eventCount := len(send.info.events)
			m.countDuplicates(send.log, send.ch, send.info)
			res, reopened := m.appendRows(ctx, send.ch, send.info.tableName, send.info.events, send.log)
			send.info.events = nil // each event was released as it was sent
			if took := time.Since(start); took > 0 {
				mu.Lock()
				if took > slowest {
					slowest, slowestRows = took, eventCount
				}
				mu.Unlock()
			}
			send.log().Infon("Sent events", logger.NewIntField("importing", int64(len(res.importingJobs))))
			results[i] = sentRows{tableResult: res, table: send.info.tableName, reopened: reopened}
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: every outcome is in results
	if len(sends) > 0 {
		m.stats.slowestTable.SendTiming(slowest)
		m.stats.slowestTableRows.Observe(float64(slowestRows))
	}
	return results
}

// failedTable fails all of a table's jobs, or aborts them if retrying can't help.
func failedTable(log logger.Logger, info *uploadInfo, err error) tableResult {
	log.Warnn("Failed to send events", obskit.Error(err))
	logSnowflakeMessage(log, err)
	if errors.Is(err, errAbort) {
		return tableResult{abortedJobs: info.jobIDs, abortReason: err.Error()}
	}
	return tableResult{failedJobs: info.jobIDs, failedReason: err.Error()}
}

// prepareEvents detects the values that don't match the table's columns, which it returns as discards, and prepares
// the other values for the high-performance architecture.
func (m *ManagerV2) prepareEvents(info *uploadInfo, schema whutils.ModelTableSchema) []discardInfo {
	formattedTS := m.now().Format(misc.RFC3339Milli)
	var discards []discardInfo
	for _, e := range info.events {
		discards = append(discards, discardRecordsFromEvent(m.logger, e, schema, info.tableName, formattedTS, false)...)
		prepareValuesHP(e, schema)
	}
	return discards
}

// appendRows marshals the events into rows, one JSON object each, chunks them and appends each chunk as soon as it is
// complete, in order, its end offset being its last job ID. Only about one chunk's rows and body are held at a time,
// and each decoded event is released once marshalled, so a table's memory goes as it is sent rather than once it all
// is. Chunks are cut to fill a request at the compression ratio of the channel's last rows, then of the table's own.
//
// Events that can't be marshalled, and rows too large for any request, are aborted. If an append fails,
// [ManagerV2.settleFailedAppend] decides which of the chunks sent stay importing. Nothing is sent after it and every
// later row fails, but the remaining events are still marshalled and chunked, so that those to abort are aborted rather
// than retried. The reopened channel is returned for the caller to record.
func (m *ManagerV2) appendRows(ctx context.Context, ch *hpChannel, table string, events []*event, log func() logger.Logger) (res tableResult, reopened *hpChannel) {
	var (
		jobIDs                   = make([]int64, 0, len(events)) // of each row, by row number
		sent                     []restapi.Chunk                 // the chunks appended, without their bodies
		appendErr                error
		unconfirmed              string
		chunks                   int
		oversized, unmarshalable []int64
		marshalErr               error
		appendTook               time.Duration
	)
	start := time.Now()
	onChunk := func(chunk restapi.Chunk) {
		chunks++
		defer restapi.ReleaseBody(chunk.Body) // reused only once no request reads it anymore, even a failed one
		if appendErr != nil {
			res.failedJobs = append(res.failedJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		appendStart := time.Now()
		err := m.appendChunk(ctx, ch, chunk.Body, jobIDs[chunk.First], jobIDs[chunk.Last])
		sent = append(sent, restapi.Chunk{First: chunk.First, Last: chunk.Last})
		if err == nil {
			appendTook += time.Since(appendStart)
			res.importingJobs = append(res.importingJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		log().Warnn("Failed to append rows, reopening the channel", logger.NewIntField("chunk", int64(len(sent)-1)), obskit.Error(err))
		logSnowflakeMessage(log(), err)
		appendErr = err
		res.importingJobs, res.failedJobs, reopened, unconfirmed = m.settleFailedAppend(ctx, ch, table, sent, len(sent)-1, jobIDs, log())
		res.failedReason = err.Error()
		appendTook += time.Since(appendStart)
	}
	stream := m.newChunker(ch.chunkRatio).Stream(onChunk, func(row int) { oversized = append(oversized, jobIDs[row]) })
	stream.ExpectRows(len(events))
	for i, e := range events {
		events[i] = nil // the row holds everything that is sent
		// The row's job ID is known before it is added: adding it may send it, if it is too large to wait for others.
		jobIDs = append(jobIDs, e.Metadata.JobID)
		if err := stream.AddJSON(e.Message.Data); err != nil {
			jobIDs = jobIDs[:len(jobIDs)-1]
			unmarshalable, marshalErr = append(unmarshalable, e.Metadata.JobID), err
		}
	}
	stream.Flush()
	ch.chunkRatio = stream.Ratio()
	if reopened != nil {
		reopened.chunkRatio = ch.chunkRatio
	}
	marshalTook := stream.EncodeTime()
	m.stats.tableStep("marshal").SendTiming(marshalTook)
	m.stats.tableStep("chunk").SendTiming(time.Since(start) - marshalTook - appendTook)
	m.stats.tableStep("append").SendTiming(appendTook)
	m.stats.tableChunks.Observe(float64(chunks))

	if len(oversized) > 0 {
		res.abort(oversized, "some events were aborted because they exceed the 4 MB request limit even when compressed")
	}
	if len(unmarshalable) > 0 {
		res.abort(unmarshalable, fmt.Sprintf("marshalling event: %v", marshalErr))
	}
	if n := len(res.importingJobs); n > 0 {
		res.imported = m.newImportInfo(ch, table, res.importingJobs[0], res.importingJobs[n-1], n)
		res.imported.UnconfirmedOffset = unconfirmed
	}
	return res, reopened
}

// newChunker returns a chunker of the configured chunk size, compression level and encoder concurrency, whose rows are
// expected to compress at the given ratio, 0 if unknown.
func (m *ManagerV2) newChunker(ratio float64) *restapi.Chunker {
	name := m.config.compressionLevel.Load()
	level, ok := restapi.CompressionLevel(name)
	if !ok {
		level = restapi.DefaultCompressionLevel
		m.warnInvalidLevel(name)
	}
	return restapi.NewChunker(m.config.maxChunkRawBytes.Load(),
		restapi.WithCompressionLevel(level),
		restapi.WithEncoderConcurrency(m.config.encoderConcurrency.Load()),
		restapi.WithRatio(ratio),
	)
}

// warnInvalidLevel warns that the configured compression level names no level, once per value rather than once per table.
func (m *ManagerV2) warnInvalidLevel(name string) {
	m.invalidLevelMu.Lock()
	defer m.invalidLevelMu.Unlock()
	if m.invalidLevelWarned == name {
		return
	}
	m.invalidLevelWarned = name
	m.logger.Warnn("Invalid SnowpipeStreaming.HP.compressionLevel, compressing at the default level instead",
		logger.NewStringField("compressionLevel", name),
		logger.NewStringField("defaultLevel", restapi.DefaultCompressionLevel.String()),
	)
}

// settleFailedAppend decides the outcome of the chunks sent once the chunk at index failed, the last of them, did.
//
// The failed append may still have reached Snowflake (e.g. its response was lost after the retries), and the chunks
// accepted before it aren't committed yet. Reopening the channel discards whatever isn't committed, so its committed
// offset then tells which chunks landed: those stay importing, every other one fails. If the channel can't be
// reopened, the chunks accepted so far stay importing for poll to confirm, and the rest fail. The failed chunk's end
// offset is then returned as unconfirmed: if it landed, the committed offset becomes it rather than the import's own,
// and it confirms the chunks before it too (see [importInfo.UnconfirmedOffset]).
//
// Snowflake reports the end offset of the last committed append, not the highest one, so a chunk landed only if the
// committed offset moved during this upload to its end offset, or to that of a later chunk sent before the failure.
// Comparing offsets for equality rather than order also holds when job IDs are below the channel's earlier committed
// offset, e.g. when they became visible late. When it can't tell, it fails the chunk: a retry may duplicate a row, but
// never loses one. The reopened channel is returned rather than recorded, as tables are sent in parallel.
func (m *ManagerV2) settleFailedAppend(ctx context.Context, ch *hpChannel, table string, chunks []restapi.Chunk, failed int, jobIDs []int64, log logger.Logger) (importing, failedJobs []int64, reopened *hpChannel, unconfirmed string) {
	// The append may have failed because the table was dropped or replaced: its columns are read again next time.
	m.forgetTableSchema(ch.ref.Schema, table)
	reopened, err := m.openChannel(ctx, ch.ref)
	if err != nil {
		log.Warnn("Failed to reopen channel after a failed append", obskit.Error(err))
		logSnowflakeMessage(log, err)
		ch.isBroken = true
		unconfirmed = strconv.FormatInt(jobIDs[chunks[failed].Last], 10)
		return chunkJobIDs(chunks[:failed], jobIDs), chunkJobIDs(chunks[failed:], jobIDs), nil, unconfirmed
	}

	landed := -1 // index of the last chunk known to have landed
	if committed := reopened.committedOffset; committed != ch.committedOffset {
		for i := failed; i >= 0; i-- {
			if strconv.FormatInt(jobIDs[chunks[i].Last], 10) == committed {
				landed = i
				break
			}
		}
	}
	return chunkJobIDs(chunks[:landed+1], jobIDs), chunkJobIDs(chunks[landed+1:], jobIDs), reopened, ""
}

// chunkRows returns the job IDs of the rows in the chunk.
func chunkRows(c restapi.Chunk, jobIDs []int64) []int64 {
	return jobIDs[c.First : c.Last+1]
}

// newImportInfo returns the import of count rows appended to the channel, from offset first to offset last, in the
// account of the current client.
func (m *ManagerV2) newImportInfo(ch *hpChannel, table string, first, last int64, count int) *importInfo {
	return &importInfo{
		ChannelID:   ch.ref.Channel,
		Offset:      strconv.FormatInt(last, 10),
		FirstOffset: strconv.FormatInt(first, 10),
		Table:       table,
		Count:       count,
		Version:     versionHP,
		Schema:      ch.ref.Schema,
		Database:    ch.ref.Database,
		Account:     normalizeAccount(m.apiCreds.account),
	}
}

// chunkJobIDs returns the job IDs of the rows in the chunks.
func chunkJobIDs(chunks []restapi.Chunk, jobIDs []int64) []int64 {
	var ids []int64
	for _, c := range chunks {
		ids = append(ids, chunkRows(c, jobIDs)...)
	}
	return ids
}

// sendDiscards sends discarded values to the discards table, as one stream of appends on the discards channel.
//
// Discards aren't jobs: batchrouter maps imports back to jobs by table, and no job belongs to the discards table, so
// a discards import only tells Poll when the discards are committed. Its offsets are therefore the discards channel's
// own sequence, one per append, rather than job IDs. sent is false when every discard was too large to send: nothing
// was appended, so there is no import to poll.
func (m *ManagerV2) sendDiscards(ctx context.Context, session warehouseSession, destConf *destConfig, discards []discardInfo) (imported *importInfo, sent bool, err error) {
	table := discardsTable()
	if _, err := m.ensureSchema(ctx, session, destConf.Namespace, table, discardsSchema()); err != nil {
		return nil, false, fmt.Errorf("preparing discards table: %w", err)
	}
	ch, err := m.channel(ctx, session, destConf, table, discardsSchema())
	if err != nil {
		return nil, false, fmt.Errorf("opening discards channel: %w", err)
	}
	rows := make([][]byte, 0, len(discards))
	for _, discard := range discards {
		b, err := jsonrs.Marshal(discardRowHPOf(discard))
		if err != nil {
			return nil, false, fmt.Errorf("marshalling discard: %w", err)
		}
		rows = append(rows, b)
	}
	chunks, oversizedRows := m.newChunker(ch.chunkRatio).Chunk(rows)
	if len(oversizedRows) > 0 {
		m.logger.Warnn("Dropping discards too large to send", logger.NewIntField("count", int64(len(oversizedRows))))
	}
	first, last := int64(0), int64(0)
	for i, chunk := range chunks {
		offset := max(lastOffset(ch)+1, 1) // the channel's next offset: every append gets its own
		err := m.appendChunk(ctx, ch, chunk.Body, offset, offset)
		restapi.ReleaseBody(chunk.Body)
		if err != nil {
			ch.isBroken = true
			return nil, false, err
		}
		if i == 0 {
			first = offset
		}
		last = offset
	}
	count := len(discards) - len(oversizedRows)
	if count == 0 {
		return nil, false, nil
	}
	m.stats.discards.Count(count)
	return m.newImportInfo(ch, table, first, last, count), true, nil
}

// countDuplicates reports events that are likely duplicates, without dropping them: job IDs repeated in the batch,
// and job IDs at or below the channel's committed offset. A job ID below the committed offset doesn't prove that its
// row landed, so events are never skipped on this basis.
func (m *ManagerV2) countDuplicates(log func() logger.Logger, ch *hpChannel, info *uploadInfo) {
	if info.tableName == whutils.ToProviderCase(whutils.SnowpipeStreaming, whutils.UsersTable) {
		return
	}
	if n := duplicateIDs(info.events); n > 0 {
		log().Warnn("Duplicate ids found in the events", logger.NewIntField("duplicateEvents", int64(n)), logger.NewStringField("reason", "batch"))
		m.stats.duplicateEventsInBatch.Count(n)
	}
	if ch.committedOffset == "" {
		return
	}
	committed, err := strconv.ParseInt(ch.committedOffset, 10, 64)
	if err != nil {
		return
	}
	n := lo.CountBy(info.events, func(e *event) bool { return e.Metadata.JobID >= 0 && e.Metadata.JobID <= committed })
	if n > 0 {
		log().Warnn("Duplicate ids found in the events", logger.NewIntField("duplicateEvents", int64(n)), logger.NewStringField("reason", "offset"))
		m.stats.duplicateEventsDueToOffset.Count(n)
	}
}

// duplicateIDs counts the events whose id an earlier event of the table has, as [checkForDuplicateIDsInBatch] does, but
// with typed keys rather than any: ids are strings, bar the odd number or boolean. A JSON id, which only a json id
// column holds, is compared by its text, or not at all when it is native JSON; the classic path can't compare either.
func duplicateIDs(events []*event) (n int) {
	idColumn := whutils.ToProviderCase(whutils.SnowpipeStreaming, "id")
	var (
		strs   = make(map[string]struct{}, len(events))
		raws   = make(map[string]struct{})
		others = make(map[any]struct{})
	)
	for _, e := range events {
		id, ok := e.Message.Data[idColumn]
		if !ok {
			continue
		}
		var dup bool
		switch v := id.(type) {
		case string:
			dup = seenBefore(strs, v)
		case json.RawMessage:
			dup = seenBefore(raws, string(v))
		case nil, float64, bool, json.Number:
			dup = seenBefore(others, id)
		}
		if dup {
			n++
		}
	}
	return n
}

// seenBefore adds key to the set, and reports whether it was in it already.
func seenBefore[K comparable](set map[K]struct{}, key K) bool {
	if _, ok := set[key]; ok {
		return true
	}
	set[key] = struct{}{}
	return false
}

func (m *ManagerV2) abortJobs(asyncDest *common.AsyncDestinationStruct, reason string) common.AsyncUploadOutput {
	m.stats.jobs.aborted.Count(len(asyncDest.ImportingJobIDs))
	return common.AsyncUploadOutput{
		AbortJobIDs:   asyncDest.ImportingJobIDs,
		AbortCount:    len(asyncDest.ImportingJobIDs),
		AbortReason:   reason,
		DestinationID: asyncDest.Destination.ID,
	}
}
