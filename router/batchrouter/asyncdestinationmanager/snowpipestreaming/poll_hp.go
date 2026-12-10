package snowpipestreaming

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

// importState is the state of an import, derived from its channel's offsets.
type importState int

const (
	importInProgress importState = iota
	importCommitted
	importFailed
)

// resolveImport decides the state of an import from the channel's committed offset, the offset this process last
// appended on the channel (empty if unknown, e.g. after a restart or a reopen), the import's first and expected
// (last) offsets, and its unconfirmed offset (see [importInfo.UnconfirmedOffset], empty if none).
//
// Snowflake reports the end offset of the last committed append, not the highest one, so offsets are compared for
// equality: the import is committed when the committed offset is its own last offset, or the end offset of the append
// that followed it with an unknown outcome, and still pending when this process appended up to it. Otherwise its
// uncommitted rows are gone. If the committed offset falls within the import's own range, the rows up to it landed
// and only the rest failed; otherwise, e.g. when the import's job IDs are below an offset the channel committed
// earlier, none of them landed. For a failed import, failed is the range of failed job IDs, or nil when all of the
// import's jobs failed. An empty committed offset (a fresh channel, or one whose table was replaced) is handled before
// parsing, never as a number.
func resolveImport(committed, appended, first, expected, unconfirmed string) (state importState, failed *failedJobIds, err error) {
	expectedID, err := strconv.ParseInt(expected, 10, 64)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing expected offset %q: %w", expected, err)
	}
	switch {
	case committed == expected:
		return importCommitted, nil, nil
	case unconfirmed != "" && committed == unconfirmed:
		// The append after the import landed: it was sent on the same channel after the import's rows were accepted.
		return importCommitted, nil, nil
	case appended == expected:
		return importInProgress, nil, nil // appended in this process, not committed yet
	case committed == "":
		return importFailed, nil, fmt.Errorf("nothing committed on the channel and rows up to offset %d are no longer pending", expectedID)
	}
	committedID, err := strconv.ParseInt(committed, 10, 64)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing committed offset %q: %w", committed, err)
	}
	firstID := int64(math.MinInt64) // imports without a first offset: any offset below the expected one may be theirs
	if first != "" {
		if firstID, err = strconv.ParseInt(first, 10, 64); err != nil {
			return importFailed, nil, fmt.Errorf("parsing first offset %q: %w", first, err)
		}
	}
	if committedID >= firstID && committedID < expectedID {
		return importFailed, &failedJobIds{Start: committedID + 1, End: expectedID},
			fmt.Errorf("rows lost: committed offset %d, expected offset %d, no longer pending", committedID, expectedID)
	}
	return importFailed, nil, fmt.Errorf("none of the rows from offset %s to %d committed: the channel's committed offset is %d, and they are no longer pending", first, expectedID, committedID)
}

// Poll checks the imports against their channels' status. Imports that reached a terminal state are remembered until
// every import of the batch has, so later polls only check the rest. Channels of failed imports are reopened right
// away, which discards their uncommitted rows, so that the jobs failed here can't also be committed later.
func (m *ManagerV2) Poll(_ context.Context, pollInput common.AsyncPoll) common.PollStatusResponse {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	ctx := context.Background() // see Upload
	start := time.Now()
	defer func() { m.stats.pollStep("total").Since(start) }()

	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(pollInput.ImportId), &infos); err != nil {
		m.logger.Errorn("Failed to unmarshal import id", obskit.Error(err))
		// Complete, like every other early exit: the batch is over, so its polling state must not leak into the next.
		m.resetPolling()
		return common.PollStatusResponse{
			StatusCode: http.StatusBadRequest,
			Complete:   true,
			HasFailed:  true,
			Error:      fmt.Errorf("unmarshalling import id: %w", err).Error(),
		}
	}

	// After a restart, Poll can run before any Upload: the client is built from the destination's config.
	var destConf destConfig
	if err := destConf.Decode(m.destination.Config); err != nil {
		return m.failAll(infos, fmt.Errorf("decoding destination config: %w", err))
	}
	if err := m.ensureAPI(&destConf); err != nil {
		return m.failAll(infos, err)
	}

	pending := make([]*importInfo, 0, len(infos))
	for _, info := range infos {
		if _, done := m.state.polled[info.Table]; done {
			continue
		}
		if m.fromOtherAccount(info) {
			// Its channel is in the old account, where rows may still commit: the current account's channel of the same
			// name is another one, so it is neither checked nor reopened, and the jobs are retried.
			m.logger.Warnn("Failing an import written to another account",
				logger.NewStringField("table", info.Table),
				logger.NewStringField("channel", info.ChannelID),
			)
			m.markFailed(info, nil, "the destination's account changed while the import was in flight")
			continue
		}
		pending = append(pending, info)
	}
	m.stats.pollImports.Observe(float64(len(pending)))
	inProgress := m.checkImports(ctx, destConf.Database, pending)
	if len(inProgress) > 0 {
		m.stats.pollingInProgress.Increment()
		if m.state.pollingStartTime.IsZero() {
			m.state.pollingStartTime = m.now()
			return common.PollStatusResponse{InProgress: true}
		}
		duration, threshold := m.now().Sub(m.state.pollingStartTime), m.config.stuckPipelineTime.Load()
		if duration <= threshold {
			return common.PollStatusResponse{InProgress: true}
		}
		m.logger.Warnn("Stuck snowpipe pipeline detected",
			logger.NewDurationField("duration", duration),
			logger.NewDurationField("threshold", threshold),
			logger.NewIntField("imports", int64(len(inProgress))),
		)
		for _, info := range inProgress {
			m.markFailed(info, nil, fmt.Sprintf("events still in progress after threshold: %s > %s", duration, threshold))
		}
	}

	results := lo.Map(infos, func(info *importInfo, _ int) *importInfo { return m.state.polled[info.Table] })
	isFailed := func(info *importInfo, _ int) bool { return info.Failed }
	recoverStart := time.Now()
	m.recoverFailedImports(ctx, destConf.Database, lo.Filter(results, isFailed))
	m.stats.pollStep("recover_failed").Since(recoverStart)
	m.updateJobStatistics(results)
	m.resetPolling()
	// Filtered again: recovering a failed import can find it committed after all.
	return m.base.buildPollStatusResponse(results, lo.Filter(results, isFailed))
}

// statusResult is the status of an import's channel: nil if the channel (or its table) doesn't exist.
type statusResult struct {
	status *restapi.ChannelStatus
	err    error
}

// checkImports reads the status of each import's channel and records the imports that reached a terminal state.
// It returns the imports still in progress, including those whose status couldn't be read.
func (m *ManagerV2) checkImports(ctx context.Context, database string, infos []*importInfo) []*importInfo {
	steps := newStepTimer(m.stats.pollStep)
	statuses := m.fetchStatuses(ctx, database, infos)
	steps.done("fetch_statuses")
	var inProgress []*importInfo
	for _, info := range infos {
		if m.resolve(info, statuses[info]) == importInProgress {
			inProgress = append(inProgress, info)
		}
	}
	steps.done("resolve")
	return inProgress
}

// fetchStatuses reads the status of every import's channel, at most pollConcurrency at a time.
func (m *ManagerV2) fetchStatuses(ctx context.Context, database string, infos []*importInfo) map[*importInfo]statusResult {
	var (
		mu       sync.Mutex
		statuses = make(map[*importInfo]statusResult, len(infos))
		g        errgroup.Group
	)
	g.SetLimit(m.config.pollConcurrency.Load())
	for _, info := range infos {
		g.Go(func() error {
			status, found, err := m.channelStatus(ctx, pipeOf(info, database), info.ChannelID)
			if !found {
				status = nil
			}
			mu.Lock()
			statuses[info] = statusResult{status: status, err: err}
			mu.Unlock()
			return nil // a failed read leaves this import in progress, without stopping the others
		})
	}
	_ = g.Wait()
	return statuses
}

// resolve decides the state of one import from its channel's status, recording it when it is terminal.
func (m *ManagerV2) resolve(info *importInfo, res statusResult) importState {
	log := m.logger.Withn(
		logger.NewStringField("table", info.Table),
		logger.NewStringField("channel", info.ChannelID),
		logger.NewStringField("expectedOffset", info.Offset),
	)
	clearFailure(info)

	switch {
	case res.err != nil:
		log.Warnn("Failed to get channel status, polling again", obskit.Error(res.err))
		logSnowflakeMessage(log, res.err)
		return importInProgress
	case res.status == nil:
		// The channel, or its table, is gone: the table may have been recreated with other columns.
		m.forgetTableSchema(info.Schema, info.Table)
		m.stats.nullOffsetRecovery("channel_not_found").Increment()
		m.markFailed(info, nil, "channel not found")
		return importFailed
	case !res.status.Healthy():
		m.markFailed(info, nil, fmt.Sprintf("channel status is %s", res.status.ChannelStatusCode))
		return importFailed
	}

	committed, appended := res.status.CommittedOffset(), ""
	ch := m.channelFor(info)
	if ch != nil {
		m.recordRowErrors(log, ch, res.status)
		appended = ch.appendedOffset
		if committed == "" && ch.committedOffset != "" {
			// The channel lost its committed offset: its table was replaced, maybe with other columns.
			m.forgetTableSchema(info.Schema, info.Table)
		}
		ch.committedOffset = committed
	}

	state, failedRange, err := resolveImport(committed, appended, info.FirstOffset, info.Offset, info.UnconfirmedOffset)
	switch state {
	case importCommitted:
		if ch != nil && m.abortIfRejected(log, ch, info) {
			return importFailed
		}
		if ch != nil && ch.appendedOffset == info.Offset && !ch.appendedAt.IsZero() {
			m.stats.commitLatency.Since(ch.appendedAt)
		}
		m.state.polled[info.Table] = info
	case importFailed:
		branch := "lost"
		if committed == "" {
			branch = "empty_offset"
			// Nothing committed on a channel that had the import's rows: its table may have been replaced.
			m.forgetTableSchema(info.Schema, info.Table)
		}
		m.stats.nullOffsetRecovery(branch).Increment()
		log.Warnn("Import failed",
			logger.NewStringField("committedOffset", committed),
			logger.NewStringField("appendedOffset", appended),
			obskit.Error(err),
		)
		m.markFailed(info, failedRange, err.Error())
	}
	return state
}

// channelStatus returns the status of one channel; found is false if the channel or its table doesn't exist.
func (m *ManagerV2) channelStatus(ctx context.Context, pipe restapi.PipeRef, channel string) (status *restapi.ChannelStatus, found bool, err error) {
	defer m.stats.apiTimer("bulk_channel_status")() // the API's name: one channel is a bulk of one
	statuses, err := m.api.BulkChannelStatus(ctx, pipe, []string{channel})
	if isTableGone(err) {
		// The table was dropped or replaced: rows not committed by then are gone, and waiting can't bring them back.
		// Snowflake may even have accepted appends for a moment after the drop without ever committing them (verified).
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	st, ok := statuses[channel]
	if !ok {
		return nil, false, nil
	}
	return &st, true, nil
}

// isTableGone reports whether Snowflake says the table, its default pipe or its schema no longer exists.
func isTableGone(err error) bool {
	apiErr, ok := errors.AsType[*restapi.APIError](err)
	if !ok {
		return false
	}
	switch apiErr.Code {
	case restapi.CodeTableDoesNotExist, restapi.CodePipeDoesNotExist, restapi.CodeSchemaDoesNotExist:
		return true
	}
	return false
}

// pipeOf returns the pipe an import was written to. Imports from before the database was recorded use the current one.
func pipeOf(info *importInfo, database string) restapi.PipeRef {
	return restapi.DefaultPipe(lo.CoalesceOrEmpty(info.Database, database), info.Schema, info.Table)
}

// fromOtherAccount reports whether the import was written to an account other than the current client's. Imports from
// before the account was recorded are assumed to be from the current one. Accounts are compared case-insensitively,
// as Snowflake does, so that imports recorded with another casing still match.
func (m *ManagerV2) fromOtherAccount(info *importInfo) bool {
	return info.Account != "" && normalizeAccount(info.Account) != normalizeAccount(m.apiCreds.account)
}

// channelFor returns the cached channel an import was written to, if this process still has it open.
func (m *ManagerV2) channelFor(info *importInfo) *hpChannel {
	ch, ok := m.state.channels[info.Table]
	if !ok || ch.ref.Channel != info.ChannelID || !ch.writesTo(lo.CoalesceOrEmpty(info.Database, ch.ref.Database), info.Schema) {
		return nil
	}
	return ch
}

// recordRowErrors reports the rows Snowflake skipped since the last poll. Skipped rows don't fail the import:
// Snowflake commits the other rows, so retrying would duplicate them. rows_error_count is cumulative per channel,
// so the delta since the channel was opened or last polled is reported, never a negative one.
func (m *ManagerV2) recordRowErrors(log logger.Logger, ch *hpChannel, status *restapi.ChannelStatus) {
	delta := status.RowsErrorCount - ch.rowsErrorBaseline
	ch.rowsErrorBaseline = status.RowsErrorCount
	if delta <= 0 {
		return
	}
	ch.rejectedRows += delta
	ch.lastRejectedOffset = lo.FromPtr(status.LastErrorOffsetUpperBound)
	m.stats.rowErrors.Count(int(delta))
	log.Warnn("Snowflake skipped rows",
		logger.NewIntField("rowErrors", delta),
		logger.NewStringField("lastErrorOffset", ch.lastRejectedOffset),
	)
	// Snowflake's message can quote the rejected values: debug level only, truncated, and never in a job's error.
	if message := lo.FromPtr(status.LastErrorMessage); message != "" {
		log.Debugn("Snowflake's last row error", logger.NewStringField("snowflakeMessage", restapi.TruncateMessage(message)))
	}
}

// rejectedWithin reports whether Snowflake rejected rows of the import: the channel's last append with errors ends
// within the import's offsets. Discards are never aborted, as no job belongs to them.
func (m *ManagerV2) rejectedWithin(ch *hpChannel, info *importInfo) bool {
	if ch.rejectedRows == 0 || info.Table == discardsTable() {
		return false
	}
	upper, err := strconv.ParseInt(ch.lastRejectedOffset, 10, 64)
	if err != nil {
		return false
	}
	last, err := strconv.ParseInt(info.Offset, 10, 64)
	if err != nil {
		return false
	}
	first := int64(math.MinInt64)
	if info.FirstOffset != "" {
		if first, err = strconv.ParseInt(info.FirstOffset, 10, 64); err != nil {
			return false
		}
	}
	return upper >= first && upper <= last
}

// abortIfRejected aborts a committed import if Snowflake rejected rows of it, and reports whether it did.
func (m *ManagerV2) abortIfRejected(log logger.Logger, ch *hpChannel, info *importInfo) bool {
	if !m.rejectedWithin(ch, info) {
		return false
	}
	// Identifiers only: Snowflake's message can quote the rejected values (see recordRowErrors).
	reason := fmt.Sprintf("Snowflake rejected %d rows of the import into table %s on channel %s, the last one at or below offset %s",
		ch.rejectedRows, info.Table, ch.ref.Channel, ch.lastRejectedOffset)
	log.Warnn("Aborting an import with rows Snowflake rejected", logger.NewIntField("rejectedRows", ch.rejectedRows))
	m.stats.abortedOnRejection.Count(info.Count)
	m.markAborted(info, reason)
	return true
}

func clearRejections(ch *hpChannel) {
	ch.rejectedRows, ch.lastRejectedOffset = 0, ""
}

// inheritRejections carries the rejections recorded on the channel a reopen replaces: reopening doesn't undo them.
func (ch *hpChannel) inheritRejections(from *hpChannel) {
	ch.rejectedRows, ch.lastRejectedOffset = from.rejectedRows, from.lastRejectedOffset
}

// markAborted aborts all of the import's jobs: they are reported as aborted, and not retried.
func (m *ManagerV2) markAborted(info *importInfo, reason string) {
	info.Failed, info.Aborted, info.FailedJobIds, info.Reason = true, true, nil, reason
	m.state.polled[info.Table] = info
}

func (m *ManagerV2) markFailed(info *importInfo, failedRange *failedJobIds, reason string) {
	info.Failed, info.FailedJobIds, info.Reason = true, failedRange, reason
	m.state.polled[info.Table] = info
}

// clearFailure resets an import's failure, before it is resolved again.
func clearFailure(info *importInfo) {
	info.Failed, info.Aborted, info.FailedJobIds, info.Reason = false, false, nil, ""
}

// resetPolling forgets the polling state of the batch, once all its imports reached a terminal state, and before a new
// batch is uploaded, in case a poll exited early. Rejections are kept until the next upload (see [ManagerV2.Upload]).
func (m *ManagerV2) resetPolling() {
	m.state.pollingStartTime = time.Time{}
	m.state.polled = make(map[string]*importInfo)
}

// reopening is a channel that recoverFailedImports reopens, with the failed imports written to it, and the outcome.
type reopening struct {
	ref     restapi.ChannelRef
	table   string
	imports []*importInfo
	ch      *hpChannel
	err     error
}

// recoverFailedImports reopens the channels of failed imports. Reopening discards their uncommitted rows, so the failed
// jobs can't be committed after being retried. The committed offset at reopen is final: jobs at or below it are
// committed, and only the jobs above it fail. An import found committed is still aborted if Snowflake rejected rows of
// it, as recorded on the channel before the reopen.
//
// Each channel is reopened once, however many of the imports were written to it, and channels are reopened in
// parallel, pollConcurrency at a time: after a stuck batch, every table's channel is. The pod's channels are only
// updated afterwards, one channel at a time, in the order of the imports.
func (m *ManagerV2) recoverFailedImports(ctx context.Context, database string, failed []*importInfo) {
	reopenings := m.channelsToReopen(database, failed)
	var g errgroup.Group
	g.SetLimit(m.config.pollConcurrency.Load())
	for _, r := range reopenings {
		g.Go(func() error {
			r.ch, r.err = m.openChannel(ctx, r.ref)
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: every outcome is in reopenings
	for _, r := range reopenings {
		m.recordReopening(r)
	}
}

// channelsToReopen returns the channels of the failed imports to reopen, each once, in the order of the imports. The
// tables' columns are forgotten: their previous channels are invalid or gone, maybe with the tables themselves.
func (m *ManagerV2) channelsToReopen(database string, failed []*importInfo) []*reopening {
	var reopenings []*reopening
	byRef := make(map[restapi.ChannelRef]*reopening)
	for _, info := range failed {
		if info.Aborted {
			continue // its rows committed: nothing to recover, and the abort stands
		}
		if m.fromOtherAccount(info) {
			continue // its channel is in the old account: nothing in the current one is touched
		}
		m.forgetTableSchema(info.Schema, info.Table)
		ref := restapi.ChannelRef{PipeRef: pipeOf(info, database), Channel: info.ChannelID}
		r, ok := byRef[ref]
		if !ok {
			r = &reopening{ref: ref, table: info.Table}
			byRef[ref] = r
			reopenings = append(reopenings, r)
		}
		if !slices.Contains(r.imports, info) { // imports are polled by table: one can be listed twice
			r.imports = append(r.imports, info)
		}
	}
	return reopenings
}

// recordReopening records a reopened channel in the pod state, and settles each of its imports from the channel's
// committed offset. A channel that couldn't be reopened is forgotten, and its imports stay failed.
func (m *ManagerV2) recordReopening(r *reopening) {
	log := m.logger.Withn(logger.NewStringField("table", r.table), logger.NewStringField("channel", r.ref.Channel))
	if r.err != nil {
		// The next upload reopens it. Until then nothing else is appended, so the outcome stands.
		log.Warnn("Failed to reopen channel of failed import", logger.NewIntField("imports", int64(len(r.imports))), obskit.Error(r.err))
		logSnowflakeMessage(log, r.err)
		delete(m.state.channels, r.table)
		return
	}
	if previous := m.channelFor(r.imports[0]); previous != nil {
		r.ch.inheritRejections(previous)
		r.ch.chunkRatio = previous.chunkRatio // the rows to come are as compressible after a reopen
	}
	m.state.channels[r.table] = r.ch

	for _, info := range r.imports {
		state, failedRange, _ := resolveImport(r.ch.committedOffset, "", info.FirstOffset, info.Offset, info.UnconfirmedOffset)
		switch state {
		case importCommitted:
			clearFailure(info)
			if m.abortIfRejected(log, r.ch, info) {
				continue
			}
			log.Infon("Import committed before its channel was reopened", logger.NewStringField("committedOffset", r.ch.committedOffset))
		case importFailed:
			info.FailedJobIds = failedRange
		}
	}
}

// failAll fails every import of the batch, when their channels can't be checked at all.
func (m *ManagerV2) failAll(infos []*importInfo, err error) common.PollStatusResponse {
	m.logger.Warnn("Failing all imports", obskit.Error(err))
	for _, info := range infos {
		info.Failed, info.FailedJobIds, info.Reason = true, nil, err.Error()
	}
	m.updateJobStatistics(infos)
	m.resetPolling()
	return m.base.buildPollStatusResponse(infos, infos)
}

func (m *ManagerV2) updateJobStatistics(infos []*importInfo) {
	var succeeded, failed, aborted int
	for _, info := range infos {
		switch {
		case info.Aborted:
			aborted += info.Count
		case info.Failed:
			failed += info.Count
		default:
			succeeded += info.Count
		}
	}
	m.stats.jobs.succeeded.Count(succeeded)
	m.stats.jobs.failed.Count(failed)
	m.stats.jobs.aborted.Count(aborted)
}

// jobTable returns the table a job was uploaded to: from its importing status, where the batch router stores the job's
// importing parameters, or from its payload for jobs uploaded before those were set.
func jobTable(job *jobsdb.JobT) string {
	if table := gjson.GetBytes(job.LastJobStatus.Parameters, "metadata.table"); table.Exists() {
		return table.String()
	}
	return gjson.GetBytes(job.EventPayload, "metadata.table").String()
}

// GetUploadStats maps the polled imports back to jobs, by table, as on the classic path, and reports the jobs of
// aborted imports (rows Snowflake rejected) as aborted.
func (m *ManagerV2) GetUploadStats(input common.GetUploadStatsInput) common.GetUploadStatsResponse {
	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(input.FailedJobParameters), &infos); err != nil {
		return m.base.GetUploadStats(input) // reports the error
	}
	aborted := make(map[string]*importInfo)
	others := lo.Filter(infos, func(info *importInfo, _ int) bool {
		if info.Aborted {
			aborted[info.Table] = info
		}
		return !info.Aborted
	})
	if len(aborted) == 0 {
		return m.base.GetUploadStats(input)
	}
	params, err := jsonrs.Marshal(others)
	if err != nil {
		return common.GetUploadStatsResponse{StatusCode: http.StatusInternalServerError, Error: fmt.Errorf("marshalling imports: %w", err).Error()}
	}
	input.FailedJobParameters = string(params)
	res := m.base.GetUploadStats(input)
	if res.StatusCode != http.StatusOK {
		return res
	}
	res.Metadata.AbortedReasons = make(map[int64]string)
	for _, job := range input.ImportingList {
		info, ok := aborted[jobTable(job)]
		if !ok {
			continue
		}
		res.Metadata.AbortedKeys = append(res.Metadata.AbortedKeys, job.JobID)
		res.Metadata.AbortedReasons[job.JobID] = info.Reason
	}
	return res
}
