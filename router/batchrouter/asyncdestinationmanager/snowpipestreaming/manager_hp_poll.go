package snowpipestreaming

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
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
)

type statusResult struct {
	status *restapi.ChannelStatus
	err    error
}

type importState int

const (
	importInProgress importState = iota
	importCommitted
	importFailed
)

// Failed imports' channels are reopened at once so failed jobs can't also commit later.
func (m *ManagerV2) Poll(ctx context.Context, pollInput common.AsyncPoll) common.PollStatusResponse {
	ctx = context.WithoutCancel(ctx) // a reopen cut off by shutdown leaves the channel's state unknown
	start := time.Now()
	defer func() { m.stats.pollStep("total").Since(start) }()

	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(pollInput.ImportId), &infos); err != nil {
		m.logger.Errorn("Failed to unmarshal import id", obskit.Error(err))
		// Every early exit ends the batch: its polling state must not leak into the next.
		m.resetPolling()
		return common.PollStatusResponse{
			StatusCode: http.StatusBadRequest,
			Complete:   true,
			HasFailed:  true,
			Error:      fmt.Errorf("unmarshalling import id: %w", err).Error(),
		}
	}

	// After a restart, Poll can run before any Upload.
	var destConf destConfig
	if err := destConf.Decode(m.destination.Config); err != nil {
		return m.failAll(infos, fmt.Errorf("decoding destination config: %w", err))
	}
	if err := m.ensureAPI(&destConf); err != nil {
		return m.failAll(infos, err)
	}

	pending := lo.Reject(infos, func(info *importInfo, _ int) bool {
		return lo.HasKey(m.state.polled, importKey(info))
	})
	m.stats.pollImports.Observe(float64(len(pending)))
	inProgress := m.checkImports(ctx, &destConf, pending)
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

	return m.settle(ctx, &destConf, infos)
}

func (m *ManagerV2) resetPolling() {
	m.state.pollingStartTime = time.Time{}
	m.state.polled = make(map[channelKey]*importInfo)
}

func (m *ManagerV2) checkImports(ctx context.Context, destConf *destConfig, infos []*importInfo) []*importInfo {
	steps := newStepTimer(m.stats.pollStep)
	statuses := m.fetchStatuses(ctx, destConf, infos)
	steps.done("fetch_statuses")
	inProgress := lo.Filter(infos, func(info *importInfo, _ int) bool {
		return m.resolve(destConf, info, statuses[info]) == importInProgress
	})
	steps.done("resolve")
	return inProgress
}

// One call per pipe, pollConcurrency pipes at a time.
func (m *ManagerV2) fetchStatuses(ctx context.Context, destConf *destConfig, infos []*importInfo) map[*importInfo]statusResult {
	var (
		mu          sync.Mutex
		statuses    = make(map[*importInfo]statusResult, len(infos))
		failedPipes int
		firstErr    error
		g           errgroup.Group
	)
	g.SetLimit(concurrencyLimit(m.config.pollConcurrency))
	for pipe, imports := range lo.GroupBy(infos, func(info *importInfo) restapi.PipeRef { return pipeOf(destConf, info) }) {
		channels := lo.Uniq(lo.Map(imports, func(info *importInfo, _ int) string { return info.ChannelID }))
		g.Go(func() error {
			found, err := m.channelStatuses(ctx, pipe, channels)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failedPipes++
				firstErr = cmp.Or(firstErr, err)
			}
			for _, info := range imports {
				res := statusResult{err: err} // a failed read leaves only this pipe's imports in progress
				if st, ok := found[info.ChannelID]; ok {
					res.status = &st
				}
				statuses[info] = res
			}
			return nil
		})
	}
	_ = g.Wait()
	if failedPipes > 0 {
		m.logger.Warnn("Failed to get channel statuses, polling again", logger.NewIntField("tables", int64(failedPipes)), obskit.Error(firstErr))
	}
	return statuses
}

func pipeOf(destConf *destConfig, info *importInfo) restapi.PipeRef {
	return restapi.DefaultPipe(destConf.Database, destConf.Namespace, info.Table)
}

func (m *ManagerV2) resolve(destConf *destConfig, info *importInfo, res statusResult) importState {
	log := m.logger.Withn(
		logger.NewStringField("table", info.Table),
		logger.NewStringField("channel", info.ChannelID),
		logger.NewStringField("expectedOffset", info.Offset),
	)
	clearFailure(info)

	switch {
	case res.err != nil: // logged once by fetchStatuses
		return importInProgress
	case res.status == nil:
		// The table may have been recreated with other columns.
		m.forgetTableSchema(destConf.Namespace, info.Table)
		m.stats.nullOffsetRecovery("channel_not_found").Increment()
		m.markFailed(info, nil, "channel not found")
		return importFailed
	case !res.status.Healthy():
		m.markFailed(info, nil, fmt.Sprintf("channel status is %s", res.status.ChannelStatusCode))
		return importFailed
	}

	committed, appended := res.status.CommittedOffset(), ""
	ch := m.channelFor(info)
	var rej rejection
	if ch != nil {
		m.recordRowErrors(log, ch, res.status)
		rej = ch.rejection()
		appended = ch.appendedOffset
		if committed == "" && ch.committedOffset != "" {
			// The channel lost its committed offset: its table was replaced, maybe with other columns.
			m.forgetTableSchema(destConf.Namespace, info.Table)
		}
		ch.committedOffset = committed
	}

	state, failedRange, err := resolveImport(committed, appended, info.Offset)
	switch state {
	case importCommitted:
		if ch == nil {
			m.warnRejectedAfterRestart(log, res.status, info)
		} else if m.abortIfRejected(log, rej, info) {
			return importFailed
		}
		if ch != nil && ch.appendedOffset == info.Offset && !ch.appendedAt.IsZero() {
			m.stats.commitLatency.Since(ch.appendedAt)
		}
		m.state.polled[importKey(info)] = info
	case importFailed:
		branch := "lost"
		if committed == "" {
			branch = "empty_offset"
			// Nothing committed on a channel that had the import's rows: its table may have been replaced.
			m.forgetTableSchema(destConf.Namespace, info.Table)
		}
		m.stats.nullOffsetRecovery(branch).Increment()
		log.Warnn("Import failed",
			logger.NewStringField("committedOffset", committed),
			logger.NewStringField("appendedOffset", appended),
			obskit.Error(err),
		)
		m.markFailed(info, failedRange, err.Error())
		m.abortIfRejectedCommitted(log, rej, info, failedRange)
	}
	return state
}

// Snowflake reports the last committed append, so an import is committed only at its own offset.
func resolveImport(committed, appended, expected string) (state importState, failed *failedJobIds, err error) {
	expectedID, err := strconv.ParseInt(expected, 10, 64)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing expected offset %q: %w", expected, err)
	}
	appendedID, appendedErr := strconv.ParseInt(appended, 10, 64)
	switch {
	case committed == expected:
		return importCommitted, nil, nil
	case appended == expected:
		return importInProgress, nil, nil
	case appended != committed && appendedErr == nil && appendedID < expectedID:
		return importInProgress, nil, nil
	case committed == "":
		return importFailed, nil, fmt.Errorf("nothing committed on the channel and rows up to offset %d are no longer pending", expectedID)
	}
	committedID, err := strconv.ParseInt(committed, 10, 64)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing committed offset %q: %w", committed, err)
	}
	if committedID < expectedID {
		return importFailed, &failedJobIds{Start: committedID + 1, End: expectedID},
			fmt.Errorf("rows lost: committed offset %d, expected offset %d, no longer pending", committedID, expectedID)
	}
	return importFailed, nil, fmt.Errorf("none of the rows up to offset %d committed: the channel's committed offset %d is above it, and they are no longer pending", expectedID, committedID)
}

func clearFailure(info *importInfo) {
	info.Failed, info.Aborted, info.AbortedJobIds, info.FailedJobIds, info.Reason = false, false, nil, nil, ""
}

func (m *ManagerV2) markFailed(info *importInfo, failedRange *failedJobIds, reason string) {
	info.Failed, info.FailedJobIds, info.Reason = true, failedRange, reason
	m.state.polled[importKey(info)] = info
}

// An import whose channel couldn't be reopened stays in progress: its rows may still commit.
func (m *ManagerV2) settle(ctx context.Context, destConf *destConfig, infos []*importInfo) common.PollStatusResponse {
	results := lo.Map(infos, func(info *importInfo, _ int) *importInfo { return m.state.polled[importKey(info)] })
	isFailed := func(info *importInfo, _ int) bool { return info.Failed }
	recoverStart := time.Now()
	deferred := m.recoverFailedImports(ctx, destConf, lo.Filter(results, isFailed))
	m.stats.pollStep("recover_failed").Since(recoverStart)
	if len(deferred) > 0 {
		// Settled by the next poll; the other imports' outcomes are kept until then.
		for _, info := range deferred {
			m.requeue(info)
		}
		m.startPollingTimer()
		return common.PollStatusResponse{InProgress: true}
	}
	return m.finishBatch(results)
}

func (m *ManagerV2) startPollingTimer() {
	if m.state.pollingStartTime.IsZero() {
		m.state.pollingStartTime = m.now()
	}
}

func (m *ManagerV2) finishBatch(results []*importInfo) common.PollStatusResponse {
	m.updateJobStatistics(results)
	m.resetPolling()
	// Filtered here, not before recovery: recovering a failed import can find it committed after all.
	return m.base.buildPollStatusResponse(results, lo.Filter(results, func(info *importInfo, _ int) bool { return info.Failed }))
}

// updateJobStatistics skips the discards import, which holds no job, and aborted imports, counted by GetUploadStats.
func (m *ManagerV2) updateJobStatistics(infos []*importInfo) {
	var succeeded, failed int
	for _, info := range infos {
		switch {
		case info.Table == discardsTable():
		case info.Aborted:
			// counted by GetUploadStats
		case info.Failed:
			failed += info.Count
		default:
			succeeded += info.Count
		}
	}
	m.stats.jobsSucceeded.Count(succeeded)
	m.stats.jobsFailed.Count(failed)
}

func (m *ManagerV2) requeue(info *importInfo) {
	clearFailure(info)
	delete(m.state.polled, importKey(info))
}

// markAborted aborts the import's jobs in range, or all if nil; the others succeed, as their rows landed.
func (m *ManagerV2) markAborted(info *importInfo, aborted *failedJobIds, reason string) {
	info.Failed, info.Aborted, info.AbortedJobIds, info.FailedJobIds, info.Reason = true, true, aborted, nil, reason
	m.state.polled[importKey(info)] = info
}
