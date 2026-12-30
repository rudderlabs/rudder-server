package snowpipestreaming

import (
	"fmt"
	"math"
	"net/http"
	"strconv"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

// Rejected rows don't fail the import: the rest commit. rows_error_count is cumulative, so count the increase.
func (m *ManagerV2) recordRowErrors(log logger.Logger, ch *hpChannel, status *restapi.ChannelStatus) {
	rejected := status.RowsErrorCount - ch.rowsErrorBaseline
	ch.rowsErrorBaseline = status.RowsErrorCount
	if rejected <= 0 {
		return
	}
	lastRejectedOffset := lo.FromPtr(status.LastErrorOffsetUpperBound)
	m.stats.rowErrors.Count(int(rejected))
	log.Warnn("Snowflake skipped rows",
		logger.NewIntField("rowErrors", rejected),
		logger.NewStringField("lastErrorOffset", lastRejectedOffset),
	)
	if ch.fromEarlierUpload(lastRejectedOffset) {
		return // an earlier batch's: nothing polls it anymore
	}
	ch.rejectedRows += rejected
	ch.lastRejectedOffset = lastRejectedOffset
}

// Without its channel's error baseline, a restarted poll can't tell this import's rejections from older ones, so its
// jobs succeed. A last error within the import's offsets likely is one of its own: flag it.
func (m *ManagerV2) warnRejectedAfterRestart(log logger.Logger, status *restapi.ChannelStatus, info *importInfo) {
	if status.RowsErrorCount == 0 || info.Table == discardsTable() {
		return
	}
	lastRejected, err := strconv.ParseInt(lo.FromPtr(status.LastErrorOffsetUpperBound), 10, 64)
	if err != nil {
		return
	}
	importStart, err := strconv.ParseInt(info.StartOffset, 10, 64)
	if err != nil {
		return
	}
	importEnd, err := strconv.ParseInt(info.Offset, 10, 64)
	if err != nil || lastRejected < importStart || lastRejected > importEnd {
		return
	}
	m.stats.rejectedAfterRestart.Increment()
	log.Warnn("Snowflake may have skipped rows of a batch polled after a restart: its jobs succeed",
		logger.NewStringField("lastErrorOffset", strconv.FormatInt(lastRejected, 10)),
	)
}

// rejection is what Snowflake rejected on a channel since the upload.
type rejection struct {
	rows       int64
	lastOffset string
}

func (m *ManagerV2) abortIfRejected(log logger.Logger, rej rejection, info *importInfo) bool {
	rejected, aborted := rejectedRange(rej, info)
	if !rejected {
		return false
	}
	m.markAborted(info, aborted, rejectionReason(rej, info))
	m.countRejection(log, rej, info)
	return true
}

// abortIfRejectedCommitted aborts committed jobs with rejected rows; the jobs in failed are retried.
func (m *ManagerV2) abortIfRejectedCommitted(log logger.Logger, rej rejection, info *importInfo, failed *failedJobIds) {
	rejected, aborted := committedRejectedRange(rej, info, failed)
	if !rejected {
		return
	}
	m.markAborted(info, aborted, fmt.Sprintf("%s; rows from offset %d were not committed", rejectionReason(rej, info), failed.Start))
	info.FailedJobIds = failed
	m.countRejection(log, rej, info)
}

// rejectedRange returns the jobs to abort, nil for all. Jobs arrive in ID order, so those up to the last append with
// rejected rows are aborted: Snowflake doesn't say which earlier appends had the others. Later jobs succeed.
func rejectedRange(rej rejection, info *importInfo) (rejected bool, aborted *failedJobIds) {
	upper, ok := rejectedUpper(rej, info)
	if !ok {
		return false, nil
	}
	last, err := strconv.ParseInt(info.Offset, 10, 64)
	if err != nil {
		return false, nil
	}
	switch {
	case upper > last: // a later append's rejection
		return false, nil
	case upper == last:
		return true, nil
	default:
		return true, &failedJobIds{Start: fromFirstJob, End: upper}
	}
}

// committedRejectedRange is [rejectedRange] for a partly committed import. If the last rejecting append was lost and
// more than one row was rejected, all committed jobs are aborted.
func committedRejectedRange(rej rejection, info *importInfo, failed *failedJobIds) (rejected bool, aborted *failedJobIds) {
	upper, ok := rejectedUpper(rej, info)
	if failed == nil || !ok {
		return false, nil
	}
	committed := failed.Start - 1
	switch {
	case upper <= committed:
		return true, &failedJobIds{Start: fromFirstJob, End: upper}
	case upper <= failed.End && rej.rows > 1:
		return true, &failedJobIds{Start: fromFirstJob, End: committed}
	default:
		return false, nil
	}
}

const fromFirstJob = math.MinInt64

// rejectedUpper is false if nothing was rejected, or for the discards import, which no job belongs to.
func rejectedUpper(rej rejection, info *importInfo) (int64, bool) {
	if rej.rows <= 0 || info.Table == discardsTable() {
		return 0, false
	}
	upper, err := strconv.ParseInt(rej.lastOffset, 10, 64)
	return upper, err == nil
}

// rejectionReason holds identifiers only: Snowflake's message can quote the rejected values.
func rejectionReason(rej rejection, info *importInfo) string {
	return fmt.Sprintf("Snowflake rejected %d rows of the import into table %s on channel %s, the last one at or below offset %s",
		rej.rows, info.Table, info.ChannelID, rej.lastOffset)
}

func (m *ManagerV2) countRejection(log logger.Logger, rej rejection, info *importInfo) {
	fields := []logger.Field{logger.NewIntField("rejectedRows", rej.rows)}
	if info.AbortedJobIds != nil {
		fields = append(fields, logger.NewIntField("abortedUpToJobID", info.AbortedJobIds.End))
	}
	log.Warnn("Aborting jobs of an import with rows Snowflake rejected", fields...)
}

func (m *ManagerV2) GetUploadStats(input common.GetUploadStatsInput) common.GetUploadStatsResponse {
	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(input.FailedJobParameters), &infos); err != nil || !lo.SomeBy(infos, func(info *importInfo) bool { return info.Aborted }) {
		return m.base.GetUploadStats(input) // reports the error
	}
	byTable := lo.KeyBy(infos, func(info *importInfo) string { return info.Table })
	meta := common.EventStatMeta{FailedReasons: make(map[int64]string), AbortedReasons: make(map[int64]string)}
	var landed, failed, aborted int // jobs of aborted imports: Poll counts the others
	for _, job := range input.ImportingList {
		info, ok := byTable[jobTable(job)]
		switch {
		case !ok:
		case info.Aborted && within(job.JobID, info.AbortedJobIds):
			meta.AbortedKeys = append(meta.AbortedKeys, job.JobID)
			meta.AbortedReasons[job.JobID] = info.Reason
			aborted++
		case failedJob(job.JobID, info):
			meta.FailedKeys = append(meta.FailedKeys, job.JobID)
			meta.FailedReasons[job.JobID] = info.Reason
			failed += lo.Ternary(info.Aborted, 1, 0)
		default:
			meta.SucceededKeys = append(meta.SucceededKeys, job.JobID)
			landed += lo.Ternary(info.Aborted, 1, 0)
		}
	}
	m.stats.jobsSucceeded.Count(landed)
	m.stats.jobsFailed.Count(failed)
	m.stats.jobsAborted.Count(aborted)
	m.stats.abortedOnRejection.Count(aborted)
	return common.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: meta}
}

// As on the classic path, a failed import's jobs fail unless FailedJobIds limits them. An aborted one's jobs past
// AbortedJobIds landed, unless FailedJobIds holds them.
func failedJob(id int64, info *importInfo) bool {
	if info.Aborted {
		return info.FailedJobIds != nil && within(id, info.FailedJobIds)
	}
	return info.Failed && within(id, info.FailedJobIds)
}

// within holds for any id if r is nil.
func within(id int64, r *failedJobIds) bool {
	return r == nil || (id >= r.Start && id <= r.End)
}

// jobTable falls back to the payload for jobs uploaded before the importing parameters held the table.
func jobTable(job *jobsdb.JobT) string {
	if table := gjson.GetBytes(job.LastJobStatus.Parameters, "metadata.table"); table.Exists() {
		return table.String()
	}
	return gjson.GetBytes(job.EventPayload, "metadata.table").String()
}
