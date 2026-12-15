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

// Rejected rows don't fail the import: the rest commit. rows_error_count is cumulative, so report the delta.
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
	// Documented as redacted, but free text we don't control: debug level only, truncated, and never in a job's error.
	if message := lo.FromPtr(status.LastErrorMessage); message != "" {
		log.Debugn("Snowflake's last row error", logger.NewStringField("snowflakeMessage", restapi.TruncateMessage(message)))
	}
}

// rejection is what Snowflake rejected on a channel since the upload.
type rejection struct {
	rows       int64
	lastOffset string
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
	case upper > last:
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

// rejectionReason holds identifiers only: Snowflake's message can quote the rejected values.
func rejectionReason(rej rejection, info *importInfo) string {
	return fmt.Sprintf("Snowflake rejected %d rows of the import into table %s on channel %s, the last one at or below offset %s",
		rej.rows, info.Table, info.ChannelID, rej.lastOffset)
}

func (m *ManagerV2) countRejection(log logger.Logger, rej rejection, info *importInfo) {
	// GetUploadStats counts the aborted jobs: the import holds only their range.
	fields := []logger.Field{logger.NewIntField("rejectedRows", rej.rows)}
	if info.AbortedJobIds != nil {
		fields = append(fields, logger.NewIntField("abortedUpToJobID", info.AbortedJobIds.End))
	}
	log.Warnn("Aborting jobs of an import with rows Snowflake rejected", fields...)
}

// jobTable falls back to the payload for jobs uploaded before the importing parameters held the table.
func jobTable(job *jobsdb.JobT) string {
	if table := gjson.GetBytes(job.LastJobStatus.Parameters, "metadata.table"); table.Exists() {
		return table.String()
	}
	return gjson.GetBytes(job.EventPayload, "metadata.table").String()
}

func (m *ManagerV2) GetUploadStats(input common.GetUploadStatsInput) common.GetUploadStatsResponse {
	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(input.FailedJobParameters), &infos); err != nil {
		return m.base.GetUploadStats(input) // reports the error
	}
	aborted := make(map[string]*importInfo)
	for _, info := range infos {
		if info.Aborted {
			aborted[info.Table] = info
		}
	}
	if len(aborted) == 0 {
		return m.base.GetUploadStats(input)
	}
	within := func(job *jobsdb.JobT, r *failedJobIds) bool { return job.JobID >= r.Start && job.JobID <= r.End }
	type jobImport struct {
		job  *jobsdb.JobT
		info *importInfo
	}
	var abortedJobs, failedJobs []jobImport
	var landedJobs, otherJobs []*jobsdb.JobT
	for _, job := range input.ImportingList {
		info, ok := aborted[jobTable(job)]
		switch {
		case !ok:
			otherJobs = append(otherJobs, job)
		case info.AbortedJobIds == nil || within(job, info.AbortedJobIds):
			abortedJobs = append(abortedJobs, jobImport{job: job, info: info})
		case info.FailedJobIds != nil && within(job, info.FailedJobIds):
			failedJobs = append(failedJobs, jobImport{job: job, info: info})
		default:
			landedJobs = append(landedJobs, job)
		}
	}
	params, err := jsonrs.Marshal(lo.Filter(infos, func(info *importInfo, _ int) bool { return !info.Aborted }))
	if err != nil {
		return common.GetUploadStatsResponse{StatusCode: http.StatusInternalServerError, Error: fmt.Errorf("marshalling imports: %w", err).Error()}
	}
	// The classic path settles the jobs of the other imports.
	input.FailedJobParameters, input.ImportingList = string(params), otherJobs
	res := m.base.GetUploadStats(input)
	if res.StatusCode != http.StatusOK {
		return res
	}
	res.Metadata.SucceededKeys = append(res.Metadata.SucceededKeys, lo.Map(landedJobs, func(job *jobsdb.JobT, _ int) int64 { return job.JobID })...)
	report := func(jobs []jobImport, keys []int64, reasons map[int64]string) []int64 {
		for _, j := range jobs {
			keys = append(keys, j.job.JobID)
			reasons[j.job.JobID] = j.info.Reason
		}
		return keys
	}
	if len(failedJobs) > 0 && res.Metadata.FailedReasons == nil {
		res.Metadata.FailedReasons = make(map[int64]string, len(failedJobs))
	}
	res.Metadata.FailedKeys = report(failedJobs, res.Metadata.FailedKeys, res.Metadata.FailedReasons)
	res.Metadata.AbortedReasons = make(map[int64]string, len(abortedJobs))
	res.Metadata.AbortedKeys = report(abortedJobs, res.Metadata.AbortedKeys, res.Metadata.AbortedReasons)
	// Poll counts the jobs of the other imports.
	m.stats.jobsSucceeded.Count(len(landedJobs))
	m.stats.jobsFailed.Count(len(failedJobs))
	m.stats.jobsAborted.Count(len(abortedJobs))
	m.stats.abortedOnRejection.Count(len(abortedJobs))
	return res
}
