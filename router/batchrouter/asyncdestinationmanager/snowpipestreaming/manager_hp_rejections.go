package snowpipestreaming

import (
	"cmp"
	"fmt"
	"math"
	"net/http"
	"slices"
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

// Imports map back to jobs by table and job ID range; jobs of rejected rows are aborted.
func (m *ManagerV2) GetUploadStats(input common.GetUploadStatsInput) common.GetUploadStatsResponse {
	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(input.FailedJobParameters), &infos); err != nil {
		return m.base.GetUploadStats(input) // reports the error
	}
	imports := newJobImports(infos)
	within := func(id int64, r *failedJobIds) bool { return r == nil || (id >= r.Start && id <= r.End) }
	meta := common.EventStatMeta{FailedReasons: make(map[int64]string), AbortedReasons: make(map[int64]string)}
	fail := func(id int64, reason string) {
		meta.FailedKeys = append(meta.FailedKeys, id)
		meta.FailedReasons[id] = reason
	}
	var landed, failed, aborted int // jobs of aborted imports; Poll counts the others
	for _, job := range input.ImportingList {
		id := job.JobID
		info := imports.of(jobTable(job), id)
		switch {
		case info == nil:
			fail(id, errNoImport)
		case info.Aborted && within(id, info.AbortedJobIds):
			meta.AbortedKeys = append(meta.AbortedKeys, id)
			meta.AbortedReasons[id] = info.Reason
			aborted++
		case info.Aborted && info.FailedJobIds != nil && within(id, info.FailedJobIds):
			fail(id, info.Reason)
			failed++
		case info.Aborted:
			meta.SucceededKeys = append(meta.SucceededKeys, id)
			landed++
		case info.Failed && within(id, info.FailedJobIds):
			fail(id, info.Reason)
		default:
			meta.SucceededKeys = append(meta.SucceededKeys, id)
		}
	}
	m.stats.jobsSucceeded.Count(landed)
	m.stats.jobsFailed.Count(failed)
	m.stats.jobsAborted.Count(aborted)
	m.stats.abortedOnRejection.Count(aborted)
	return common.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: meta}
}

const errNoImport = "the job belongs to none of the batch's imports"

// A table has one import per lane, each a contiguous job ID range up to its Offset: a job belongs to the one with the
// lowest offset at or above its ID.
type jobImports map[string][]*importInfo // by table, in offset order

func newJobImports(infos []*importInfo) jobImports {
	byTable := make(jobImports)
	for _, info := range infos {
		byTable[info.Table] = append(byTable[info.Table], info)
	}
	for _, imports := range byTable {
		slices.SortStableFunc(imports, func(a, b *importInfo) int { return cmp.Compare(offsetOf(a), offsetOf(b)) })
	}
	return byTable
}

// offsetOf returns the import's offset as a job ID, MaxInt64 if it can't be parsed: such an import is its table's last.
func offsetOf(info *importInfo) int64 {
	offset, err := strconv.ParseInt(info.Offset, 10, 64)
	if err != nil {
		return math.MaxInt64
	}
	return offset
}

// of returns the import of the job of the given table and job ID, nil if none.
func (j jobImports) of(table string, jobID int64) *importInfo {
	for _, info := range j[table] {
		if jobID <= offsetOf(info) {
			return info
		}
	}
	return nil
}
