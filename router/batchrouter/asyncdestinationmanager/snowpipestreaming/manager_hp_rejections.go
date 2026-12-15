package snowpipestreaming

import (
	"fmt"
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

func (m *ManagerV2) abortIfRejected(log logger.Logger, ch *hpChannel, info *importInfo) bool {
	if !m.rejectedWithin(ch, info) {
		return false
	}
	// Identifiers only: the reason ends up in jobs' errors.
	reason := fmt.Sprintf("Snowflake rejected %d rows of the import into table %s on channel %s, the last one at or below offset %s",
		ch.rejectedRows, info.Table, ch.ref.Channel, ch.lastRejectedOffset)
	log.Warnn("Aborting an import with rows Snowflake rejected", logger.NewIntField("rejectedRows", ch.rejectedRows))
	m.stats.abortedOnRejection.Count(info.Count)
	m.markAborted(info, reason)
	return true
}

// The discards import is never aborted: no job belongs to it.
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
	return upper <= last // a bound above the import's last offset is a later append's rejection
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
	var abortedJobs, otherJobs []*jobsdb.JobT
	for _, job := range input.ImportingList {
		if _, ok := aborted[jobTable(job)]; ok {
			abortedJobs = append(abortedJobs, job)
		} else {
			otherJobs = append(otherJobs, job)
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
	res.Metadata.AbortedReasons = make(map[int64]string, len(abortedJobs))
	for _, job := range abortedJobs {
		res.Metadata.AbortedKeys = append(res.Metadata.AbortedKeys, job.JobID)
		res.Metadata.AbortedReasons[job.JobID] = aborted[jobTable(job)].Reason
	}
	return res
}

// jobTable falls back to the payload for jobs uploaded before the importing parameters held the table.
func jobTable(job *jobsdb.JobT) string {
	if table := gjson.GetBytes(job.LastJobStatus.Parameters, "metadata.table"); table.Exists() {
		return table.String()
	}
	return gjson.GetBytes(job.EventPayload, "metadata.table").String()
}
