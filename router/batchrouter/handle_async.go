package batchrouter

import (
	"bytes"
	"context"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/jobsdb"
	common "github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/types"
	routerutils "github.com/rudderlabs/rudder-server/router/utils"
	"github.com/rudderlabs/rudder-server/utils/misc"
	utilTypes "github.com/rudderlabs/rudder-server/utils/types"
)

func (brt *Handle) getImportingJobs(ctx context.Context, augmentQueryParams func(*jobsdb.GetQueryParams), limit int) (jobsdb.JobsResult, error) {
	var jobsResult jobsdb.JobsResult
	// we need to get all importing jobs based on limit, overcoming dsLimits (no payload size limit is applied here)
	var stop bool
	var moreToken any
	var iterations int
	maxIterations := brt.maxImportingQueryIterations.Load()

	for !stop {
		jobsLimit := limit - len(jobsResult.Jobs)
		queryParams := jobsdb.GetQueryParams{
			CustomValFilters: []string{brt.destType},
			JobsLimit:        jobsLimit,
		}
		augmentQueryParams(&queryParams)
		r, err := misc.QueryWithRetriesAndNotify(ctx, brt.jobdDBQueryRequestTimeout.Load(), brt.jobdDBMaxRetries.Load(), func(ctx context.Context) (*jobsdb.MoreJobsResult, error) {
			return brt.jobsDB.GetImporting(
				ctx,
				queryParams,
				moreToken,
			)
		}, brt.sendQueryRetryStats)
		if err != nil {
			return jobsdb.JobsResult{}, err
		}
		jobsResult.Jobs = append(jobsResult.Jobs, r.Jobs...)
		moreToken = r.More
		iterations++
		stop = len(jobsResult.Jobs) == limit || // stop when we have enough jobs
			(len(r.Jobs) == 0 && !r.DSLimitsReached) || // or we are confident there are no more jobs to fetch
			iterations == maxIterations // or we have reached max iterations
	}
	brt.asyncGetImportingIterations.Observe(float64(iterations))

	if iterations == maxIterations {
		// This is a safeguard against infinite loops and should never be hit under normal
		// circumstances. If we are here, the loop was cut short by the iteration cap and there
		// may still be importing jobs left unfetched.
		brt.logger.Warnn("GetImportingJobs reached the maximum iteration count, importing jobs may have been left unfetched",
			logger.NewIntField("iterations", int64(iterations)),
			logger.NewIntField("maxIterations", int64(maxIterations)),
			obskit.DestinationType(brt.destType),
		)
	}
	return jobsResult, nil
}

func (brt *Handle) updateJobStatuses(ctx context.Context, destinationID string, allJobs, completedJobs []*jobsdb.JobT, statusList []*jobsdb.JobStatusT) error {
	reportMetrics := brt.getReportMetrics(getReportMetricsParams{
		StatusList:    statusList,
		ParametersMap: brt.getParamertsFromJobs(allJobs),
		JobsList:      allJobs,
	})

	defer brt.asyncDestinationTimer("async_poll_status_update_time", destinationID).RecordDuration()()
	return misc.RetryWithNotify(ctx, brt.jobsDBCommandTimeout.Load(), brt.jobdDBMaxRetries.Load(), func(ctx context.Context) error {
		return brt.jobsDB.WithUpdateSafeTx(ctx, func(tx jobsdb.UpdateSafeTx) error {
			err := brt.jobsDB.UpdateJobStatusInTx(ctx, tx, statusList)
			if err != nil {
				return fmt.Errorf("updating %s job statuses: %w", brt.destType, err)
			}

			// rsources stats
			err = brt.updateRudderSourcesStats(ctx, tx, completedJobs, statusList)
			if err != nil {
				return err
			}

			if brt.reporting != nil && brt.reportingEnabled {
				if err = brt.reporting.Report(ctx, reportMetrics, tx.Tx()); err != nil {
					return fmt.Errorf("reporting metrics: %w", err)
				}
			}
			return nil
		})
	}, brt.sendRetryUpdateStats)
}

func (brt *Handle) asyncDestinationTimer(name, destinationID string) stats.Timer {
	return stats.Default.NewTaggedStat(name, stats.TimerType, brt.asyncDestinationTags(destinationID))
}

func (brt *Handle) asyncDestinationCounter(name, destinationID string) stats.Counter {
	return stats.Default.NewTaggedStat(name, stats.CountType, brt.asyncDestinationTags(destinationID))
}

func (brt *Handle) asyncDestinationTags(destinationID string) stats.Tags {
	return stats.Tags{
		"module":        "batch_router",
		"destType":      brt.destType,
		"destinationId": destinationID,
	}
}

func getPollInput(parameters stdjson.RawMessage) common.AsyncPoll {
	return common.AsyncPoll{
		ImportId:    gjson.GetBytes(parameters, importIDKey).String(),
		ImportCount: int(gjson.GetBytes(parameters, "importCount").Int()),
	}
}

func enhanceResponseWithFirstAttemptedAt(msg stdjson.RawMessage, resp []byte) []byte {
	return routerutils.EnhanceJsonWithTime(getFirstAttemptAtFromErrorResponse(msg), "firstAttemptedAt", resp)
}

func getFirstAttemptAtFromErrorResponse(msg stdjson.RawMessage) time.Time {
	res := time.Now()
	if firstAttemptedAtString := gjson.GetBytes(msg, "firstAttemptedAt").Str; firstAttemptedAtString != "" {
		if firstAttemptedAt, err := time.Parse(misc.RFC3339Milli, firstAttemptedAtString); err == nil {
			res = firstAttemptedAt
		}
	}
	return res
}

func (brt *Handle) prepareJobStatusList(importingList []*jobsdb.JobT, defaultStatus jobsdb.JobStatusT, sourceID, destinationID string) ([]*jobsdb.JobStatusT, []*jobsdb.JobT, map[int64]jobsdb.ConnectionID) {
	var abortedJobsList []*jobsdb.JobT
	var statusList []*jobsdb.JobStatusT
	if defaultStatus.ErrorResponse == nil {
		defaultStatus.ErrorResponse = routerutils.EmptyPayload
	}
	jobIdConnectionDetailsMap := make(map[int64]jobsdb.ConnectionID)
	for _, job := range importingList {
		resp := enhanceResponseWithFirstAttemptedAt(job.LastJobStatus.ErrorResponse, defaultStatus.ErrorResponse)
		status := jobsdb.JobStatusT{
			JobID:         job.JobID,
			JobState:      defaultStatus.JobState,
			AttemptNum:    job.LastJobStatus.AttemptNum,
			ExecTime:      time.Now(),
			RetryTime:     time.Now(),
			ErrorCode:     defaultStatus.ErrorCode,
			ErrorResponse: resp,
			Parameters:    routerutils.EmptyPayload,
			JobParameters: job.Parameters,
			WorkspaceId:   job.WorkspaceId,
			PartitionID:   job.PartitionID,
			CustomVal:     job.CustomVal,
		}
		jobIdConnectionDetailsMap[job.JobID] = jobsdb.ConnectionID{
			SourceID:      sourceID,
			DestinationID: destinationID,
		}

		if defaultStatus.JobState == jobsdb.Failed.State {
			if brt.retryLimitReached(&status) {
				status.JobState = jobsdb.Aborted.State
				status.ErrorCode = routerutils.DRAIN_ERROR_CODE
				abortedJobsList = append(abortedJobsList, job)
			}
		}
		statusList = append(statusList, &status)
	}
	return statusList, abortedJobsList, jobIdConnectionDetailsMap
}

func (brt *Handle) getParamertsFromJobs(jobs []*jobsdb.JobT) map[int64]stdjson.RawMessage {
	parametersMap := make(map[int64]stdjson.RawMessage)
	for _, job := range jobs {
		parametersMap[job.JobID] = job.Parameters
	}
	return parametersMap
}

type updateImportStatusesParams struct {
	manager          common.AsyncDestinationManager
	destinationID    string
	sourceID         string
	importParameters stdjson.RawMessage // importing parameters of the import, with its import ID unless it could not be found
	importingList    []*jobsdb.JobT     // all jobs of the import
	pollResp         common.PollStatusResponse
}

// updateImportStatuses writes the statuses of the jobs of a finished import, according to the poll response and, when
// some jobs failed, the outcome that the manager reports for each job.
func (brt *Handle) updateImportStatuses(ctx context.Context, params updateImportStatusesParams) ([]*jobsdb.JobStatusT, error) {
	var statusList []*jobsdb.JobStatusT
	jobIDConnectionDetailsMap := make(map[int64]jobsdb.ConnectionID)
	if params.pollResp.StatusCode == http.StatusOK && params.pollResp.Complete {
		if !params.pollResp.HasFailed && !params.pollResp.HasWarning {
			statusList, _, jobIDConnectionDetailsMap = brt.prepareJobStatusList(params.importingList, jobsdb.JobStatusT{JobState: jobsdb.Succeeded.State}, params.sourceID, params.destinationID)
			if err := brt.updateJobStatuses(ctx, params.destinationID, params.importingList, params.importingList, statusList); err != nil {
				brt.logger.Errorn("[Batch Router] Failed to update job status", obskit.DestinationType(brt.destType), obskit.Error(err))
				return statusList, err
			}
			brt.asyncDestinationCounter("async_successful_job_count", params.destinationID).Count(len(statusList))
		} else {
			getUploadStatsInput := common.GetUploadStatsInput{
				FailedJobParameters:  params.pollResp.FailedJobParameters,
				WarningJobParameters: params.pollResp.WarningJobParameters,
				Parameters:           params.importParameters,
				ImportingList:        params.importingList,
			}
			startFailedJobsPollTime := time.Now()
			brt.logger.Debugn("[Batch Router] Fetching Failed Jobs Started", obskit.DestinationType(brt.destType))
			uploadStatsResp := params.manager.GetUploadStats(getUploadStatsInput)
			brt.asyncDestinationTimer("async_failed_job_poll_time", params.destinationID).Since(startFailedJobsPollTime)

			if uploadStatsResp.StatusCode != http.StatusOK {
				brt.logger.Errorn("[Batch Router] Failed to fetch failed jobs",
					obskit.DestinationType(brt.destType),
					logger.NewIntField("statusCode", int64(uploadStatsResp.StatusCode)),
					obskit.Error(errors.New(uploadStatsResp.Error)),
				)
				return statusList, fmt.Errorf("failed to fetch failed jobs error %v", uploadStatsResp.Error)
			}

			var completedJobsList []*jobsdb.JobT
			var abortedJobs []*jobsdb.JobT
			var failedJobs []*jobsdb.JobT
			successfulJobIDs := lo.Keyify(append(uploadStatsResp.Metadata.SucceededKeys, uploadStatsResp.Metadata.WarningKeys...))
			failedJobIDs := lo.Keyify(uploadStatsResp.Metadata.FailedKeys)
			abortedJobIDs := lo.Keyify(uploadStatsResp.Metadata.AbortedKeys)
			for _, job := range params.importingList {
				jobID := job.JobID
				jobIDConnectionDetailsMap[jobID] = jobsdb.ConnectionID{
					SourceID:      params.sourceID,
					DestinationID: params.destinationID,
				}
				if _, ok := successfulJobIDs[jobID]; ok {
					warningRespString := uploadStatsResp.Metadata.WarningReasons[jobID]
					warningResp, _ := jsonrs.Marshal(WarningResponse{Remarks: warningRespString})
					resp := enhanceResponseWithFirstAttemptedAt(job.LastJobStatus.ErrorResponse, warningResp)
					status := &jobsdb.JobStatusT{
						JobID:         jobID,
						JobState:      jobsdb.Succeeded.State,
						AttemptNum:    job.LastJobStatus.AttemptNum,
						ExecTime:      time.Now(),
						RetryTime:     time.Now(),
						ErrorCode:     "200",
						ErrorResponse: resp,
						Parameters:    routerutils.EmptyPayload,
						JobParameters: job.Parameters,
						WorkspaceId:   job.WorkspaceId,
						PartitionID:   job.PartitionID,
						CustomVal:     job.CustomVal,
					}
					completedJobsList = append(completedJobsList, job)
					statusList = append(statusList, status)
				} else if _, ok := failedJobIDs[jobID]; ok {
					errorRespString := uploadStatsResp.Metadata.FailedReasons[jobID]
					errorResp, _ := jsonrs.Marshal(ErrorResponse{Error: errorRespString})
					resp := enhanceResponseWithFirstAttemptedAt(job.LastJobStatus.ErrorResponse, errorResp)
					status := &jobsdb.JobStatusT{
						JobID:         jobID,
						JobState:      jobsdb.Failed.State,
						AttemptNum:    job.LastJobStatus.AttemptNum,
						ExecTime:      time.Now(),
						RetryTime:     time.Now(),
						ErrorCode:     "400",
						ErrorResponse: resp,
						Parameters:    routerutils.EmptyPayload,
						JobParameters: job.Parameters,
						WorkspaceId:   job.WorkspaceId,
						PartitionID:   job.PartitionID,
						CustomVal:     job.CustomVal,
					}
					job.Parameters = routerutils.EnhanceJSON(job.Parameters, "reason", errorRespString)
					failedJobs = append(failedJobs, job)
					completedJobsList = append(completedJobsList, job)
					statusList = append(statusList, status)
				} else if _, ok := abortedJobIDs[jobID]; ok {
					errorRespString := uploadStatsResp.Metadata.AbortedReasons[jobID]
					errorResp, _ := jsonrs.Marshal(ErrorResponse{Error: errorRespString})
					resp := enhanceResponseWithFirstAttemptedAt(job.LastJobStatus.ErrorResponse, errorResp)
					status := &jobsdb.JobStatusT{
						JobID:         jobID,
						JobState:      jobsdb.Aborted.State,
						AttemptNum:    job.LastJobStatus.AttemptNum,
						ExecTime:      time.Now(),
						RetryTime:     time.Now(),
						ErrorCode:     "400",
						ErrorResponse: resp,
						Parameters:    routerutils.EmptyPayload,
						JobParameters: job.Parameters,
						WorkspaceId:   job.WorkspaceId,
						PartitionID:   job.PartitionID,
						CustomVal:     job.CustomVal,
					}
					job.Parameters = routerutils.EnhanceJSON(job.Parameters, "reason", errorRespString)
					abortedJobs = append(abortedJobs, job)
					completedJobsList = append(completedJobsList, job)
					statusList = append(statusList, status)
				}
			}
			brt.asyncDestinationCounter("async_successful_job_count", params.destinationID).Count(len(statusList) - len(failedJobs) - len(abortedJobs))
			brt.asyncDestinationCounter("async_failed_job_count", params.destinationID).Count(len(failedJobs))
			brt.asyncDestinationCounter("async_aborted_job_count", params.destinationID).Count(len(abortedJobs))
			if err := brt.updateJobStatuses(ctx, params.destinationID, params.importingList, completedJobsList, statusList); err != nil {
				brt.logger.Errorn("[Batch Router] Failed to update job status", obskit.DestinationType(brt.destType), obskit.Error(err))
				return statusList, err
			}
		}
	} else if params.pollResp.StatusCode == http.StatusBadRequest {
		statusList, _, jobIDConnectionDetailsMap = brt.prepareJobStatusList(params.importingList, jobsdb.JobStatusT{JobState: jobsdb.Aborted.State, ErrorResponse: misc.UpdateJSONWithNewKeyVal(routerutils.EmptyPayload, "error", params.pollResp.Error)}, params.sourceID, params.destinationID)
		if err := brt.updateJobStatuses(ctx, params.destinationID, params.importingList, params.importingList, statusList); err != nil {
			brt.logger.Errorn("[Batch Router] Failed to update job status", obskit.DestinationType(brt.destType), obskit.Error(err))
			return statusList, err
		}
		brt.asyncDestinationCounter("async_aborted_job_count", params.destinationID).Count(len(statusList))
	} else {
		var abortedJobsList []*jobsdb.JobT
		statusList, abortedJobsList, jobIDConnectionDetailsMap = brt.prepareJobStatusList(params.importingList, jobsdb.JobStatusT{JobState: jobsdb.Failed.State, ErrorCode: strconv.Itoa(params.pollResp.StatusCode), ErrorResponse: misc.UpdateJSONWithNewKeyVal(routerutils.EmptyPayload, "error", params.pollResp.Error)}, params.sourceID, params.destinationID)
		if err := brt.updateJobStatuses(ctx, params.destinationID, params.importingList, abortedJobsList, statusList); err != nil {
			brt.logger.Errorn("[Batch Router] Failed to update job status", obskit.DestinationType(brt.destType), obskit.Error(err))
			return statusList, err
		}
		brt.asyncDestinationCounter("async_failed_job_count", params.destinationID).Count(len(statusList))
	}
	routerutils.UpdateProcessedEventsMetrics(stats.Default, module, brt.destType, statusList, jobIDConnectionDetailsMap)
	return statusList, nil
}

func (brt *Handle) createFakeJob(jobID int64, parameters stdjson.RawMessage) *jobsdb.JobT {
	return &jobsdb.JobT{
		JobID:      jobID,
		Parameters: parameters,
	}
}

func (brt *Handle) getReportMetrics(params getReportMetricsParams) []*utilTypes.PUReportedMetric {
	reportMetrics := make([]*utilTypes.PUReportedMetric, 0)
	connectionDetailsMap := make(map[string]*utilTypes.ConnectionDetails)
	statusDetailsMap := make(map[string]*utilTypes.StatusDetail)
	routerWorkspaceJobStatusCount := make(map[string]int)
	jobsMap := lo.SliceToMap(params.JobsList, func(j *jobsdb.JobT) (int64, *jobsdb.JobT) {
		return j.JobID, j
	})
	for _, status := range params.StatusList {
		var parameters routerutils.JobParameters
		err := jsonrs.Unmarshal(params.ParametersMap[status.JobID], &parameters)
		if err != nil {
			brt.logger.Errorn("Unmarshal of job parameters failed", logger.NewStringField("parameters", string(params.ParametersMap[status.JobID])))
		}
		workspaceID := status.WorkspaceId
		eventName := parameters.EventName
		eventType := parameters.EventType
		key := parameters.SourceID + ":" + parameters.DestinationID + ":" + parameters.SourceJobRunID + ":" + status.JobState + ":" + status.ErrorCode + ":" + eventName + ":" + eventType
		_, ok := connectionDetailsMap[key]
		if !ok {
			cd := &utilTypes.ConnectionDetails{
				SourceID:                parameters.SourceID,
				DestinationID:           parameters.DestinationID,
				SourceTaskRunID:         parameters.SourceTaskRunID,
				SourceJobID:             parameters.SourceJobID,
				SourceJobRunID:          parameters.SourceJobRunID,
				SourceDefinitionID:      parameters.SourceDefinitionID,
				DestinationDefinitionID: parameters.DestinationDefinitionID,
				SourceCategory:          parameters.SourceCategory,
			}
			connectionDetailsMap[key] = cd
		}
		sd, ok := statusDetailsMap[key]
		if !ok {
			errorCode, err := strconv.Atoi(status.ErrorCode)
			if err != nil {
				errorCode = 0
			}
			sampleEvent := routerutils.EmptyPayload
			if job, ok := jobsMap[status.JobID]; ok {
				sampleEvent = job.EventPayload
			}
			sd = &utilTypes.StatusDetail{
				Status:         status.JobState,
				StatusCode:     errorCode,
				SampleResponse: string(status.ErrorResponse),
				SampleEvent:    sampleEvent,
				EventName:      eventName,
				EventType:      eventType,
			}
			statusDetailsMap[key] = sd
		}

		switch status.JobState {
		case jobsdb.Failed.State:
			if status.ErrorCode != strconv.Itoa(types.RouterUnMarshalErrorCode) {
				if status.AttemptNum == 1 {
					sd.Count++
				}
			}
		case jobsdb.Succeeded.State:
			routerWorkspaceJobStatusCount[workspaceID]++
			sd.Count++
		case jobsdb.Aborted.State:
			sd.FailedMessages = append(sd.FailedMessages, &utilTypes.FailedMessage{MessageID: parameters.MessageID, ReceivedAt: parameters.ParseReceivedAtTime()})
			routerWorkspaceJobStatusCount[workspaceID]++
			sd.Count++
		}
	}

	utilTypes.AssertSameKeys(connectionDetailsMap, statusDetailsMap)
	for k, cd := range connectionDetailsMap {
		m := &utilTypes.PUReportedMetric{
			ConnectionDetails: *cd,
			PUDetails:         *utilTypes.CreatePUDetails(utilTypes.BATCH_ROUTER, true, false),
			StatusDetail:      statusDetailsMap[k],
		}
		if m.StatusDetail.Count != 0 {
			reportMetrics = append(reportMetrics, m)
		}
	}

	return reportMetrics
}

// setMultipleJobStatus writes the statuses of async jobs according to an upload output, and returns them
func (brt *Handle) setMultipleJobStatus(params setMultipleJobStatusParams) []*jobsdb.JobStatusT {
	workspaceID := brt.GetWorkspaceIDForDestID(params.AsyncOutput.DestinationID)
	var completedJobsList []*jobsdb.JobT
	var statusList []*jobsdb.JobStatusT
	jobIDConnectionDetailsMap := make(map[int64]jobsdb.ConnectionID)

	missingJobParameters := map[string][]int64{}
	getJobParameters := func(state string, jobID int64) stdjson.RawMessage {
		jobParameters, ok := params.JobParameters[jobID]
		if !ok {
			missingJobParameters[state] = append(missingJobParameters[state], jobID)
			// synthesize job parameters with the destination ID in case of missing job parameters
			jobParameters = []byte(`{"destination_id":"` + params.AsyncOutput.DestinationID + `"}`)
		}
		return jobParameters
	}
	var asyncImportIDRow *asyncImportID // stored with the statuses, in the transaction below
	if len(params.AsyncOutput.ImportingJobIDs) > 0 {
		importingParameters := params.AsyncOutput.ImportingParameters
		if brt.writeImportIDRefs.Load() {
			row, refParameters, err := newImportIDRef(params.AsyncOutput.DestinationID, importingParameters)
			if err != nil {
				brt.logger.Errorn("[Batch Router] Failed to replace import ID with a reference",
					obskit.DestinationType(brt.destType),
					obskit.DestinationID(params.AsyncOutput.DestinationID),
					obskit.Error(err),
				)
			} else {
				asyncImportIDRow, importingParameters = row, refParameters
			}
		}
		importingJobIDs := lo.Uniq(params.AsyncOutput.ImportingJobIDs)
		for _, jobId := range importingJobIDs {
			jobParameters := getJobParameters(jobsdb.Importing.State, jobId)
			jobIDConnectionDetailsMap[jobId] = jobsdb.ConnectionID{
				DestinationID: params.AsyncOutput.DestinationID,
				SourceID:      gjson.GetBytes(jobParameters, "source_id").String(),
			}
			// Persist any per-job metadata onto the stored status Parameters, so a
			// destination can read it back at poll time without loading the job
			// payload or relying on in-memory state. The metadata shape is
			// destination-specific.
			statusParameters := importingParameters
			if jobImportingParameters, ok := params.AsyncOutput.JobImportingParameters[jobId]; ok {
				// copy the shared ImportingParameters before mutating, so each job's
				// metadata does not leak into the others
				base := bytes.Clone(importingParameters)
				if merged, mergedErr := sjson.SetBytes(base, "metadata", jobImportingParameters); mergedErr != nil {
					brt.logger.Errorn("[Batch Router] Failed to persist per-job importing metadata on status params",
						obskit.DestinationType(brt.destType),
						logger.NewIntField("jobId", jobId),
						obskit.Error(mergedErr),
					)
				} else {
					statusParameters = merged
				}
			}
			status := jobsdb.JobStatusT{
				JobID:         jobId,
				JobState:      jobsdb.Importing.State,
				AttemptNum:    params.AttemptNums[jobId] + 1,
				ExecTime:      time.Now(),
				RetryTime:     time.Now(),
				ErrorCode:     "200",
				ErrorResponse: routerutils.EnhanceJsonWithTime(params.FirstAttemptedAts[jobId], "firstAttemptedAt", routerutils.EmptyPayload),
				Parameters:    statusParameters,
				JobParameters: jobParameters,
				WorkspaceId:   workspaceID,
				PartitionID:   params.PartitionIDs[jobId],
				CustomVal:     brt.destType,
			}
			statusList = append(statusList, &status)
		}
	}
	if len(params.AsyncOutput.SucceededJobIDs) > 0 {
		succeededJobIDs := lo.Uniq(params.AsyncOutput.SucceededJobIDs)
		for _, jobId := range succeededJobIDs {
			jobParameters := getJobParameters(jobsdb.Succeeded.State, jobId)
			jobIDConnectionDetailsMap[jobId] = jobsdb.ConnectionID{
				DestinationID: params.AsyncOutput.DestinationID,
				SourceID:      gjson.GetBytes(jobParameters, "source_id").String(),
			}
			status := jobsdb.JobStatusT{
				JobID:         jobId,
				JobState:      jobsdb.Succeeded.State,
				AttemptNum:    params.AttemptNums[jobId],
				ExecTime:      time.Now(),
				RetryTime:     time.Now(),
				ErrorCode:     "200",
				ErrorResponse: routerutils.EnhanceJsonWithTime(params.FirstAttemptedAts[jobId], "firstAttemptedAt", stdjson.RawMessage(params.AsyncOutput.SuccessResponse)),
				Parameters:    routerutils.EmptyPayload,
				JobParameters: jobParameters,
				WorkspaceId:   workspaceID,
				PartitionID:   params.PartitionIDs[jobId],
				CustomVal:     brt.destType,
			}
			statusList = append(statusList, &status)
			completedJobsList = append(completedJobsList, brt.createFakeJob(jobId, jobParameters))
		}
	}
	if len(params.AsyncOutput.FailedJobIDs) > 0 {
		failedJobIDs := lo.Uniq(params.AsyncOutput.FailedJobIDs)
		for _, jobId := range failedJobIDs {
			jobParameters := getJobParameters(jobsdb.Failed.State, jobId)
			jobIDConnectionDetailsMap[jobId] = jobsdb.ConnectionID{
				DestinationID: params.AsyncOutput.DestinationID,
				SourceID:      gjson.GetBytes(jobParameters, "source_id").String(),
			}
			resp := misc.UpdateJSONWithNewKeyVal(routerutils.EmptyPayload, "error", params.AsyncOutput.FailedReason)
			status := jobsdb.JobStatusT{
				JobID:         jobId,
				JobState:      jobsdb.Failed.State,
				AttemptNum:    params.AttemptNums[jobId],
				ExecTime:      time.Now(),
				RetryTime:     time.Now(),
				ErrorCode:     "500",
				ErrorResponse: routerutils.EnhanceJsonWithTime(params.FirstAttemptedAts[jobId], "firstAttemptedAt", resp),
				Parameters:    routerutils.EmptyPayload,
				JobParameters: jobParameters,
				WorkspaceId:   workspaceID,
				PartitionID:   params.PartitionIDs[jobId],
				CustomVal:     brt.destType,
			}
			if params.Attempted {
				status.AttemptNum = params.AttemptNums[jobId] + 1
			}

			if brt.retryLimitReached(&status) {
				status.JobState = jobsdb.Aborted.State
				status.ErrorCode = routerutils.DRAIN_ERROR_CODE
				completedJobsList = append(completedJobsList, brt.createFakeJob(jobId, jobParameters))
			}
			statusList = append(statusList, &status)
		}
	}
	if len(params.AsyncOutput.AbortJobIDs) > 0 {
		toAbortJobIDs := lo.Uniq(params.AsyncOutput.AbortJobIDs)
		if len(params.AsyncOutput.SucceededJobIDs) > 0 {
			if common := lo.Intersect(lo.Uniq(params.AsyncOutput.SucceededJobIDs), toAbortJobIDs); len(common) > 0 {
				// Debugging negative pending events count issue
				brt.logger.Errorn("Async Destination Bug: same async job IDs are present in both SucceededJobIDs and AbortJobIDs. Removing them from AbortJobIDs",
					obskit.DestinationType(brt.destType),
					logger.NewStringField("jobIDs", fmt.Sprintf("%+v", common)),
				)
				toAbortJobIDs, _ = lo.Difference(toAbortJobIDs, common)
			}
		}
		for _, jobId := range toAbortJobIDs {
			jobParameters := getJobParameters(jobsdb.Aborted.State, jobId)
			jobIDConnectionDetailsMap[jobId] = jobsdb.ConnectionID{
				DestinationID: params.AsyncOutput.DestinationID,
				SourceID:      gjson.GetBytes(jobParameters, "source_id").String(),
			}
			resp := misc.UpdateJSONWithNewKeyVal(routerutils.EmptyPayload, "error", params.AsyncOutput.AbortReason)
			status := jobsdb.JobStatusT{
				JobID:         jobId,
				JobState:      jobsdb.Aborted.State,
				AttemptNum:    params.AttemptNums[jobId],
				ExecTime:      time.Now(),
				RetryTime:     time.Now(),
				ErrorCode:     "400",
				ErrorResponse: routerutils.EnhanceJsonWithTime(params.FirstAttemptedAts[jobId], "firstAttemptedAt", stdjson.RawMessage(resp)),
				Parameters:    routerutils.EmptyPayload,
				JobParameters: jobParameters,
				WorkspaceId:   workspaceID,
				PartitionID:   params.PartitionIDs[jobId],
				CustomVal:     brt.destType,
			}
			statusList = append(statusList, &status)
			completedJobsList = append(completedJobsList, brt.createFakeJob(jobId, jobParameters))
		}
	}

	if len(missingJobParameters) > 0 {
		loggerFields := []logger.Field{
			obskit.DestinationType(brt.destType),
			obskit.DestinationID(params.AsyncOutput.DestinationID),
			logger.NewBoolField("attempted", params.Attempted),
			logger.NewStringField("availableJobIDs", fmt.Sprintf("%+v", lo.Keys(params.JobParameters))),
		}
		for state, jobIDs := range missingJobParameters {
			loggerFields = append(loggerFields, logger.NewStringField(state+"MissingJobIDs", fmt.Sprintf("%+v", jobIDs)))
		}
		brt.logger.Errorn("Async Destination Bug: missing job parameters for async jobs", loggerFields...)
	}

	if len(statusList) == 0 {
		return nil
	}

	reportMetrics := brt.getReportMetrics(getReportMetricsParams{
		StatusList:    statusList,
		ParametersMap: params.JobParameters,
		JobsList:      params.JobsList,
	})

	// Mark the status of the jobs
	err := misc.RetryWithNotify(context.Background(), brt.jobsDBCommandTimeout.Load(), brt.jobdDBMaxRetries.Load(), func(ctx context.Context) error {
		return brt.jobsDB.WithUpdateSafeTx(ctx, func(tx jobsdb.UpdateSafeTx) error {
			err := brt.jobsDB.UpdateJobStatusInTx(ctx, tx, statusList)
			if err != nil {
				brt.logger.Errorn("[Batch Router] Error occurred while updating jobs statuses. Panicking", obskit.DestinationType(brt.destType), obskit.Error(err))
				return err
			}
			if asyncImportIDRow != nil {
				if err := asyncImportIDRow.store(ctx, tx.SqlTx()); err != nil {
					return err
				}
			}
			// rsources stats
			err = brt.updateRudderSourcesStats(ctx, tx, completedJobsList, statusList)
			if err != nil {
				return err
			}

			if brt.reporting != nil && brt.reportingEnabled {
				if err = brt.reporting.Report(ctx, reportMetrics, tx.Tx()); err != nil {
					return fmt.Errorf("reporting metrics: %w", err)
				}
			}
			return nil
		})
	}, brt.sendRetryUpdateStats)
	if err != nil {
		panic(err)
	}
	routerutils.UpdateProcessedEventsMetrics(stats.Default, module, brt.destType, statusList, jobIDConnectionDetailsMap)
	if params.Attempted {
		var sourceID string
		if len(statusList) > 0 {
			sourceID = gjson.GetBytes(params.JobParameters[statusList[0].JobID], "source_id").String()
		}
		brt.recordAsyncDestinationDeliveryStatus(sourceID, params.AsyncOutput.DestinationID, statusList)
	}
	return statusList
}

func (brt *Handle) GetWorkspaceIDForDestID(destID string) string {
	var workspaceID string

	brt.configSubscriberMu.RLock()
	defer brt.configSubscriberMu.RUnlock()
	workspaceID = brt.destinationsMap[destID].Sources[0].WorkspaceID

	return workspaceID
}
