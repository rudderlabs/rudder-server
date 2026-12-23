package common

import (
	"context"
	stdjson "encoding/json"
	"net/http"
	"time"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
)

type AsyncUploadAndTransformManager interface {
	Upload(ctx context.Context, input *AsyncUploadInput) AsyncUploadOutput
	Transform(job *jobsdb.JobT) (string, error)
}

type AsyncDestinationManager interface {
	AsyncUploadAndTransformManager
	Poll(ctx context.Context, pollInput AsyncPoll) PollStatusResponse
	GetUploadStats(UploadStatsInput GetUploadStatsInput) GetUploadStatsResponse
}

type SimpleAsyncDestinationManager struct {
	UploaderAndTransformer AsyncUploadAndTransformManager
}

func (m SimpleAsyncDestinationManager) Upload(ctx context.Context, input *AsyncUploadInput) AsyncUploadOutput {
	return m.UploaderAndTransformer.Upload(ctx, input)
}

func (m SimpleAsyncDestinationManager) Poll(_ context.Context, _ AsyncPoll) PollStatusResponse {
	return PollStatusResponse{
		StatusCode: http.StatusOK,
		Complete:   true,
	}
}

func (m SimpleAsyncDestinationManager) GetUploadStats(GetUploadStatsInput) GetUploadStatsResponse {
	return GetUploadStatsResponse{
		StatusCode: http.StatusOK,
	}
}

func (m SimpleAsyncDestinationManager) Transform(job *jobsdb.JobT) (string, error) {
	return m.UploaderAndTransformer.Transform(job)
}

type PollStatusResponse struct {
	Complete             bool
	InProgress           bool
	StatusCode           int
	HasFailed            bool
	HasWarning           bool
	FailedJobParameters  string
	WarningJobParameters string
	Error                string `json:"error"`
}

type AsyncUploadOutput struct {
	ImportingJobIDs        []int64
	ImportingParameters    stdjson.RawMessage
	FailedJobIDs           []int64
	SucceededJobIDs        []int64
	SuccessResponse        string
	FailedReason           string
	AbortJobIDs            []int64
	AbortReason            string
	ImportingCount         int
	FailedCount            int
	AbortCount             int
	DestinationID          string
	JobImportingParameters map[int64]stdjson.RawMessage
}

type AsyncPoll struct {
	ImportId    string `json:"importId"`
	ImportCount int    `json:"importCount"`
}

type AsyncJob struct {
	Message  map[string]any `json:"message"`
	Metadata map[string]any `json:"metadata"`
}

type AsyncUploadT struct {
	Config   map[string]any `json:"config"`
	Input    []AsyncJob     `json:"input"`
	DestType string         `json:"destType"`
}

type MetaDataT struct {
	CSVHeaders string `json:"csvHeader"`
}
type ImportParameters struct {
	ImportId    any `json:"importId"`
	ImportCount int `json:"importCount"`
}

// AsyncUploadInput is the input of one upload: one batch file of one destination. The batch router's async worker builds
// it and passes it to AsyncDestinationManager.Upload.
type AsyncUploadInput struct {
	// ImportingJobIDs are the IDs of the jobs in the file, in the order of its lines.
	ImportingJobIDs []int64
	// Size is the size of the file in bytes.
	Size int
	// CreatedAt is when the batch took its first job.
	CreatedAt time.Time
	// FileName is the path of the local file. It holds one line per job: the line that the manager's Transform returned
	// for the job, followed by a newline.
	FileName string
	// Destination is the destination's config at the time of the upload.
	Destination *backendconfig.DestinationT
	// PartFileNumber counts the worker's consecutive uploads for SourceJobRunID, starting at 1. The worker keeps the count
	// in memory and starts again at 1 when SourceJobRunID changes. The SFTP manager uses it to name the remote files of a
	// source job run.
	PartFileNumber int
	// SourceJobRunID is the source_job_run_id parameter of the batch's first job, empty when it has none.
	SourceJobRunID string
}

type GetUploadStatsInput struct {
	FailedJobParameters  string
	Parameters           stdjson.RawMessage
	ImportingList        []*jobsdb.JobT
	WarningJobParameters string
}

type EventStatMeta struct {
	FailedKeys     []int64
	AbortedKeys    []int64
	WarningKeys    []int64
	SucceededKeys  []int64
	FailedReasons  map[int64]string
	AbortedReasons map[int64]string
	WarningReasons map[int64]string
}

type GetUploadStatsResponse struct {
	StatusCode int           `json:"statusCode"`
	Metadata   EventStatMeta `json:"metadata"`
	Error      string        `json:"error"`
}

func GetMarshalledData(payload string, jobID int64) (string, error) {
	var asyncJob AsyncJob
	err := jsonrs.Unmarshal([]byte(payload), &asyncJob.Message)
	if err != nil {
		return "", err
	}
	asyncJob.Metadata = make(map[string]any)
	asyncJob.Metadata["job_id"] = jobID
	responsePayload, err := jsonrs.Marshal(asyncJob)
	if err != nil {
		return "", err
	}
	return string(responsePayload), nil
}

func GetBatchRouterConfigInt64(key, destType string, defaultValue int64) int64 {
	destOverrideFound := config.IsSet("BatchRouter." + destType + "." + key)
	if destOverrideFound {
		return config.GetInt64Var(defaultValue, 1, "BatchRouter."+destType+"."+key)
	}
	return config.GetInt64Var(defaultValue, 1, "BatchRouter."+key)
}

func GetBatchRouterConfigStringMap(key, destType string, defaultValue []string) []string {
	destOverrideFound := config.IsSet("BatchRouter." + destType + "." + key)
	if destOverrideFound {
		return config.GetStringSliceVar(defaultValue, "BatchRouter."+destType+"."+key)
	}
	return config.GetStringSliceVar(defaultValue, "BatchRouter."+key)
}
