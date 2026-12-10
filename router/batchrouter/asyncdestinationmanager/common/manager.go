package common

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rudderlabs/rudder-server/jobsdb"
)

type InvalidManager struct {
	Error    error
	FailedAt time.Time
}

func (*InvalidManager) Transform(job *jobsdb.JobT) (string, error) {
	return "", errors.New("invalid job")
}

func (*InvalidManager) Upload(_ context.Context, input *AsyncUploadInput) AsyncUploadOutput {
	return AsyncUploadOutput{
		AbortJobIDs: input.ImportingJobIDs,
		// AbortReason:   `{"error":"BingAds could not be initialized. Please check account settings."}`,
		AbortReason:   `{"error":"` + fmt.Sprintf("%s could not be initialized. Please check account settings.", input.Destination.Name) + `"}`,
		DestinationID: input.Destination.ID,
		AbortCount:    len(input.ImportingJobIDs),
	}
}

func (*InvalidManager) Poll(_ context.Context, _ AsyncPoll) PollStatusResponse {
	return PollStatusResponse{
		StatusCode: 400,
	}
}

func (*InvalidManager) GetUploadStats(_ GetUploadStatsInput) GetUploadStatsResponse {
	return GetUploadStatsResponse{
		StatusCode: 400,
	}
}
