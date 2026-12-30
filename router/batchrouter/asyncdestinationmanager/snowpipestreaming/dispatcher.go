package snowpipestreaming

import (
	"context"
	"fmt"
	"net/http"

	"github.com/tidwall/gjson"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
)

type asyncManager = common.AsyncDestinationManager

// Transform and Upload follow the HP flag, and both managers read the same lines; Poll follows the import's version,
// so an import finishes where it started.
type Dispatcher struct {
	v1     asyncManager
	v2     asyncManager
	useHP  config.ValueLoader[bool]
	logger logger.Logger
}

func NewManager(conf *config.Config, log logger.Logger, statsFactory stats.Stats, destination *backendconfig.DestinationT) common.AsyncDestinationManager {
	v1 := New(conf, log, statsFactory, destination)
	return &Dispatcher{
		v1: v1,
		v2: NewV2(conf, statsFactory, destination, v1),
		useHP: conf.GetReloadableBoolVar(false,
			"SnowpipeStreaming."+destination.ID+".highPerformance.enabled",
			"SnowpipeStreaming."+destination.WorkspaceID+".highPerformance.enabled",
			"SnowpipeStreaming.highPerformance.enabled",
		),
		logger: v1.logger,
	}
}

// Both paths read the classic line, so a batch staged before the flag flips is sent either way.
func (d *Dispatcher) Transform(job *jobsdb.JobT) (string, error) {
	return d.pick(d.useHP.Load()).Transform(job)
}

func (d *Dispatcher) Upload(ctx context.Context, asyncDest *common.AsyncUploadInput) common.AsyncUploadOutput {
	return d.pick(d.useHP.Load()).Upload(ctx, asyncDest)
}

func (d *Dispatcher) Poll(ctx context.Context, pollInput common.AsyncPoll) common.PollStatusResponse {
	version, err := importVersion(pollInput.ImportId)
	if err != nil {
		d.logger.Errorn("Refusing to poll imports of mixed versions", obskit.Error(err))
		return common.PollStatusResponse{StatusCode: http.StatusBadRequest, Complete: true, HasFailed: true, Error: err.Error()}
	}
	return d.pick(version == versionHP).Poll(ctx, pollInput)
}

func (d *Dispatcher) GetUploadStats(input common.GetUploadStatsInput) common.GetUploadStatsResponse {
	version, err := importVersion(input.FailedJobParameters)
	if err != nil {
		return common.GetUploadStatsResponse{StatusCode: http.StatusBadRequest, Error: err.Error()}
	}
	return d.pick(version == versionHP).GetUploadStats(input)
}

func (d *Dispatcher) pick(hp bool) asyncManager {
	if hp {
		return d.v2
	}
	return d.v1
}

// Mixed versions are corrupt state; unparsable input goes to the classic manager to report.
func importVersion(importInfos string) (int, error) {
	if !gjson.Valid(importInfos) {
		return 0, nil
	}
	infos := gjson.Parse(importInfos).Array()
	if len(infos) == 0 {
		return 0, nil
	}
	version := infos[0].Get("version").Int()
	for _, info := range infos[1:] {
		if v := info.Get("version").Int(); v != version {
			return 0, fmt.Errorf("imports of mixed versions: %d and %d", version, v)
		}
	}
	return int(version), nil
}
