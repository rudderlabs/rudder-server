package snowpipestreaming

import (
	"strconv"
	"time"

	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
)

type hpStats struct {
	factory stats.Stats
	tags    stats.Tags

	jobsImporting              stats.Counter
	jobsSucceeded              stats.Counter
	jobsFailed                 stats.Counter
	jobsAborted                stats.Counter
	discards                   stats.Counter
	pollingInProgress          stats.Counter
	duplicateEventsInBatch     stats.Counter
	duplicateEventsDueToOffset stats.Counter
	requestBodySize            stats.Histogram
	uncompressedBytes          stats.Counter
	rowErrors                  stats.Counter // the only signal that Snowflake rejected rows
	rejectedAfterRestart       stats.Counter // rejections a restarted poll can't attribute: those jobs succeed
	abortedOnRejection         stats.Counter

	uploadTables  stats.Histogram
	tableLanes    stats.Histogram // lanes per table per upload
	pollImports   stats.Histogram
	commitLatency stats.Timer // from an import's last append to the poll that found it committed
}

func newHPStats(factory stats.Stats, destination *backendconfig.DestinationT) hpStats {
	s := hpStats{
		factory: factory,
		tags: stats.Tags{
			"module":        "batch_router",
			"workspaceId":   destination.WorkspaceID,
			"destType":      destination.DestinationDefinition.Name,
			"destinationId": destination.ID,
			"version":       strconv.Itoa(versionHP),
		},
	}
	jobs := func(status string) stats.Counter {
		return factory.NewTaggedStat("snowpipe_streaming_jobs", stats.CountType, s.with(stats.Tags{"status": status}))
	}
	s.jobsImporting = jobs("importing")
	s.jobsSucceeded = jobs("succeeded")
	s.jobsFailed = jobs("failed")
	s.jobsAborted = jobs("aborted")
	s.discards = factory.NewTaggedStat("snowpipe_streaming_discards", stats.CountType, s.tags)
	s.pollingInProgress = factory.NewTaggedStat("snowpipe_streaming_polling_in_progress", stats.CountType, s.tags)
	s.duplicateEventsInBatch = factory.NewTaggedStat("snowpipe_streaming_duplicate_events", stats.CountType, s.with(stats.Tags{"reason": "batch"}))
	s.duplicateEventsDueToOffset = factory.NewTaggedStat("snowpipe_streaming_duplicate_events", stats.CountType, s.with(stats.Tags{"reason": "offset"}))
	s.requestBodySize = factory.NewTaggedStat("snowpipe_streaming_request_body_size", stats.HistogramType, s.with(stats.Tags{"api": "append_rows"}))
	s.uncompressedBytes = factory.NewTaggedStat("snowpipe_streaming_uncompressed_bytes", stats.CountType, s.tags)
	s.rowErrors = factory.NewTaggedStat("snowpipe_streaming_row_errors", stats.CountType, s.tags)
	s.rejectedAfterRestart = factory.NewTaggedStat("snowpipe_streaming_rejected_after_restart", stats.CountType, s.tags)
	s.abortedOnRejection = factory.NewTaggedStat("snowpipe_streaming_aborted_on_rejection", stats.CountType, s.tags)
	s.uploadTables = factory.NewTaggedStat("snowpipe_streaming_upload_tables", stats.HistogramType, s.tags)
	s.tableLanes = factory.NewTaggedStat("snowpipe_streaming_table_lanes", stats.HistogramType, s.tags)
	s.pollImports = factory.NewTaggedStat("snowpipe_streaming_poll_imports", stats.HistogramType, s.tags)
	s.commitLatency = factory.NewTaggedStat("snowpipe_streaming_commit_latency", stats.TimerType, s.tags)
	return s
}

func (s *hpStats) with(extra stats.Tags) stats.Tags {
	return lo.Assign(s.tags, extra)
}

func (s *hpStats) schemaCacheRefresh(trigger string) stats.Counter {
	return s.byTagValue("snowpipe_streaming_schema_cache_refresh", stats.CountType, "trigger", trigger)
}

func (s *hpStats) nullOffsetRecovery(branch string) stats.Counter {
	return s.byTagValue("snowpipe_streaming_null_offset_recovery", stats.CountType, "branch", branch)
}

// Counts failed calls too: per-table failures are logged at debug level only.
func (s *hpStats) apiTimer(api string, err *error) func() {
	start := time.Now()
	return func() {
		s.byTagValue("snowpipe_streaming_api_response_time", stats.TimerType, "api", api).Since(start)
		if *err != nil {
			s.byTagValue("snowpipe_streaming_api_errors", stats.CountType, "api", api).Increment()
		}
	}
}

func (s *hpStats) uploadStep(step string) stats.Timer {
	return s.byTagValue("snowpipe_streaming_upload_step_duration", stats.TimerType, "step", step)
}

// tableStep is summed over the table's chunks.
func (s *hpStats) tableStep(step string) stats.Timer {
	return s.byTagValue("snowpipe_streaming_table_step_duration", stats.TimerType, "step", step)
}

func (s *hpStats) pendingCommitWait(outcome string) stats.Timer {
	return s.byTagValue("snowpipe_streaming_pending_commit_wait", stats.TimerType, "outcome", outcome)
}

func (s *hpStats) pollStep(step string) stats.Timer {
	return s.byTagValue("snowpipe_streaming_poll_step_duration", stats.TimerType, "step", step)
}

// stepTimer times consecutive steps: each done records the time since the previous one.
type stepTimer struct {
	timer func(step string) stats.Timer
	last  time.Time
}

func newStepTimer(timer func(step string) stats.Timer) *stepTimer {
	return &stepTimer{timer: timer, last: time.Now()}
}

func (t *stepTimer) done(step string) {
	now := time.Now()
	t.timer(step).SendTiming(now.Sub(t.last))
	t.last = now
}

func (s *hpStats) byTagValue(name, statType, tag, value string) stats.Measurement {
	return s.factory.NewTaggedStat(name, statType, s.with(stats.Tags{tag: value}))
}
