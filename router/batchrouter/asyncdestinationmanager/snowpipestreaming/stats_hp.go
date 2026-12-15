package snowpipestreaming

import (
	"strconv"
	"sync"
	"time"

	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
)

// hpStats are the metrics of [ManagerV2]. Metrics shared with the classic path carry a version tag.
type hpStats struct {
	factory stats.Stats
	tags    stats.Tags
	// byTag holds the metrics that vary by one tag (steps, APIs, triggers), created on first use.
	byTag *statCache

	jobs struct {
		importing stats.Counter
		succeeded stats.Counter
		failed    stats.Counter
		aborted   stats.Counter
	}
	discards                   stats.Counter
	pollingInProgress          stats.Counter
	duplicateEventsInBatch     stats.Counter
	duplicateEventsDueToOffset stats.Counter
	requestBodySize            stats.Histogram
	// rowErrors counts rows Snowflake skipped: the only signal that it rejected rows.
	rowErrors stats.Counter
	// abortedOnRejection counts jobs aborted because Snowflake rejected rows of their import.
	abortedOnRejection stats.Counter
	// schemaCacheMissOnSend must stay at zero: non-zero means a batch had columns the table still lacked.
	schemaCacheMissOnSend stats.Counter

	// uploadTables is the number of tables in each upload.
	uploadTables stats.Histogram
	// tableChunks is the number of appends each lane of a table needed in an upload: they go one after another on the
	// lane's channel.
	tableChunks stats.Histogram
	// tableLanes is the number of lanes, each on its own channel, each table's rows were split across in an upload.
	tableLanes stats.Histogram
	// slowestTable is the time the slowest lane of a table took in each upload to marshal, chunk and append its rows,
	// with its row count: lanes are sent in parallel, so it bounds the send_rows step from below.
	slowestTable     stats.Timer
	slowestTableRows stats.Histogram
	// pollImports is the number of imports each poll still had to check.
	pollImports stats.Histogram
	// commitLatency is the time from an import's last append to the poll that found it committed.
	commitLatency stats.Timer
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
		byTag: &statCache{byKey: make(map[statKey]stats.Measurement)},
	}
	jobs := func(status string) stats.Counter {
		return factory.NewTaggedStat("snowpipe_streaming_jobs", stats.CountType, s.with(stats.Tags{"status": status}))
	}
	s.jobs.importing = jobs("importing")
	s.jobs.succeeded = jobs("succeeded")
	s.jobs.failed = jobs("failed")
	s.jobs.aborted = jobs("aborted")
	s.discards = factory.NewTaggedStat("snowpipe_streaming_discards", stats.CountType, s.tags)
	s.pollingInProgress = factory.NewTaggedStat("snowpipe_streaming_polling_in_progress", stats.CountType, s.tags)
	s.duplicateEventsInBatch = factory.NewTaggedStat("snowpipe_streaming_duplicate_events", stats.CountType, s.with(stats.Tags{"reason": "batch"}))
	s.duplicateEventsDueToOffset = factory.NewTaggedStat("snowpipe_streaming_duplicate_events", stats.CountType, s.with(stats.Tags{"reason": "offset"}))
	s.requestBodySize = factory.NewTaggedStat("snowpipe_streaming_request_body_size", stats.HistogramType, s.with(stats.Tags{"api": "append_rows"}))
	s.rowErrors = factory.NewTaggedStat("snowpipe_streaming_row_errors", stats.CountType, s.tags)
	s.abortedOnRejection = factory.NewTaggedStat("snowpipe_streaming_aborted_on_rejection", stats.CountType, s.tags)
	s.schemaCacheMissOnSend = factory.NewTaggedStat("snowpipe_streaming_schema_cache_miss_on_send", stats.CountType, s.tags)
	s.uploadTables = factory.NewTaggedStat("snowpipe_streaming_upload_tables", stats.HistogramType, s.tags)
	s.tableChunks = factory.NewTaggedStat("snowpipe_streaming_table_chunks", stats.HistogramType, s.tags)
	s.tableLanes = factory.NewTaggedStat("snowpipe_streaming_table_lanes", stats.HistogramType, s.tags)
	s.slowestTable = factory.NewTaggedStat("snowpipe_streaming_upload_slowest_table_duration", stats.TimerType, s.tags)
	s.slowestTableRows = factory.NewTaggedStat("snowpipe_streaming_upload_slowest_table_rows", stats.HistogramType, s.tags)
	s.pollImports = factory.NewTaggedStat("snowpipe_streaming_poll_imports", stats.HistogramType, s.tags)
	s.commitLatency = factory.NewTaggedStat("snowpipe_streaming_commit_latency", stats.TimerType, s.tags)
	return s
}

func (s *hpStats) with(extra stats.Tags) stats.Tags {
	return lo.Assign(s.tags, extra)
}

// statKey identifies a metric of [statCache]: its name, which implies its type and its extra tag, and the tag's value.
type statKey struct {
	name, value string
}

// statCache keeps the metrics that vary by one tag. Creating a metric copies and canonicalises its tags, which an
// upload would otherwise do thousands of times: per table, per step and per append. Every tag value is a constant of
// this package, so the cache is bounded. It is safe for concurrent use: tables are sent in parallel.
type statCache struct {
	mu    sync.RWMutex
	byKey map[statKey]stats.Measurement
}

// byTagValue returns the metric name of type statType tagged tag=value, creating it on first use.
func (s *hpStats) byTagValue(name, statType, tag, value string) stats.Measurement {
	key := statKey{name: name, value: value}
	s.byTag.mu.RLock()
	m, ok := s.byTag.byKey[key]
	s.byTag.mu.RUnlock()
	if ok {
		return m
	}
	s.byTag.mu.Lock()
	defer s.byTag.mu.Unlock()
	if m, ok := s.byTag.byKey[key]; ok {
		return m
	}
	m = s.factory.NewTaggedStat(name, statType, s.with(stats.Tags{tag: value}))
	s.byTag.byKey[key] = m
	return m
}

// schemaCacheRefresh counts schema reads, by what triggered them: a namespace read (SHOW COLUMNS IN SCHEMA,
// INFORMATION_SCHEMA.COLUMNS once SHOW reached its row limit, SHOW COLUMNS IN TABLE per table if that failed too, or a
// failure), and per table a cold cache, an expired entry or an unknown column.
func (s *hpStats) schemaCacheRefresh(trigger string) stats.Counter {
	return s.byTagValue("snowpipe_streaming_schema_cache_refresh", stats.CountType, "trigger", trigger)
}

// nullOffsetRecovery counts failed imports by branch: an empty committed offset, rows lost, or a missing channel.
func (s *hpStats) nullOffsetRecovery(branch string) stats.Counter {
	return s.byTagValue("snowpipe_streaming_null_offset_recovery", stats.CountType, "branch", branch)
}

// apiTimer times a REST call. Use as defer s.apiTimer("name")().
func (s *hpStats) apiTimer(api string) func() {
	return s.byTagValue("snowpipe_streaming_api_response_time", stats.TimerType, "api", api).RecordDuration()
}

// uploadStep times a step of Upload: read_events, group_tables, read_namespace, prepare_tables, send_discards,
// send_rows, and total.
func (s *hpStats) uploadStep(step string) stats.Timer {
	return s.byTagValue("snowpipe_streaming_upload_step_duration", stats.TimerType, "step", step)
}

// tableStep times a step of one table's upload, summed over the table's chunks: ensure_schema, prepare_events and
// channel while preparing, then marshal, chunk (encoding and compressing) and append (all of its appends, in order).
func (s *hpStats) tableStep(step string) stats.Timer {
	return s.byTagValue("snowpipe_streaming_table_step_duration", stats.TimerType, "step", step)
}

// pendingCommitWait times the wait for a channel's pending commits before it is reopened, by outcome: committed,
// timeout, channel_gone, unhealthy, status_error or cancelled.
func (s *hpStats) pendingCommitWait(outcome string) stats.Timer {
	return s.byTagValue("snowpipe_streaming_pending_commit_wait", stats.TimerType, "outcome", outcome)
}

// pollStep times a step of Poll: fetch_statuses, resolve, recover_failed, and total.
func (s *hpStats) pollStep(step string) stats.Timer {
	return s.byTagValue("snowpipe_streaming_poll_step_duration", stats.TimerType, "step", step)
}

// stepTimer times consecutive steps: each call to done records the time since the previous step ended.
type stepTimer struct {
	timer func(step string) stats.Timer
	last  time.Time
}

func newStepTimer(timer func(step string) stats.Timer) *stepTimer {
	return &stepTimer{timer: timer, last: time.Now()}
}

// done records the step's duration and starts the next one.
func (t *stepTimer) done(step string) {
	now := time.Now()
	t.timer(step).SendTiming(now.Sub(t.last))
	t.last = now
}
