package snowpipestreaming

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"
)

func TestManagerV2StepStats(t *testing.T) {
	api, wh := newFakeHP(), newFakeWarehouse()
	statsStore, err := memstats.New()
	require.NoError(t, err)
	m := newTestManagerV2(t, api, wh, statsStore, nil)

	timed := func(name string, extra stats.Tags) {
		t.Helper()
		measurement := statsStore.Get(name, hpTestTags(extra))
		require.NotNil(t, measurement, "%s %v not recorded", name, extra)
		require.NotEmpty(t, measurement.Durations(), "%s %v not recorded", name, extra)
	}
	observed := func(name string) []float64 {
		t.Helper()
		measurement := statsStore.Get(name, hpTestTags(nil))
		require.NotNil(t, measurement, "%s not recorded", name)
		return measurement.Values()
	}

	file, jobIDs := writeBatch(t, track(1001), track(1002), track(1003))
	out := upload(m, file, jobIDs)
	require.Empty(t, out.FailedJobIDs)
	importID, _ := importIDOf(t, out)

	for _, step := range []string{"read_events", "group_tables", "read_namespace", "prepare_tables", "send_discards", "send_rows", "total"} {
		timed("snowpipe_streaming_upload_step_duration", stats.Tags{"step": step})
	}
	for _, step := range []string{"ensure_schema", "prepare_events", "channel", "marshal", "chunk", "append"} {
		timed("snowpipe_streaming_table_step_duration", stats.Tags{"step": step})
	}
	timed("snowpipe_streaming_upload_slowest_table_duration", nil)
	require.Equal(t, []float64{1}, observed("snowpipe_streaming_upload_tables"))
	require.Equal(t, []float64{1}, observed("snowpipe_streaming_table_chunks"))
	require.Equal(t, []float64{3}, observed("snowpipe_streaming_upload_slowest_table_rows"))

	require.True(t, poll(m, importID).InProgress)
	require.Empty(t, statsStore.Get("snowpipe_streaming_commit_latency", hpTestTags(nil)).Durations(), "nothing committed yet")

	api.commit()
	res := poll(m, importID)
	require.True(t, res.Complete)
	require.False(t, res.HasFailed)

	for _, step := range []string{"fetch_statuses", "resolve", "recover_failed", "total"} {
		timed("snowpipe_streaming_poll_step_duration", stats.Tags{"step": step})
	}
	timed("snowpipe_streaming_commit_latency", nil)
	require.Len(t, statsStore.Get("snowpipe_streaming_commit_latency", hpTestTags(nil)).Durations(), 1, "timed once, when the import commits")
	require.Equal(t, []float64{1, 1}, observed("snowpipe_streaming_poll_imports"), "each poll checks the one pending import")
}
