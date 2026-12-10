package snowpipestreaming

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
)

var statsTestDestination = &backendconfig.DestinationT{
	ID:                    "dest-1",
	WorkspaceID:           "ws-1",
	DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "SNOWPIPE_STREAMING"},
}

// recordUploadStats records the stats of an upload of tables tables of chunks appends each, as Upload does.
func recordUploadStats(s *hpStats, tables, chunks int) {
	for range tables {
		for _, step := range []string{"ensure_schema", "prepare_events", "channel", "marshal", "chunk", "append"} {
			s.tableStep(step).SendTiming(time.Millisecond)
		}
		for range chunks {
			s.apiTimer("append_rows")()
		}
	}
	for _, step := range []string{"read_events", "group_tables", "read_namespace", "prepare_tables", "send_discards", "send_rows", "total"} {
		s.uploadStep(step).SendTiming(time.Millisecond)
	}
}

func TestHPStats_byTagValue(t *testing.T) {
	store, err := memstats.New()
	require.NoError(t, err)
	s := newHPStats(store, statsTestDestination)
	tags := func(tag, value string) stats.Tags {
		return stats.Tags{
			"module":        "batch_router",
			"workspaceId":   "ws-1",
			"destType":      "SNOWPIPE_STREAMING",
			"destinationId": "dest-1",
			"version":       "2",
			tag:             value,
		}
	}

	const goroutines, tables = 8, 5
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() { recordUploadStats(&s, tables, 3) }) // tables are sent in parallel
	}
	wg.Wait()
	s.pollStep("total").SendTiming(time.Millisecond)
	s.schemaCacheRefresh("cold").Increment()
	s.schemaCacheRefresh("cold").Increment()
	s.nullOffsetRecovery("lost").Increment()

	for name, want := range map[string]struct {
		tag, value string
		count      int
	}{
		"snowpipe_streaming_table_step_duration":  {tag: "step", value: "marshal", count: goroutines * tables},
		"snowpipe_streaming_api_response_time":    {tag: "api", value: "append_rows", count: goroutines * tables * 3},
		"snowpipe_streaming_upload_step_duration": {tag: "step", value: "total", count: goroutines},
		"snowpipe_streaming_poll_step_duration":   {tag: "step", value: "total", count: 1},
	} {
		m := store.Get(name, tags(want.tag, want.value))
		require.NotNil(t, m, name)
		require.Len(t, m.Durations(), want.count, name)
	}
	require.EqualValues(t, 2, store.Get("snowpipe_streaming_schema_cache_refresh", tags("trigger", "cold")).LastValue())
	require.EqualValues(t, 1, store.Get("snowpipe_streaming_null_offset_recovery", tags("branch", "lost")).LastValue())
	require.Len(t, s.byTag.byKey, 6+1+7+1+1+1, "one metric per name and tag value")
	require.Same(t, s.tableStep("marshal"), s.tableStep("marshal"), "a metric is created once")
	require.NotSame(t, s.tableStep("marshal"), s.uploadStep("marshal"), "metrics of other names don't collide")
}

// BenchmarkHPStats records the stats of an upload of 100 tables of 10 appends each: 1,607 per-call stats.
func BenchmarkHPStats(b *testing.B) {
	factories := map[string]func(b *testing.B) stats.Stats{
		"nop": func(*testing.B) stats.Stats { return stats.NOP },
		"memstats": func(b *testing.B) stats.Stats {
			s, err := memstats.New()
			if err != nil {
				b.Fatal(err)
			}
			return s
		},
	}
	for name, factory := range factories {
		b.Run(name, func(b *testing.B) {
			s := newHPStats(factory(b), statsTestDestination)
			b.ReportAllocs()
			for b.Loop() {
				recordUploadStats(&s, 100, 10)
			}
		})
	}
}
