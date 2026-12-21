package apphandlers

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"
)

type callRecorder struct{ calls []string }

type recordingComponent struct {
	name     string
	rec      *callRecorder
	startErr error
}

func (c *recordingComponent) Start() error {
	c.rec.calls = append(c.rec.calls, "start "+c.name)
	return c.startErr
}

func (c *recordingComponent) Stop() {
	c.rec.calls = append(c.rec.calls, "stop "+c.name)
}

func newRecordingComponents(rec *callRecorder) (serverComponents, map[string]*recordingComponent) {
	byName := map[string]*recordingComponent{}
	nc := func(name string) *recordingComponent {
		c := &recordingComponent{name: name, rec: rec}
		byName[name] = c
		return c
	}
	return serverComponents{
		gatewayDB:         nc("gwDB"),
		eventSchemaDB:     nc("eschDB"),
		archivalDB:        nc("arcDB"),
		processorDB:       nc("procDB"),
		routerDB:          nc("rtDB"),
		batchRouterDB:     nc("brtDB"),
		partitionMigrator: nc("migrator"),
		processor:         nc("processor"),
		archiver:          nc("archiver"),
		schemaForwarder:   nc("forwarder"),
		router:            nc("router"),
	}, byName
}

func TestServerComponents(t *testing.T) {
	startAll := []string{
		"start gwDB", "start eschDB", "start arcDB", "start procDB", "start rtDB", "start brtDB",
		"start migrator", "start processor", "start archiver", "start forwarder", "start router",
	}
	stopAll := []string{
		"stop router", "stop forwarder", "stop archiver", "stop processor", "stop migrator",
		"stop brtDB", "stop rtDB", "stop procDB", "stop arcDB", "stop eschDB", "stop gwDB",
	}

	t.Run("starts in order and stops in reverse order when the context is done", func(t *testing.T) {
		rec := &callRecorder{}
		components, _ := newRecordingComponents(rec)
		statsStore, err := memstats.New()
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- components.run(ctx, config.New(), logger.NOP, statsStore) }()

		require.Eventually(t, func() bool {
			m := statsStore.Get("cluster.server_start_count", stats.Tags{})
			return m != nil && m.LastValue() == 1
		}, 5*time.Second, time.Millisecond)
		require.Equal(t, startAll, rec.calls)
		require.Nil(t, statsStore.Get("cluster.server_stop_count", stats.Tags{}))

		cancel()
		require.NoError(t, <-done)
		require.Equal(t, append(startAll, stopAll...), rec.calls)
		require.EqualValues(t, 1, statsStore.Get("cluster.server_stop_count", stats.Tags{}).LastValue())
	})

	t.Run("skips a nil processor db", func(t *testing.T) {
		rec := &callRecorder{}
		components, _ := newRecordingComponents(rec)
		components.processorDB = nil

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.NoError(t, components.run(ctx, config.New(), logger.NOP, stats.NOP))
		require.NotContains(t, rec.calls, "start procDB")
		require.NotContains(t, rec.calls, "stop procDB")
		require.Len(t, rec.calls, len(startAll)+len(stopAll)-2)
	})

	t.Run("stops the started components in reverse order when one fails to start", func(t *testing.T) {
		for _, failing := range []string{"migrator", "router"} {
			t.Run(failing, func(t *testing.T) {
				rec := &callRecorder{}
				components, byName := newRecordingComponents(rec)
				byName[failing].startErr = errors.New("boom")

				err := components.run(context.Background(), config.New(), logger.NOP, stats.NOP)
				require.ErrorContains(t, err, "boom")

				i := slices.Index(startAll, "start "+failing)
				var expected []string
				expected = append(expected, startAll[:i+1]...)
				expected = append(expected, stopAll[len(stopAll)-i:]...)
				require.Equal(t, expected, rec.calls)
			})
		}
	})

	t.Run("starts nothing when the processor or the router is disabled", func(t *testing.T) {
		for _, key := range []string{"enableProcessor", "enableRouter"} {
			t.Run(key, func(t *testing.T) {
				rec := &callRecorder{}
				components, _ := newRecordingComponents(rec)
				conf := config.New()
				conf.Set(key, false)

				require.NoError(t, components.run(context.Background(), conf, logger.NOP, stats.NOP))
				require.Empty(t, rec.calls)
			})
		}
	})
}
