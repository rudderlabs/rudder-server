package apphandlers

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
)

type lifecycle interface {
	Start() error
	Stop()
}

// serverComponents are the processing components of a processor or embedded app and the databases they use.
type serverComponents struct {
	gatewayDB     lifecycle
	eventSchemaDB lifecycle
	archivalDB    lifecycle
	processorDB   lifecycle // optional
	routerDB      lifecycle
	batchRouterDB lifecycle

	partitionMigrator lifecycle
	processor         lifecycle
	archiver          lifecycle
	schemaForwarder   lifecycle
	router            lifecycle
}

type namedComponent struct {
	name string
	lifecycle
}

// startOrder lists the databases before the components that use them.
func (c *serverComponents) startOrder() []namedComponent {
	all := []namedComponent{
		{"gateway db", c.gatewayDB},
		{"event schemas db", c.eventSchemaDB},
		{"archival db", c.archivalDB},
		{"processor db", c.processorDB},
		{"router db", c.routerDB},
		{"batch router db", c.batchRouterDB},
		{"partition migrator", c.partitionMigrator},
		{"processor", c.processor},
		{"archiver", c.archiver},
		{"schema forwarder", c.schemaForwarder},
		{"router", c.router},
	}
	return slices.DeleteFunc(all, func(nc namedComponent) bool { return nc.lifecycle == nil })
}

// run starts the components in order, waits until ctx is done and then stops them in reverse order.
// If a component fails to start, the components already started are stopped and the error is returned.
// Nothing is started if enableProcessor or enableRouter is false.
func (c *serverComponents) run(ctx context.Context, conf *config.Config, log logger.Logger, statsFactory stats.Stats) error {
	if !conf.GetBoolVar(true, "enableProcessor") || !conf.GetBoolVar(true, "enableRouter") {
		log.Infon("Not starting the server components: enableProcessor or enableRouter is false")
		return nil
	}

	log.Infon("Starting the server components")
	start := time.Now()
	var started []namedComponent
	for _, nc := range c.startOrder() {
		if err := nc.Start(); err != nil {
			stopInReverse(started, log)
			return fmt.Errorf("%s start: %w", nc.name, err)
		}
		started = append(started, nc)
	}
	statsFactory.NewStat("cluster.server_start_time", stats.TimerType).SendTiming(time.Since(start))
	statsFactory.NewStat("cluster.server_start_count", stats.CountType).Increment()

	<-ctx.Done()

	log.Infon("Stopping the server components")
	start = time.Now()
	stopInReverse(started, log)
	statsFactory.NewStat("cluster.server_stop_time", stats.TimerType).SendTiming(time.Since(start))
	statsFactory.NewStat("cluster.server_stop_count", stats.CountType).Increment()
	return nil
}

func stopInReverse(components []namedComponent, log logger.Logger) {
	for _, nc := range slices.Backward(components) {
		nc.Stop()
		log.Debugn("Stopped", logger.NewStringField("component", nc.name))
	}
}
