package reporting

import (
	"context"
	"sync"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	erridx "github.com/rudderlabs/rudder-server/enterprise/reporting/error_index"
	"github.com/rudderlabs/rudder-server/enterprise/reporting/flusher"
	"github.com/rudderlabs/rudder-server/rruntime"
	. "github.com/rudderlabs/rudder-server/utils/tx" //nolint:staticcheck
	"github.com/rudderlabs/rudder-server/utils/types"
)

const (
	TrackedUsersReportsTable      = "tracked_users_reports"
	ActivationRecordsReportsTable = "activation_records_reports"
)

type Mediator struct {
	log logger.Logger

	ctx       context.Context
	cancel    context.CancelFunc
	reporters []types.Reporting
	stats     stats.Stats

	cronRunners []flusher.Runner

	stopConfigSubscriber func() // nil when reporting is disabled
}

func NewReportingMediator(ctx context.Context, conf *config.Config, log logger.Logger, enterpriseToken string, backendConfig backendconfig.BackendConfig) *Mediator {
	ctx, cancel := context.WithCancel(ctx)

	rm := &Mediator{
		log:    log,
		stats:  stats.Default,
		ctx:    ctx,
		cancel: cancel,
	}

	reportingEnabled := config.GetBoolVar(types.DefaultReportingEnabled, "Reporting.enabled")
	if enterpriseToken == "" || !reportingEnabled {
		return rm
	}

	// The config subscriber outlives ctx and runs until Stop: components that call Report, such as the routers,
	// keep running after ctx ends and need every source's workspace until they stop.
	configSubscriber := newConfigSubscriber(rm.log)
	subscriberCtx, cancelSubscriber := context.WithCancel(context.WithoutCancel(ctx))
	subscriberDone := make(chan struct{})
	rruntime.Go(func() {
		defer close(subscriberDone)
		configSubscriber.Subscribe(subscriberCtx, backendConfig)
	})
	rm.stopConfigSubscriber = func() {
		cancelSubscriber()
		<-subscriberDone
	}

	// default reporting implementation
	defaultReporter := NewDefaultReporter(rm.ctx, conf, rm.log, configSubscriber, rm.stats)
	rm.reporters = append(rm.reporters, defaultReporter)

	// error reporting implementation
	if config.GetBoolVar(false, "Reporting.errorReporting.enabled") {
		errorReporter := NewErrorDetailReporter(rm.ctx, configSubscriber, rm.stats, config.Default)
		rm.reporters = append(rm.reporters, errorReporter)
	}

	// error index reporting implementation
	if config.GetBoolVar(false, "Reporting.errorIndexReporting.enabled") {
		errorIndexReporter := erridx.NewErrorIndexReporter(rm.ctx, rm.log, configSubscriber, config.Default, stats.Default)
		rm.reporters = append(rm.reporters, errorIndexReporter)
	}
	eventStatsReporter := NewEventStatsReporter(configSubscriber, rm.stats)
	rm.reporters = append(rm.reporters, eventStatsReporter)

	return rm
}

func (rm *Mediator) Report(ctx context.Context, metrics []*types.PUReportedMetric, txn *Tx) error {
	for _, reporter := range rm.reporters {
		if err := reporter.Report(ctx, metrics, txn); err != nil {
			rm.log.Errorn("error occurred while reporting metrics", obskit.Error(err))
			return err
		}
	}
	return nil
}

func (rm *Mediator) DatabaseSyncer(c types.SyncerConfig) types.ReportingSyncer {
	var syncers []types.ReportingSyncer

	for i := range rm.reporters {
		reporter := rm.reporters[i]
		syncers = append(syncers, reporter.DatabaseSyncer(c))
	}

	if c.Label == types.CoreReportingLabel || c.Label == "" {
		trackedUsersFlusher, err := flusher.CreateRunner(rm.ctx, TrackedUsersReportsTable, rm.log, rm.stats, config.Default, c.Label)
		if err != nil {
			rm.log.Errorn("error creating tracked users flusher", obskit.Error(err))
			panic(err) //  TODO: Should we panic here?
		}
		activationRecordsFlusher, err := flusher.CreateRunner(rm.ctx, ActivationRecordsReportsTable, rm.log, rm.stats, config.Default, c.Label)
		if err != nil {
			rm.log.Errorn("error creating activation records flusher", obskit.Error(err))
			panic(err)
		}
		rm.cronRunners = append(rm.cronRunners, trackedUsersFlusher, activationRecordsFlusher)
		syncers = append(syncers, trackedUsersFlusher.Run, activationRecordsFlusher.Run)
	}

	return func() {
		var wg sync.WaitGroup
		for _, syncer := range syncers {
			wg.Go(syncer)
		}
		wg.Wait()
	}
}

func (rm *Mediator) Stop() {
	rm.cancel()
	// before the reporters, whose syncers wait for the config subscriber's first config
	if rm.stopConfigSubscriber != nil {
		rm.stopConfigSubscriber()
	}
	for _, reporter := range rm.reporters {
		reporter.Stop()
	}

	for _, f := range rm.cronRunners {
		f.Stop()
	}
}
