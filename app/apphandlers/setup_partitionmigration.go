package apphandlers

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/cluster/migrator/etcdclient"
	migrator "github.com/rudderlabs/rudder-server/cluster/migrator/gateway"
	"github.com/rudderlabs/rudder-server/cluster/migrator/processor"
	"github.com/rudderlabs/rudder-server/cluster/migrator/processor/sourcenode"
	"github.com/rudderlabs/rudder-server/cluster/migrator/processor/targetnode"
	"github.com/rudderlabs/rudder-server/cluster/partitionbuffer"
	"github.com/rudderlabs/rudder-server/jobsdb"
)

// newEtcdClient connects to the etcd endpoints in ETCD_HOSTS.
func newEtcdClient(conf *config.Config) (etcdclient.Client, error) {
	endpoints := strings.Split(conf.GetStringVar("127.0.0.1:2379", "ETCD_HOSTS"), ",")
	client, err := clientv3.New(clientv3.Config{
		Endpoints:            endpoints,
		DialTimeout:          conf.GetDurationVar(20, time.Second, "etcd.dialTimeout"),
		DialKeepAliveTime:    conf.GetDurationVar(30, time.Second, "etcd.keepaliveTime"),
		DialKeepAliveTimeout: conf.GetDurationVar(10, time.Second, "etcd.keepaliveTimeout"),
		// must not exceed the --max-request-bytes of the etcd servers, which refuse anything larger
		MaxCallSendMsgSize: conf.GetIntVar(int(8*bytesize.MB), 1, "etcd.maxRequestBytes"),
	})
	if err != nil {
		return nil, fmt.Errorf("etcd client connect (%q): %w", strings.Join(endpoints, ","), err)
	}
	return client, nil
}

type PartitionMigrator interface {
	Start() error
	Stop()
}

// ProcessorPartitionMigratorSetup holds the result of setting up the processor partition migrator.
type ProcessorPartitionMigratorSetup struct {
	PartitionMigrator PartitionMigrator
	GwDB              jobsdb.JobsDB
	RtDB              jobsdb.JobsDB
	BrtDB             jobsdb.JobsDB
	ProcDB            jobsdb.JobsDB
	Finally           func()
}

// setupProcessorPartitionMigrator sets up the partition migrator for processor nodes (app running in processor or embedded mode)
func setupProcessorPartitionMigrator(ctx context.Context,
	shutdownFn func(), // called to initiate shutdown of the app
	dbPool *sql.DB, // database handle
	priorityPool *sql.DB, // priority database handle
	maintenancePool *sql.DB, // maintenance database handle (may be nil; jobsdb falls back to dbPool)
	config *config.Config, stats stats.Stats,
	gwRODB, gwWODB, // gateway reader and writer jobsDB handles. if gwWODB is nil, gwRODB is used for reading and a new writer gw DB is created internally
	rtRWDB, brtRWDB,
	procRWDB jobsdb.JobsDB, // may be nil if destination isolation is disabled
) (ProcessorPartitionMigratorSetup, error) {
	if !config.GetBoolVar(false, "PartitionMigration.enabled") {
		finally := func() {}
		if gwWODB == nil {
			// caller expects to get reader gw db back if writer is nil
			return ProcessorPartitionMigratorSetup{
				PartitionMigrator: &noOpPartitionMigrator{},
				GwDB:              gwRODB,
				RtDB:              rtRWDB,
				BrtDB:             brtRWDB,
				ProcDB:            procRWDB,
				Finally:           finally,
			}, nil
		}
		// caller expects to get writer gw db back if writer is not nil
		return ProcessorPartitionMigratorSetup{
			PartitionMigrator: &noOpPartitionMigrator{},
			GwDB:              gwWODB,
			RtDB:              rtRWDB,
			BrtDB:             brtRWDB,
			ProcDB:            procRWDB,
			Finally:           finally,
		}, nil
	}
	ppmSetup := ProcessorPartitionMigratorSetup{
		Finally: func() {},
	}

	log := logger.NewLogger().Child("partitionmigration")
	partitionCount := config.GetIntVar(0, 1, "JobsDB.partitionCount")
	if partitionCount == 0 {
		return ppmSetup, fmt.Errorf("partition migrator needs partition count > 0")
	}
	bufferFlushBatchSize := config.GetReloadableIntVar(2000, 1, "PartitionMigration.bufferFlushBatchSize")
	bufferFlushPayloadSize := config.GetReloadableInt64Var(100, bytesize.MB, "PartitionMigration.bufferFlushPayloadSize")
	bufferFlushMoveTimeout := config.GetReloadableDurationVar(30, time.Minute, "PartitionMigration.bufferFlushMoveTimeout")
	bufferFlushMoveConcurrency := config.GetReloadableIntVar(1, 1, "PartitionMigration.bufferFlushMoveConcurrency")
	bufferWatchdogInterval := config.GetReloadableDurationVar(5, time.Minute, "PartitionMigration.bufferWatchdogInterval")

	// setup partition buffer for gateway jobsDB
	var gwSetupOpt partitionbuffer.Opt
	if gwWODB != nil {
		// we have separate reader and writer gw DBs, writer is externally managed
		// and we are going to create a single buffer using both
		gwBuffRWHandle := jobsdb.NewForReadWrite(
			"gw_buf",
			jobsdb.WithClearDB(false),
			jobsdb.WithDefaultSkipStatusCompaction(true), // no failed job statuses in gw_buf jobsdb
			jobsdb.WithDSLimit(config.GetReloadableIntVar(0, 1, "JobsDB.gw_buf.dsLimit", "JobsDB.dsLimit")),
			jobsdb.WithSkipMaintenanceErr(config.GetBoolVar(true, "JobsDB.gw_buf.skipMaintenanceError", "JobsDB.buff.skipMaintenanceError", "JobsDB.skipMaintenanceError")),
			jobsdb.WithStats(stats),
			jobsdb.WithDBHandle(dbPool),
			jobsdb.WithPriorityPoolDB(priorityPool),
			jobsdb.WithMaintenancePoolDB(maintenancePool),
		)
		if err := gwBuffRWHandle.Start(); err != nil {
			return ppmSetup, fmt.Errorf("starting gw buffer jobsdb handle: %w", err)
		}
		ppmSetup.Finally = func() {
			gwBuffRWHandle.Stop()
		}
		gwSetupOpt = partitionbuffer.WithSeparateReaderAndWriterPrimaryJobsDBs(gwRODB, gwWODB, gwBuffRWHandle)
	} else {
		// we have only a reader gw DB, so we create a buffer with reader and
		// a new writer gw DB that we create here so that it can be used for flushing buffered jobs
		gwWODB = jobsdb.NewForWrite(
			"gw",
			jobsdb.WithClearDB(false),
			jobsdb.WithDefaultSkipStatusCompaction(true), // no failed job statuses in gw jobsdb
			jobsdb.WithStats(stats),
			jobsdb.WithDBHandle(dbPool),
			jobsdb.WithPriorityPoolDB(priorityPool),
			jobsdb.WithMaintenancePoolDB(maintenancePool),
			jobsdb.WithNumPartitions(partitionCount),
		)
		gwBuffROHandle := jobsdb.NewForRead(
			"gw_buf",
			jobsdb.WithDefaultSkipStatusCompaction(true), // no failed job statuses in gw_buf jobsdb
			jobsdb.WithDSLimit(config.GetReloadableIntVar(0, 1, "JobsDB.gw_buf.dsLimit", "JobsDB.dsLimit")),
			jobsdb.WithSkipMaintenanceErr(config.GetBoolVar(true, "JobsDB.gw_buf.skipMaintenanceError", "JobsDB.buff.skipMaintenanceError", "JobsDB.skipMaintenanceError")),
			jobsdb.WithStats(stats),
			jobsdb.WithDBHandle(dbPool),
			jobsdb.WithPriorityPoolDB(priorityPool),
			jobsdb.WithMaintenancePoolDB(maintenancePool),
		)
		gwSetupOpt = partitionbuffer.WithReaderOnlyAndFlushJobsDBs(gwRODB, gwBuffROHandle, gwWODB)
	}

	gwPartitionBuffer, err := partitionbuffer.NewJobsDBPartitionBuffer(ctx,
		gwSetupOpt,
		partitionbuffer.WithNumPartitions(partitionCount),
		partitionbuffer.WithStats(stats),
		partitionbuffer.WithLogger(log),
		partitionbuffer.WithFlushBatchSize(bufferFlushBatchSize),
		partitionbuffer.WithFlushPayloadSize(bufferFlushPayloadSize),
		partitionbuffer.WithFlushMoveTimeout(bufferFlushMoveTimeout),
		partitionbuffer.WithFlushMoveConcurrency(bufferFlushMoveConcurrency),
		partitionbuffer.WithWatchdogInterval(bufferWatchdogInterval),
	)
	if err != nil {
		return ppmSetup, fmt.Errorf("creating gw partition buffer: %w", err)
	}
	ppmSetup.GwDB = gwPartitionBuffer

	// setup partition buffer for router jobsDB
	rtBuffRWHandle := jobsdb.NewForReadWrite(
		"rt_buf",
		jobsdb.WithClearDB(false),
		jobsdb.WithDefaultSkipStatusCompaction(true), // no failed job statuses in rt_buf jobsdb
		jobsdb.WithDSLimit(config.GetReloadableIntVar(0, 1, "JobsDB.rt_buff.dsLimit", "JobsDB.dsLimit")),
		jobsdb.WithSkipMaintenanceErr(config.GetBoolVar(true, "JobsDB.rt_buff.skipMaintenanceError", "JobsDB.buff.skipMaintenanceError", "JobsDB.skipMaintenanceError")),
		jobsdb.WithStats(stats),
		jobsdb.WithDBHandle(dbPool),
		jobsdb.WithPriorityPoolDB(priorityPool),
		jobsdb.WithMaintenancePoolDB(maintenancePool),
	)
	rtPartitionBuffer, err := partitionbuffer.NewJobsDBPartitionBuffer(ctx,
		partitionbuffer.WithReadWriteJobsDBs(rtRWDB, rtBuffRWHandle),
		partitionbuffer.WithNumPartitions(partitionCount),
		partitionbuffer.WithStats(stats),
		partitionbuffer.WithLogger(log),
		partitionbuffer.WithFlushBatchSize(bufferFlushBatchSize),
		partitionbuffer.WithFlushPayloadSize(bufferFlushPayloadSize),
		partitionbuffer.WithFlushMoveTimeout(bufferFlushMoveTimeout),
		partitionbuffer.WithFlushMoveConcurrency(bufferFlushMoveConcurrency),
		partitionbuffer.WithWatchdogInterval(bufferWatchdogInterval),
	)
	if err != nil {
		return ppmSetup, fmt.Errorf("creating rt partition buffer: %w", err)
	}
	ppmSetup.RtDB = rtPartitionBuffer

	// setup partition buffer for batchrouter jobsDB
	brtBuffRWHandle := jobsdb.NewForReadWrite(
		"batch_rt_buf",
		jobsdb.WithClearDB(false),
		jobsdb.WithDefaultSkipStatusCompaction(true), // no failed job statuses in batch_rt_buf jobsdb
		jobsdb.WithDSLimit(config.GetReloadableIntVar(0, 1, "JobsDB.batch_rt_buff.dsLimit", "JobsDB.dsLimit")),
		jobsdb.WithSkipMaintenanceErr(config.GetBoolVar(true, "JobsDB.batch_rt_buff.skipMaintenanceError", "JobsDB.buff.skipMaintenanceError", "JobsDB.skipMaintenanceError")),
		jobsdb.WithStats(stats),
		jobsdb.WithDBHandle(dbPool),
		jobsdb.WithPriorityPoolDB(priorityPool),
		jobsdb.WithMaintenancePoolDB(maintenancePool),
	)
	brtPartitionBuffer, err := partitionbuffer.NewJobsDBPartitionBuffer(ctx,
		partitionbuffer.WithReadWriteJobsDBs(brtRWDB, brtBuffRWHandle),
		partitionbuffer.WithNumPartitions(partitionCount),
		partitionbuffer.WithStats(stats),
		partitionbuffer.WithLogger(log),
		partitionbuffer.WithFlushBatchSize(bufferFlushBatchSize),
		partitionbuffer.WithFlushPayloadSize(bufferFlushPayloadSize),
		partitionbuffer.WithFlushMoveTimeout(bufferFlushMoveTimeout),
		partitionbuffer.WithFlushMoveConcurrency(bufferFlushMoveConcurrency),
		partitionbuffer.WithWatchdogInterval(bufferWatchdogInterval),
	)
	if err != nil {
		return ppmSetup, fmt.Errorf("creating batch rt partition buffer: %w", err)
	}
	ppmSetup.BrtDB = brtPartitionBuffer

	// setup partition buffer for proc jobsDB (only when destination isolation is enabled)
	var procPartitionBuffer partitionbuffer.JobsDBPartitionBuffer
	if procRWDB != nil {
		procBuffRWHandle := jobsdb.NewForReadWrite(
			"proc_buf",
			// proc_buf doesn't need to be multi-consumer because it is used only as a temporary storage.
			// During flush, a single consumer will move the jobs to the proc jobsdb which is multi-consumer.
			jobsdb.WithClearDB(false),
			jobsdb.WithDefaultSkipStatusCompaction(true), // no failed job statuses in proc_buf jobsdb
			jobsdb.WithDSLimit(config.GetReloadableIntVar(0, 1, "JobsDB.proc_buf.dsLimit", "JobsDB.dsLimit")),
			jobsdb.WithSkipMaintenanceErr(config.GetBoolVar(true, "JobsDB.proc_buf.skipMaintenanceError", "JobsDB.buff.skipMaintenanceError", "JobsDB.skipMaintenanceError")),
			jobsdb.WithStats(stats),
			jobsdb.WithDBHandle(dbPool),
			jobsdb.WithPriorityPoolDB(priorityPool),
			jobsdb.WithMaintenancePoolDB(maintenancePool),
		)
		procPartitionBuffer, err = partitionbuffer.NewJobsDBPartitionBuffer(ctx,
			partitionbuffer.WithReadWriteJobsDBs(procRWDB, procBuffRWHandle),
			partitionbuffer.WithNumPartitions(partitionCount),
			partitionbuffer.WithStats(stats),
			partitionbuffer.WithLogger(log),
			partitionbuffer.WithFlushBatchSize(bufferFlushBatchSize),
			partitionbuffer.WithFlushPayloadSize(bufferFlushPayloadSize),
			partitionbuffer.WithFlushMoveTimeout(bufferFlushMoveTimeout),
			partitionbuffer.WithFlushMoveConcurrency(bufferFlushMoveConcurrency),
			partitionbuffer.WithWatchdogInterval(bufferWatchdogInterval),
		)
		if err != nil {
			return ppmSetup, fmt.Errorf("creating proc partition buffer: %w", err)
		}
		ppmSetup.ProcDB = procPartitionBuffer
	}

	// setup partition migrator
	etcdClient, err := newEtcdClient(config)
	if err != nil {
		return ppmSetup, fmt.Errorf("getting etcd client: %w", err)
	}
	nodeIndex := config.GetIntVar(-1, 1, "PROCESSOR_INDEX")
	if nodeIndex < 0 {
		return ppmSetup, fmt.Errorf("got invalid node index from config: %d", nodeIndex)
	}
	nodeName := config.GetStringVar("", "INSTANCE_ID")
	if nodeName == "" {
		return ppmSetup, fmt.Errorf("got empty node name from config")
	}

	targetURLProvider, err := func() (func(targetNodeIndex int) (string, error), error) {
		processorNodeHostPattern := config.GetStringVar("", "PROCESSOR_NODE_HOST_PATTERN")
		if processorNodeHostPattern == "" {
			return nil, fmt.Errorf("empty PROCESSOR_NODE_HOST_PATTERN config")
		}
		nodeIndexPlaceholder := "{index}"
		if !strings.Contains(processorNodeHostPattern, nodeIndexPlaceholder) && config.GetBoolVar(true, "PartitionMigration.failOnInvalidNodeHostPattern") {
			return nil, fmt.Errorf("invalid PROCESSOR_NODE_HOST_PATTERN config: %s", processorNodeHostPattern)
		}
		port := config.GetIntVar(8088, 1,
			"PartitionMigration.Grpc.Server.TargetPort", // this is for tests where we cannot start multiple grpc servers on the same port
			"PartitionMigration.Grpc.Server.Port",
		)
		return func(targetNodeIndex int) (string, error) {
			return strings.Replace(processorNodeHostPattern, nodeIndexPlaceholder, strconv.Itoa(targetNodeIndex), 1) + ":" + strconv.Itoa(port), nil
		}, nil
	}()
	if err != nil {
		return ppmSetup, fmt.Errorf("creating target URL provider: %w", err)
	}

	readerJobsDBs := []jobsdb.JobsDB{gwRODB, rtRWDB, brtRWDB}
	if procRWDB != nil {
		readerJobsDBs = append(readerJobsDBs, procRWDB)
	}
	sourceMigrator, err := sourcenode.NewMigratorBuilder(nodeIndex, nodeName).
		WithConfig(config).
		WithStats(stats).
		WithLogger(log).
		WithShutdown(shutdownFn).
		WithEtcdClient(etcdClient).
		WithTargetURLProvider(targetURLProvider).
		WithReaderJobsDBs(readerJobsDBs).
		Build()
	if err != nil {
		return ppmSetup, fmt.Errorf("creating source node migrator: %w", err)
	}

	bufferedProcessorDBs := []partitionbuffer.JobsDBPartitionBuffer{rtPartitionBuffer, brtPartitionBuffer}
	unbufferedProcessorDBs := []jobsdb.JobsDB{rtRWDB, brtRWDB}
	if procPartitionBuffer != nil {
		bufferedProcessorDBs = append(bufferedProcessorDBs, procPartitionBuffer)
		unbufferedProcessorDBs = append(unbufferedProcessorDBs, procRWDB)
	}
	var bufferedJobsDBGroups [][]partitionbuffer.JobsDBPartitionBuffer
	if config.GetBoolVar(true, "PartitionMigration.singleBufferedGroup") { // by default we will be flushing all buffered DBs at once
		bufferedJobsDBGroups = [][]partitionbuffer.JobsDBPartitionBuffer{
			append(bufferedProcessorDBs, gwPartitionBuffer),
		}
	} else {
		bufferedJobsDBGroups = [][]partitionbuffer.JobsDBPartitionBuffer{
			bufferedProcessorDBs,
			{gwPartitionBuffer},
		}
	}
	targetMigrator, err := targetnode.NewMigratorBuilder(nodeIndex, nodeName).
		WithConfig(config).
		WithStats(stats).
		WithLogger(log).
		WithEtcdClient(etcdClient).
		WithBufferedJobsDBs(bufferedJobsDBGroups).
		WithUnbufferedJobsDBs(append(unbufferedProcessorDBs, gwWODB)).
		Build()
	if err != nil {
		return ppmSetup, fmt.Errorf("creating target node migrator: %w", err)
	}
	ppm, err := processor.NewProcessorPartitionMigratorBuilder(nodeIndex, nodeName).
		WithConfig(config).
		WithStats(stats).
		WithLogger(log).
		WithEtcdClient(etcdClient).
		WithSourceMigrator(sourceMigrator).
		WithTargetMigrator(targetMigrator).
		Build()
	if err != nil {
		return ppmSetup, fmt.Errorf("creating processor partition migrator: %w", err)
	}
	ppmSetup.PartitionMigrator = ppm
	return ppmSetup, nil
}

func setupGatewayPartitionMigrator(ctx context.Context,
	dbPool *sql.DB, // database handle pool
	maintenancePool *sql.DB, // maintenance database handle (may be nil; jobsdb falls back to dbPool)
	config *config.Config, stats stats.Stats,
	gwWODB jobsdb.JobsDB,
) (partitionMigrator PartitionMigrator, gwDB jobsdb.JobsDB, err error) {
	if !config.GetBoolVar(false, "PartitionMigration.enabled") {
		return &noOpPartitionMigrator{}, gwWODB, nil
	}
	partitionCount := config.GetIntVar(0, 1, "JobsDB.partitionCount")
	if partitionCount == 0 {
		return nil, nil, fmt.Errorf("partition migrator needs partition count > 0")
	}
	log := logger.NewLogger().Child("partitionmigration")

	gwBuffWOHandle := jobsdb.NewForWrite(
		"gw_buf",
		jobsdb.WithClearDB(false),
		jobsdb.WithDefaultSkipStatusCompaction(true), // no failed job statuses in gw_buf jobsdb
		jobsdb.WithSkipMaintenanceErr(config.GetBoolVar(true, "JobsDB.gw_buf.skipMaintenanceError", "JobsDB.buff.skipMaintenanceError", "JobsDB.skipMaintenanceError")),
		jobsdb.WithStats(stats),
		jobsdb.WithDBHandle(dbPool),
		jobsdb.WithMaintenancePoolDB(maintenancePool),
	)
	if err := gwBuffWOHandle.Start(); err != nil {
		return nil, nil, fmt.Errorf("starting gw buffer jobsdb handle: %w", err)
	}
	gwPartitionBuffer, err := partitionbuffer.NewJobsDBPartitionBuffer(ctx,
		partitionbuffer.WithWriterOnlyJobsDBs(gwWODB, gwBuffWOHandle),
		partitionbuffer.WithNumPartitions(partitionCount),
		partitionbuffer.WithStats(stats),
		partitionbuffer.WithLogger(log),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("creating partition buffer: %w", err)
	}

	// setup partition migrator
	etcdClient, err := newEtcdClient(config)
	if err != nil {
		return nil, nil, fmt.Errorf("getting etcd client: %w", err)
	}
	nodeIndex := config.GetIntVar(-1, 1, "GATEWAY_INDEX")
	if nodeIndex < 0 {
		return nil, nil, fmt.Errorf("got invalid node index from config: %d", nodeIndex)
	}
	nodeName := config.GetStringVar("", "INSTANCE_ID")
	if nodeName == "" {
		return nil, nil, fmt.Errorf("got empty node name from config")
	}

	gpm, err := migrator.NewGatewayPartitionMigratorBuilder(nodeIndex, nodeName).
		WithConfig(config).
		WithStats(stats).
		WithLogger(log).
		WithEtcdClient(etcdClient).
		WithPartitionRefresher(gwPartitionBuffer).
		Build()
	if err != nil {
		return nil, nil, fmt.Errorf("creating gateway partition migrator: %w", err)
	}

	return gpm, gwPartitionBuffer, nil
}

type noOpPartitionMigrator struct{}

func (n *noOpPartitionMigrator) Start() error {
	return nil
}

func (n *noOpPartitionMigrator) Stop() {
}
