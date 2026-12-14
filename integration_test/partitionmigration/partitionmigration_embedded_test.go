package partitionmigration_test

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/partmap"
	kithelper "github.com/rudderlabs/rudder-go-kit/testhelper"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/etcd"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/rudo"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/sshserver"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/transformer"
	"github.com/rudderlabs/rudder-go-kit/testhelper/localip"
	"github.com/rudderlabs/rudder-go-kit/testhelper/rudoacker"
	etcdtypes "github.com/rudderlabs/rudder-schemas/go/cluster"

	"github.com/rudderlabs/rudder-server/testhelper/backendconfigtest"
	"github.com/rudderlabs/rudder-server/testhelper/clustertest"
	"github.com/rudderlabs/rudder-server/testhelper/health"
	"github.com/rudderlabs/rudder-server/testhelper/rudderserver"
	"github.com/rudderlabs/rudder-server/utils/types/deployment"
)

// TestPartitionMigrationEmbeddedMode tests partition migration with servers running in embedded mode.
//
// The test performs the following steps:
// 1. Starts 2 PostgreSQL containers.
// 2. Starts an etcd container.
// 3. Starts a transformer container.
// 4. Starts a test webhook to verify event order based on userId.
// 5. Starts a test backendconfig with 1 source connected to the webhook.
// 6. Starts 2 rudder-server nodes in embedded mode with some partitions.
// 7. Starts a test gateway proxy that listens for partition reload events and forwards requests to the relevant rudder-server node.
// 8. Starts a client goroutine that sends requests to the gateway proxy for all partitions at a prescribed rate.
// 9. Starts a rudder-orchestrator and creates a migration.
// 10. Waits for the migration to complete and verifies that there were no errors.
// 11. Stops the client goroutine after a while.
// 12. Waits for all requests to complete.
// 13. Verifies that all requests were received successfully and in order.
func TestPartitionMigrationEmbeddedMode(t *testing.T) {
	// one SFTP server for all cases: the server installs a package from the internet each time it starts
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	sftpServer, err := sshserver.Setup(pool, t, sshserver.WithCredentials(sftpUser, sftpPassword))
	require.NoError(t, err)

	for _, tc := range []struct {
		name                string
		jobsDBFanoutEnabled bool // whether source nodes declare per-jobsdb fan-out on migration acknowledgement
		forkDestinations    bool // fork the destination to the (multi-consumer) proc jobsdb, exercising proc-jobsdb migration
	}{
		{name: "normal", jobsDBFanoutEnabled: true, forkDestinations: true},
		{name: "legacy_no_jobsdb_fanout", jobsDBFanoutEnabled: false, forkDestinations: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testPartitionMigrationEmbeddedMode(t, tc.jobsDBFanoutEnabled, tc.forkDestinations, sftpServer)
		})
	}
}

func testPartitionMigrationEmbeddedMode(t *testing.T, jobsDBFanoutEnabled, forkDestinations bool, sftpServer *sshserver.Resource) {
	const (
		namespace          = "namespace123"
		workspaceID        = "workspace123"
		sourceID           = "source123"
		destinationID      = "destination123"
		abortDestinationID = "destination-abort-123" // second destination, aborted at the router
		sftpDestinationID  = "destination-sftp-123"  // async destination, whose workers prefetch
		writeKey           = "writekey123"

		numPartitions             = 4 // needs to be a power of 2 (e.g., 2, 4, 8, 16, ...)
		jobsPerPartitionPerSecond = 50
	)

	// distribute partitions across the 2 nodes equally
	initialMappings := partmap.PartitionIndexMapping{}
	var node0PartitionToMigrate, node1PartitionToMigrate int
	for i := range numPartitions {
		nodeIndex := i % 2
		switch nodeIndex {
		case 0:
			node0PartitionToMigrate = i
		case 1:
			node1PartitionToMigrate = i
		}
		initialMappings[partmap.PartitionIndex(i)] = partmap.NodeIndex(i % 2)
	}
	// setup docker pool
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)

	localIp := localip.GetLocalIP()

	// start 2 postgresql containers
	pg0, err := postgres.Setup(pool, t)
	require.NoError(t, err)

	pg1, err := postgres.Setup(pool, t)
	require.NoError(t, err)

	// start a transformer container
	tr, err := transformer.Setup(pool, t)
	require.NoError(t, err)

	// start an etcd container
	etcdResource, err := etcd.Setup(pool, t, etcd.WithBindIP(localIp))
	require.NoError(t, err)

	// put mappings in etcd
	wpmh := clustertest.NewWorkspacePartitionMappingHandler(etcdResource.Client, numPartitions, namespace, workspaceID)
	err = wpmh.SetWorkspacePartitionMappings(t.Context(), initialMappings)
	require.NoError(t, err)

	// start a test webhook that will verify event order based on userId
	wh := newTestWebhook(t)
	t.Cleanup(wh.Close)

	// the SFTP files are read back to verify event order based on userId
	sftpClient := newSFTPClient(t, sftpServer)
	sftpDir := path.Join("/tmp", t.Name()) // the destination writes to sftpDir/sftpDestinationID
	sftpDestination := backendconfigtest.NewDestinationBuilder("SFTP").
		WithID(sftpDestinationID).
		WithDefinitionConfigOption("transformAtV1", "none"). // events are uploaded as they are sent
		WithConfigOption("authMethod", "passwordAuth").
		WithConfigOption("username", sftpUser).
		WithConfigOption("password", sftpPassword).
		WithConfigOption("host", "localhost").
		WithConfigOption("port", strconv.Itoa(sftpServer.Port)).
		WithConfigOption("fileFormat", "json").
		WithConfigOption("filePath", sftpDir+"/{destinationID}/{jobRunID}{timestampInMS}.json").
		Build()
	sftpDestination.DestinationDefinition.DisplayName = "SFTP" // the processor tells the destination types of a source apart by display name

	// start a test backendconfig with 1 source connected to the webhook. When forking, add a
	// second destination on the same source that the router aborts (never delivered), so each
	// forked proc job carries two consumers and migration must move all pending consumers.
	sourceBuilder := backendconfigtest.NewSourceBuilder().
		WithWorkspaceID(workspaceID).
		WithID(sourceID).
		WithWriteKey(writeKey).
		WithConnection(
			backendconfigtest.NewDestinationBuilder("WEBHOOK").
				WithID(destinationID).
				WithConfigOption("webhookMethod", "POST").
				WithConfigOption("webhookUrl", wh.URL).
				Build()).
		WithConnection(sftpDestination)
	if forkDestinations {
		sourceBuilder = sourceBuilder.WithConnection(
			backendconfigtest.NewDestinationBuilder("WEBHOOK").
				WithID(abortDestinationID).
				WithConfigOption("webhookMethod", "POST").
				WithConfigOption("webhookUrl", "http://localhost:1234"). // aborted at the router, never delivered
				Build())
	}
	bc := backendconfigtest.NewBuilder().
		WithNamespace(namespace, backendconfigtest.NewConfigBuilder().
			WithWorkspaceID(workspaceID).
			WithSource(sourceBuilder.Build()).
			Build()).
		Build()

	bc.URL = strings.Replace(bc.URL, "127.0.0.1", localIp, 1) // replace localhost with local IP for docker containers to access

	// start rudder-orchestrator that will run the migration
	rudoResource, err := rudo.Setup(pool, t,
		rudo.WithBindIP(localIp),
		rudo.WithEtcdHosts(etcdResource.Hosts),
		rudo.WithGatewaySeparateService(false),
		rudo.WithReleaseName(namespace),
		rudo.WithPartitionCount(numPartitions),
		rudo.WithPollerBaseURL(bc.URL),
		rudo.WithWorkspaceNamespace(namespace),
		rudo.WithSrcRouterNodes([]string{"srcrouter"}),
		rudo.WithWorkspacePartitionGroups(1),
	)
	require.NoError(t, err)

	gw0Port, err := kithelper.GetFreePort() // for gateway node 0
	require.NoError(t, err)
	gw1Port, err := kithelper.GetFreePort() // for gateway node 1
	require.NoError(t, err)
	grpc0Port, err := kithelper.GetFreePort() // for grpc server node 0
	require.NoError(t, err)
	grpc1Port, err := kithelper.GetFreePort() // for grpc server node 1
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	g, ctx := errgroup.WithContext(ctx)

	// start 2 rudder-server nodes in embedded mode

	commonEnv := map[string]string{
		"APP_TYPE":                                        "embedded",
		"PartitionMigration.enabled":                      "true",
		"PartitionMigration.jobsDBFanoutEnabled":          strconv.FormatBool(jobsDBFanoutEnabled),
		"JobsDB.partitionCount":                           strconv.Itoa(numPartitions),
		"PROCESSOR_NODE_HOST_PATTERN":                     "proc-node-{index}.localhost",
		"PartitionMigration.failOnInvalidNodeHostPattern": "false",
		"Processor.DestinationIsolation.enabled":          "true", // migrate proc jobs too

		// let migrations do multiple small batches
		"PartitionMigration.Executor.BatchSize":         "100",
		"PartitionMigration.Executor.ChunkSize":         "10",
		"PartitionMigration.bufferFlushBatchSize":       "100",
		"PartitionMigration.bufferFlushMoveConcurrency": "2",
		"PartitionMigration.bufferWatchdogInterval":     "10s", // watch more frequently for surfacing potentials issues

		"ETCD_HOSTS":            etcdResource.Hosts[0],
		"DEST_TRANSFORM_URL":    tr.TransformerURL,
		"WORKSPACE_NAMESPACE":   namespace,
		"RELEASE_NAME":          namespace,
		"CONFIG_BACKEND_URL":    bc.URL,
		"HOSTED_SERVICE_SECRET": "123",   // random one
		"Warehouse.mode":        "off",   // turn off warehouse for simiplicity
		"enableStats":           "false", // disable stats for simplicity
		"RUDDER_TMPDIR":         t.TempDir(),
		"DEPLOYMENT_TYPE":       string(deployment.MultiTenantType), // we need etcd
		"archival.Enabled":      "false",                            // disable archival for simplicity

		// disable all live event debuggers for simplicity
		"DestinationDebugger.disableEventDeliveryStatusUploads":     "true",
		"SourceDebugger.disableEventUploads":                        "true",
		"TransformationDebugger.disableTransformationStatusUploads": "true",

		"AdminServer.enabled":                                      "false", // disable admin server for simplicity
		"Profiler.Enabled":                                         "false", // we don't need to specify a port if disabled
		"Router.readSleep":                                         "1s",
		"Processor.pingerSleep":                                    "1s",
		"Processor.readLoopSleep":                                  "1s",
		"Processor.maxLoopSleep":                                   "1s",
		"Router.eventOrderKeyThreshold":                            "0", // we need strict event ordering guarantees for this test
		"Router.noOfWorkers":                                       strconv.Itoa(numPartitions),
		"Router.Network.IncludeInstanceIdInHeader":                 "true", // for debugging in case of receiving out-of-order events
		"Router.jobIterator.maxQueries":                            "1",
		"PartitionMigration.Processor.SourceNode.readExcludeSleep": "15s", // sleep a bit less than the default one to speed up the test
		"PartitionMigration.SourceNode.inProgressPollSleep":        "1s",  // poll faster for test speed

		// we want to create multiple datasets during the test and ensure that migration works correctly with ds limits as well
		"JobsDB.maxDSSize":                      "200",
		"JobsDB.addNewDSLoopSleepDuration":      "1s",
		"JobsDB.dsLimit":                        "2",
		"JobsDB.refreshDSListLoopSleepDuration": "5s",

		// small SFTP files, so that its workers have a backlog and prefetch their next batches while partitions move
		"BatchRouter.SFTP.asyncWorker.prefetch": "true",
		"BatchRouter.maxPayloadSizeInBytes":     "4000",
		"BatchRouter.asyncUploadTimeout":        "1s",
	}
	if forkDestinations {
		// fork both destinations to the proc jobsdb (isolation already enabled above) so each
		// proc job carries two consumers; abort the second at the router so it is never delivered
		commonEnv["Processor.DestinationIsolation.enabledDestinations.all"] = "true"
		commonEnv["Router.toAbortDestinationIDs"] = abortDestinationID
	}
	rsBinaryPath := filepath.Join(t.TempDir(), "rudder-server-binary")
	rudderserver.BuildRudderServerBinary(t, "../../main.go", rsBinaryPath)
	node0Name := "proc-node-0"
	rudderserver.StartRudderServer(t, ctx, g, node0Name, rsBinaryPath, lo.Assign(commonEnv, map[string]string{
		"PROCESSOR_INDEX":                     "0",
		"HOSTNAME":                            node0Name,
		"INSTANCE_ID":                         node0Name,
		"PartitionMigration.Grpc.Server.Port": strconv.Itoa(grpc0Port),
		"PartitionMigration.Grpc.Server.TargetPort": strconv.Itoa(grpc1Port),
		"DB.host":         pg0.Host,
		"DB.port":         pg0.Port,
		"DB.user":         pg0.User,
		"DB.password":     pg0.Password,
		"DB.name":         pg0.Database,
		"Gateway.webPort": strconv.Itoa(gw0Port),
	}))
	health.WaitUntilReady(ctx, t,
		fmt.Sprintf("http://localhost:%d/health", gw0Port),
		20*time.Second,
		100*time.Millisecond,
		t.Name(),
	)

	node1Name := "proc-node-1"
	rudderserver.StartRudderServer(t, ctx, g, node1Name, rsBinaryPath, lo.Assign(commonEnv, map[string]string{
		"PROCESSOR_INDEX":                     "1",
		"HOSTNAME":                            node1Name,
		"INSTANCE_ID":                         node1Name,
		"PartitionMigration.Grpc.Server.Port": strconv.Itoa(grpc1Port),
		"PartitionMigration.Grpc.Server.TargetPort": strconv.Itoa(grpc0Port),
		"DB.host":         pg1.Host,
		"DB.port":         pg1.Port,
		"DB.user":         pg1.User,
		"DB.password":     pg1.Password,
		"DB.name":         pg1.Database,
		"Gateway.webPort": strconv.Itoa(gw1Port),
	}))
	health.WaitUntilReady(ctx, t,
		fmt.Sprintf("http://localhost:%d/health", gw1Port),
		20*time.Second,
		100*time.Millisecond,
		t.Name(),
	)

	var backendUrls []string
	backendUrls = append(backendUrls, "http://127.0.0.1:"+strconv.Itoa(gw0Port))
	backendUrls = append(backendUrls, "http://127.0.0.1:"+strconv.Itoa(gw1Port))

	// start a routing proxy with 2 backends and relevant initial partition mappings
	routingProxy := clustertest.NewRoutingProxy(t, numPartitions, initialMappings, backendUrls...)
	defer routingProxy.Close()

	// start a gateway client that will send requests to the routing proxy
	gwClient := startGatewayClient(ctx, g, gatewayClientConfig{
		url:                       routingProxy.URL,
		writeKey:                  writeKey,
		numPartitions:             numPartitions,
		jobsPerPartitionPerSecond: jobsPerPartitionPerSecond,
	}, t)
	defer func() { _ = gwClient.Stop() }()

	// wait for some time to let events flow
	time.Sleep(10 * time.Second)

	if forkDestinations {
		// the fan-out siphon must be active: forked jobs land in the proc jobsdb of some node,
		// giving partition migration multi-consumer proc jobs to move
		require.Eventually(t, func() bool {
			return procJobsCount(t, pg0.DB)+procJobsCount(t, pg1.DB) > 0
		}, 30*time.Second, 500*time.Millisecond, "forked jobs should appear in the proc jobsdb")
	}

	var srcRouterAcks []string
	err = rudoacker.NewSrcrouterAcker(ctx, g, etcdResource.Client, namespace, []string{"srcrouter"}).
		WithEventListener(func(key string, value etcdtypes.ReloadSrcRouterCommand) {
			// get new mappings and set them
			newMappings, err := wpmh.GetWorkspacePartitionMappings(ctx)
			require.NoError(t, err, "getting new partition mappings should not produce an error")
			t.Logf("testscenario: received reload command for key %s with new mappings: %+v", key, newMappings)
			routingProxy.SetPartitionMappings(newMappings)
		}).
		WithAckListener(func(ackKey string) {
			srcRouterAcks = append(srcRouterAcks, ackKey)
		}).
		Start()
	require.NoError(t, err)
	// create the migration
	start := time.Now()
	_, err = rudoResource.CreateMigration(ctx, []rudo.WorkspaceMigration{{
		WorkspaceID: workspaceID,
		Migrations: []rudo.Migration{
			// move a partition from node 0 to node 1
			{Src: rudo.Src{ServerID: 0, PartitionIdxs: []int{node0PartitionToMigrate}}, Dst: rudo.Dst{ServerID: 1}},
			// move a partition from node 1 to node 0
			{Src: rudo.Src{ServerID: 1, PartitionIdxs: []int{node1PartitionToMigrate}}, Dst: rudo.Dst{ServerID: 0}},
		},
	}})
	require.NoError(t, err)
	// wait for migration to complete
	require.Eventually(t, func() bool {
		migrations, err := rudoResource.ListMigrations(ctx)
		require.NoError(t, err)
		return len(migrations) == 0
	}, 2*time.Minute, 1*time.Second, "migration should complete within the timeout")
	require.NoError(t, err, "migration should complete without error")
	t.Logf("testscenario: migration completed in %s", time.Since(start))

	// after migration is done, wait for some more time to let events flow on the other side as well
	time.Sleep(2 * time.Second)
	require.NoError(t, ctx.Err())

	// stop the gateway client
	err = gwClient.Stop()
	require.NoError(t, err, "stopping gateway client should not produce an error")

	// wait until all sent events are received by the webhook or context timeout occurs
	require.Eventually(t, func() bool {
		totalReceived := wh.totalEvents.Load()
		t.Logf("testscenario: total Sent: %d, total received: %d", gwClient.GetTotalSent(), totalReceived)
		require.LessOrEqualf(t, totalReceived, gwClient.GetTotalSent(), "received should be less or equal than sent")
		return totalReceived == gwClient.GetTotalSent()
	}, 2*time.Minute, 1*time.Second, "all sent events should be received by the webhook")

	require.NoError(t, ctx.Err(), "context should not have been cancelled or timed out")
	require.EqualValuesf(t, 0, wh.outOfOrderCount.Load(), "there should be no out of order events: %+v", wh.outOfOrderEvents)

	// wait until all sent events are in the SFTP files, then verify that each user's events are there once, in upload order
	var sftpFiles []sftpFile
	var sftpEvents map[string][]int
	require.Eventually(t, func() bool {
		sftpFiles = readSFTPFiles(t, sftpClient, path.Join(sftpDir, sftpDestinationID))
		sftpEvents = sftpEventIndexes(sftpFiles)
		received := lo.SumBy(lo.Values(sftpEvents), func(indexes []int) int { return len(indexes) })
		t.Logf("testscenario: total sent: %d, total in SFTP files: %d", gwClient.GetTotalSent(), received)
		return int64(received) >= gwClient.GetTotalSent()
	}, 2*time.Minute, 2*time.Second, "all sent events should be in the SFTP files")
	require.Len(t, sftpEvents, numPartitions)
	for user, indexes := range sftpEvents {
		require.Equal(t, lo.Range(len(indexes)), indexes, "the events of %s are in the SFTP files once each, in order", user)
	}
	require.EqualValues(t, gwClient.GetTotalSent(), lo.SumBy(lo.Values(sftpEvents), func(indexes []int) int { return len(indexes) }))
	fullUploads := sftpFullUploads(sftpFiles, time.Second) // BatchRouter.asyncUploadTimeout
	t.Logf("testscenario: %d SFTP files, %d of them full", len(sftpFiles), fullUploads)
	require.Greater(t, fullUploads, len(sftpFiles)/2, "most SFTP uploads should be full, so that the workers prefetch")
	prefixes := map[string]map[string]bool{} // user -> prefixes of the files with their events
	for _, f := range sftpFiles {
		for _, e := range f.events {
			prefixes[e.user] = lo.Assign(prefixes[e.user], map[string]bool{f.prefix: true})
		}
	}
	movedUsers := lo.PickBy(prefixes, func(_ string, p map[string]bool) bool { return len(p) > 1 })
	t.Logf("testscenario: users whose events both nodes uploaded: %v", lo.Keys(movedUsers))
	require.Len(t, movedUsers, 2, "the users of the migrated partitions should have files from both nodes")
	cancel() // cancel the main test context to stop all servers
	require.NoError(t, g.Wait(), "all goroutines should complete without error")
	require.Len(t, srcRouterAcks, 1)
}
