package reporting

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	mocksBackendConfig "github.com/rudderlabs/rudder-server/mocks/backend-config"
	"github.com/rudderlabs/rudder-server/utils/pubsub"
	. "github.com/rudderlabs/rudder-server/utils/tx" //nolint:staticcheck
	"github.com/rudderlabs/rudder-server/utils/types"
)

func TestFeatureSetup(t *testing.T) {
	logger.Reset()
	config := config.New()

	f := &Factory{
		EnterpriseToken: "dummy-token",
	}
	instanceA := f.Setup(context.Background(), config, &backendconfig.NOOP{})
	instanceB := f.instance

	instanceC := f.Setup(context.Background(), config, &backendconfig.NOOP{})
	instanceD := f.instance

	require.Equal(t, instanceA, instanceB)
	require.Equal(t, instanceB, instanceC)
	require.Equal(t, instanceC, instanceD)

	f = &Factory{}
	instanceE := f.Setup(context.Background(), config, &backendconfig.NOOP{})
	instanceF := f.instance
	require.Equal(t, instanceE, instanceF)
	require.NotEqual(t, instanceE, backendconfig.NOOP{})
}

func TestFactoryStop(t *testing.T) {
	t.Run("without setup", func(t *testing.T) {
		(&Factory{}).Stop()
	})

	t.Run("stops the instance that every setup caller shares", func(t *testing.T) {
		t.Setenv("RSERVER_REPORTING_ENABLED", "true")
		t.Setenv("RSERVER_REPORTING_ERROR_REPORTING_ENABLED", "false")
		t.Setenv("RSERVER_REPORTING_ERROR_INDEX_REPORTING_ENABLED", "false")
		const (
			workspaceID = "test-workspace-id"
			sourceID    = "test-source-id"
		)

		ps := &pubsub.PublishSubscriber{}
		bc := newPubSubBackendConfig(t, ps)
		f := &Factory{EnterpriseToken: "dummy-token", Log: logger.NOP}
		core := f.Setup(context.Background(), config.New(), bc)
		require.Same(t, core, f.Setup(context.Background(), config.New(), bc))
		cs := mediatorConfigSubscriber(t, core.(*Mediator))

		f.Stop()
		ps.Publish(string(backendconfig.TopicBackendConfig), map[string]backendconfig.ConfigT{
			workspaceID: {WorkspaceID: workspaceID, Sources: []backendconfig.SourceT{{ID: sourceID, Enabled: true}}},
		})
		require.Never(t, func() bool {
			return cs.WorkspaceIDFromSource(sourceID) != ""
		}, 200*time.Millisecond, 10*time.Millisecond, "the config subscriber runs after Stop")
	})
}

// TestMediatorConcurrentDatabaseSyncers runs the syncers of rudder core and the warehouse side by side, as
// a process with an embedded warehouse does, with syncers that return right away.
func TestMediatorConcurrentDatabaseSyncers(t *testing.T) {
	med := NewReportingMediator(context.Background(), config.New(), logger.NOP, "", &backendconfig.NOOP{})
	defer med.Stop()
	for range 100 {
		var wg sync.WaitGroup
		for _, label := range []string{types.CoreReportingLabel, types.WarehouseReportingLabel} {
			wg.Go(func() {
				med.DatabaseSyncer(types.SyncerConfig{Label: label})()
			})
		}
		wg.Wait()
	}
}

func TestSetupForDelegates(t *testing.T) {
	logger.Reset()
	config := config.New()

	pool, err := dockertest.NewPool("")
	require.NoError(t, err)

	postgresContainer, err := postgres.Setup(pool, t)
	require.NoError(t, err)

	config.Set("DB.host", postgresContainer.Host)
	config.Set("DB.port", postgresContainer.Port)
	config.Set("DB.user", postgresContainer.User)
	config.Set("DB.name", postgresContainer.Database)
	config.Set("DB.password", postgresContainer.Password)

	testCases := []struct {
		reportingEnabled           bool
		errorReportingEnabled      bool
		enterpriseTokenExists      bool
		errorIndexReportingEnabled bool
		expectedDelegates          int
	}{
		{
			reportingEnabled:           false,
			errorReportingEnabled:      true,
			enterpriseTokenExists:      true,
			errorIndexReportingEnabled: false,
			expectedDelegates:          0,
		},
		{
			reportingEnabled:           true,
			errorReportingEnabled:      false,
			enterpriseTokenExists:      true,
			errorIndexReportingEnabled: false,
			expectedDelegates:          2,
		},
		{
			reportingEnabled:           true,
			errorReportingEnabled:      true,
			enterpriseTokenExists:      true,
			errorIndexReportingEnabled: false,
			expectedDelegates:          3,
		},
		{
			reportingEnabled:           true,
			errorReportingEnabled:      true,
			enterpriseTokenExists:      true,
			errorIndexReportingEnabled: true,
			expectedDelegates:          4,
		},
		{
			reportingEnabled:           true,
			errorReportingEnabled:      true,
			enterpriseTokenExists:      false,
			errorIndexReportingEnabled: false,
			expectedDelegates:          0,
		},
	}

	for _, tc := range testCases {
		testCaseName := fmt.Sprintf("should be NOOP for error-reporting, when reportingEnabled=%v, errorReportingEnabled=%v, errorIndexReportingEnabled=%v, enterpriseToken exists(%v)",
			tc.reportingEnabled,
			tc.errorReportingEnabled,
			tc.errorIndexReportingEnabled,
			tc.enterpriseTokenExists,
		)
		t.Run(testCaseName, func(t *testing.T) {
			t.Setenv("RSERVER_REPORTING_ENABLED", strconv.FormatBool(tc.reportingEnabled))
			t.Setenv("RSERVER_REPORTING_ERROR_REPORTING_ENABLED", strconv.FormatBool(tc.errorReportingEnabled))
			t.Setenv("RSERVER_REPORTING_ERROR_INDEX_REPORTING_ENABLED", strconv.FormatBool(tc.errorIndexReportingEnabled))

			f := &Factory{}
			if tc.enterpriseTokenExists {
				f = &Factory{
					EnterpriseToken: "dummy-token",
				}
			}
			med := NewReportingMediator(context.Background(), config, logger.NOP, f.EnterpriseToken, &backendconfig.NOOP{})
			require.Len(t, med.reporters, tc.expectedDelegates)
		})

	}
}

// newPubSubBackendConfig returns a backend config that delivers what is published on ps to its subscribers,
// like the real backend config does.
func newPubSubBackendConfig(t *testing.T, ps *pubsub.PublishSubscriber) backendconfig.BackendConfig {
	t.Helper()
	bc := mocksBackendConfig.NewMockBackendConfig(gomock.NewController(t))
	bc.EXPECT().Subscribe(gomock.Any(), backendconfig.TopicBackendConfig).DoAndReturn(func(ctx context.Context, topic backendconfig.Topic) pubsub.DataChannel {
		return ps.Subscribe(ctx, string(topic))
	}).AnyTimes()
	return bc
}

func mediatorConfigSubscriber(t *testing.T, med *Mediator) *configSubscriber {
	t.Helper()
	for _, reporter := range med.reporters {
		if r, ok := reporter.(*DefaultReporter); ok {
			return r.configSubscriber
		}
	}
	t.Fatal("mediator has no default reporter")
	return nil
}

func TestMediatorConfigSubscriber(t *testing.T) {
	t.Setenv("RSERVER_REPORTING_ENABLED", "true")
	t.Setenv("RSERVER_REPORTING_ERROR_REPORTING_ENABLED", "false")
	t.Setenv("RSERVER_REPORTING_ERROR_INDEX_REPORTING_ENABLED", "false")

	const (
		workspaceID = "test-workspace-id"
		sourceID    = "test-source-id"
	)
	backendConfigData := map[string]backendconfig.ConfigT{
		workspaceID: {
			WorkspaceID: workspaceID,
			Sources:     []backendconfig.SourceT{{ID: sourceID, Enabled: true}},
		},
	}
	// waitReleased returns a channel that is closed once cs.Wait returns
	waitReleased := func(cs *configSubscriber) <-chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			cs.Wait()
		}()
		return done
	}

	t.Run("parent context ends before the first config", func(t *testing.T) {
		ps := &pubsub.PublishSubscriber{}
		ctx, cancel := context.WithCancel(context.Background())
		med := NewReportingMediator(ctx, config.New(), logger.NOP, "dummy-token", newPubSubBackendConfig(t, ps))
		defer med.Stop()
		cs := mediatorConfigSubscriber(t, med)

		cancel()
		// gives a subscriber that ends with the parent context the time to end before the config is published
		select {
		case <-waitReleased(cs):
		case <-time.After(200 * time.Millisecond):
		}
		ps.Publish(string(backendconfig.TopicBackendConfig), backendConfigData)

		require.Equal(t, workspaceID, cs.WorkspaceIDFromSource(sourceID))
	})

	t.Run("parent context ended before setup", func(t *testing.T) {
		ps := &pubsub.PublishSubscriber{}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		med := NewReportingMediator(ctx, config.New(), logger.NOP, "dummy-token", newPubSubBackendConfig(t, ps))
		defer med.Stop()
		cs := mediatorConfigSubscriber(t, med)

		ps.Publish(string(backendconfig.TopicBackendConfig), backendConfigData)

		require.Equal(t, workspaceID, cs.WorkspaceIDFromSource(sourceID))
	})

	t.Run("stop without any config releases wait", func(t *testing.T) {
		pool, err := dockertest.NewPool("")
		require.NoError(t, err)
		postgresContainer, err := postgres.Setup(pool, t)
		require.NoError(t, err)

		for _, cancelParent := range []bool{false, true} {
			t.Run(fmt.Sprintf("parent context ended: %t", cancelParent), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				med := NewReportingMediator(ctx, config.New(), logger.NOP, "dummy-token", newPubSubBackendConfig(t, &pubsub.PublishSubscriber{}))
				cs := mediatorConfigSubscriber(t, med)
				released := waitReleased(cs)
				// the reporter's sync loop waits for the first config, and Stop waits for the loop
				med.DatabaseSyncer(types.SyncerConfig{ConnInfo: postgresContainer.DBDsn, Label: types.WarehouseReportingLabel})()
				if cancelParent {
					cancel()
				}

				stopped := make(chan struct{})
				go func() {
					defer close(stopped)
					med.Stop()
				}()
				select {
				case <-stopped:
				case <-time.After(10 * time.Second):
					t.Fatal("Stop did not return")
				}
				select {
				case <-released:
				case <-time.After(10 * time.Second):
					t.Fatal("Wait was not released")
				}
				require.Empty(t, cs.WorkspaceIDFromSource(sourceID))
			})
		}
	})
}

// TestMediatorErrorIndexAfterShutdownStarts follows a process that receives its first backend config after
// shutdown started: the parent context ends, then the config arrives, then a component that is still
// draining reports a failed message.
func TestMediatorErrorIndexAfterShutdownStarts(t *testing.T) {
	t.Setenv("RSERVER_REPORTING_ENABLED", "true")
	t.Setenv("RSERVER_REPORTING_ERROR_REPORTING_ENABLED", "false")
	t.Setenv("RSERVER_REPORTING_ERROR_INDEX_REPORTING_ENABLED", "true")

	const (
		workspaceID   = "test-workspace-id"
		sourceID      = "test-source-id"
		destinationID = "test-destination-id"
	)

	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	postgresContainer, err := postgres.Setup(pool, t)
	require.NoError(t, err)

	ps := &pubsub.PublishSubscriber{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	med := NewReportingMediator(ctx, config.New(), logger.NOP, "dummy-token", newPubSubBackendConfig(t, ps))
	syncer := med.DatabaseSyncer(types.SyncerConfig{ConnInfo: postgresContainer.DBDsn})
	syncerDone := make(chan struct{})
	go func() {
		defer close(syncerDone)
		syncer()
	}()
	cancel()
	select {
	case <-syncerDone:
	case <-time.After(10 * time.Second):
		t.Fatal("syncer did not return after the parent context ended")
	}

	ps.Publish(string(backendconfig.TopicBackendConfig), map[string]backendconfig.ConfigT{
		workspaceID: {
			WorkspaceID: workspaceID,
			Sources: []backendconfig.SourceT{{
				ID:      sourceID,
				Enabled: true,
				Destinations: []backendconfig.DestinationT{{
					ID:                    destinationID,
					Enabled:               true,
					DestinationDefinition: backendconfig.DestinationDefinitionT{ID: "test-destination-definition-id", Name: "WEBHOOK"},
				}},
			}},
		},
	})

	sqlTx, err := postgresContainer.DB.Begin()
	require.NoError(t, err)
	tx := &Tx{Tx: sqlTx}
	require.NoError(t, med.Report(context.Background(), []*types.PUReportedMetric{{
		SourceID: sourceID, DestinationID: destinationID,
		PU: "router", TerminalPU: true,
		StatusDetail: &types.StatusDetail{
			Status:         "aborted",
			Count:          1,
			StatusCode:     400,
			EventName:      "test-event-name",
			EventType:      "track",
			FailedMessages: []*types.FailedMessage{{MessageID: "test-message-id", ReceivedAt: time.Now()}},
		},
	}}, tx))
	require.NoError(t, tx.Commit())

	var workspaces []string
	rows, err := postgresContainer.DB.Query(`SELECT workspace_id FROM err_idx_jobs_1`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var w string
		require.NoError(t, rows.Scan(&w))
		workspaces = append(workspaces, w)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{workspaceID}, workspaces)

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		med.Stop()
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("Stop did not return")
	}
}
