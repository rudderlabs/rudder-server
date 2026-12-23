package warehouse

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	kithelper "github.com/rudderlabs/rudder-go-kit/testhelper"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"

	"github.com/rudderlabs/rudder-server/admin"
	"github.com/rudderlabs/rudder-server/app"
	bcConfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/enterprise/reporting"
	mocksApp "github.com/rudderlabs/rudder-server/mocks/app"
	mocksBackendConfig "github.com/rudderlabs/rudder-server/mocks/backend-config"
	proto "github.com/rudderlabs/rudder-server/proto/warehouse"
	migrator "github.com/rudderlabs/rudder-server/services/sql-migrator"
	"github.com/rudderlabs/rudder-server/testhelper/backendconfigtest"
	"github.com/rudderlabs/rudder-server/testhelper/health"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/pubsub"
	"github.com/rudderlabs/rudder-server/utils/types"
	"github.com/rudderlabs/rudder-server/warehouse/internal/mode"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// reportingSpy is a reporting feature that hands out itself as the reporting instance and counts Stop calls
type reportingSpy struct {
	reporting.NOOP
	stops atomic.Int32
}

func (s *reportingSpy) Setup(context.Context, *config.Config, bcConfig.BackendConfig) types.Reporting {
	return s
}

func (s *reportingSpy) Stop() { s.stops.Add(1) }

// emptyBackendConfig delivers one config without workspaces, whereas NOOP never delivers any.
type emptyBackendConfig struct{ bcConfig.NOOP }

func (*emptyBackendConfig) Subscribe(ctx context.Context, topic bcConfig.Topic) pubsub.DataChannel {
	return backendconfigtest.NewStaticLibrary(map[string]bcConfig.ConfigT{}).Subscribe(ctx, topic)
}

func TestApp(t *testing.T) {
	admin.Init()
	misc.Init()

	const (
		workspaceID              = "test_workspace_id"
		sourceID                 = "test_source_id"
		destinationID            = "test_destination_id"
		unsupportedWorkspaceID   = "unsupported_test_workspace_id"
		unsupportedSourceID      = "unsupported_test_source_id"
		unsupportedDestinationID = "unsupported_test_destination_id"
	)

	pool, err := dockertest.NewPool("")
	require.NoError(t, err)

	report := &reportingSpy{}

	mockCtrl := gomock.NewController(t)
	defer mockCtrl.Finish()

	mockApp := mocksApp.NewMockApp(mockCtrl)
	mockApp.EXPECT().Features().Return(&app.Features{
		Reporting: report,
	}).AnyTimes()
	mockApp.EXPECT().Options().Return(&app.Options{}).AnyTimes()

	t.Run("Serving HTTP", func(t *testing.T) {
		testCases := []struct {
			name          string
			warehouseMode string
		}{
			{
				name:          "master",
				warehouseMode: config.MasterMode,
			},
			{
				name:          "master and slave",
				warehouseMode: config.MasterSlaveMode,
			},
			{
				name:          "slave",
				warehouseMode: config.SlaveMode,
			},
		}

		for _, tc := range testCases {
			subTestCases := []struct {
				name        string
				runningMode string
			}{
				{
					name:        "running mode",
					runningMode: "",
				},
				{
					name:        "degraded mode",
					runningMode: mode.DegradedMode,
				},
			}

			for _, subTC := range subTestCases {
				t.Run(tc.name+" with "+subTC.name, func(t *testing.T) {
					pgResource, err := postgres.Setup(pool, t)
					require.NoError(t, err)

					err = (&migrator.Migrator{
						Handle:          pgResource.DB,
						MigrationsTable: "pg_notifier_queue_migrations",
					}).Migrate("pg_notifier_queue")
					require.NoError(t, err)

					webPort, err := kithelper.GetFreePort()
					require.NoError(t, err)

					ctx, stopServer := context.WithCancel(context.Background())

					c := config.New()
					c.Set("WAREHOUSE_JOBS_DB_HOST", pgResource.Host)
					c.Set("WAREHOUSE_JOBS_DB_PORT", pgResource.Port)
					c.Set("WAREHOUSE_JOBS_DB_USER", pgResource.User)
					c.Set("WAREHOUSE_JOBS_DB_PASSWORD", pgResource.Password)
					c.Set("WAREHOUSE_JOBS_DB_DB_NAME", pgResource.Database)
					c.Set("Warehouse.mode", tc.warehouseMode)
					c.Set("Warehouse.runningMode", subTC.runningMode)
					c.Set("Warehouse.webPort", webPort)

					a := New(mockApp, c, logger.NOP, stats.NOP, &emptyBackendConfig{}, filemanager.New)
					err = a.Setup(ctx)
					require.NoError(t, err)

					stops := report.stops.Load()
					g, gCtx := errgroup.WithContext(ctx)
					g.Go(func() error {
						return a.Run(gCtx)
					})
					g.Go(func() error {
						defer stopServer()
						health.WaitUntilReady(ctx, t, fmt.Sprintf("http://localhost:%d/health", webPort), time.Second*10, time.Millisecond*100, t.Name())
						return nil
					})
					require.NoError(t, g.Wait())
					require.Equal(t, stops, report.stops.Load(), "reporting is shared with rudder core, which may still report")
				})
			}
		}
	})
	t.Run("Serving GRPC", func(t *testing.T) {
		pgResource, err := postgres.Setup(pool, t)
		require.NoError(t, err)

		webPort, err := kithelper.GetFreePort()
		require.NoError(t, err)
		tcpPort, err := kithelper.GetFreePort()
		require.NoError(t, err)

		c := config.New()
		c.Set("WAREHOUSE_JOBS_DB_HOST", pgResource.Host)
		c.Set("WAREHOUSE_JOBS_DB_PORT", pgResource.Port)
		c.Set("WAREHOUSE_JOBS_DB_USER", pgResource.User)
		c.Set("WAREHOUSE_JOBS_DB_PASSWORD", pgResource.Password)
		c.Set("WAREHOUSE_JOBS_DB_DB_NAME", pgResource.Database)
		c.Set("Warehouse.mode", config.MasterMode)
		c.Set("Warehouse.webPort", webPort)
		c.Set("CP_ROUTER_USE_TLS", false)

		mockBackendConfig := mocksBackendConfig.NewMockBackendConfig(mockCtrl)
		mockBackendConfig.EXPECT().WaitForConfig(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
			return nil
		}).AnyTimes()
		mockBackendConfig.EXPECT().Identity().Return(nil)
		mockBackendConfig.EXPECT().Subscribe(gomock.Any(), bcConfig.TopicBackendConfig).DoAndReturn(func(ctx context.Context, topic bcConfig.Topic) pubsub.DataChannel {
			ch := make(chan pubsub.DataEvent, 1)
			ch <- pubsub.DataEvent{
				Data: map[string]bcConfig.ConfigT{
					workspaceID: {
						ConnectionFlags: bcConfig.ConnectionFlags{
							URL: fmt.Sprintf("localhost:%d", tcpPort),
							Services: map[string]bool{
								"warehouse": true,
							},
						},
					},
				},
				Topic: string(bcConfig.TopicBackendConfig),
			}
			close(ch)
			return ch
		}).AnyTimes()

		ctx, stopServer := context.WithCancel(context.Background())
		defer stopServer()

		a := New(mockApp, c, logger.NOP, stats.NOP, mockBackendConfig, filemanager.New)
		require.NoError(t, a.Setup(ctx))

		serverDone := make(chan struct{})
		go func() {
			defer close(serverDone)
			require.NoError(t, a.Run(ctx))
		}()
		defer func() {
			stopServer()
			<-serverDone
		}()

		listener, err := net.Listen("tcp", ":"+strconv.Itoa(tcpPort))
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close() })

		tcpConn, err := listener.Accept()
		require.NoError(t, err)
		t.Cleanup(func() { _ = tcpConn.Close() })

		session, err := yamux.Client(tcpConn, yamux.DefaultConfig())
		require.NoError(t, err)
		t.Cleanup(func() { _ = session.Close() })

		grpcConn, err := grpc.NewClient(
			fmt.Sprintf("localhost:%d", tcpPort),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context context.Context, target string) (net.Conn, error) {
				return session.Open()
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = grpcConn.Close() })

		grpcClient := proto.NewWarehouseClient(grpcConn)

		healthCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		ticker := time.NewTicker(100 * time.Millisecond)

		for {
			select {
			case <-healthCtx.Done():
				require.NoError(t, healthCtx.Err(), "Could not get health within timeout")
			case <-ticker.C:
				if healthResponse, err := grpcClient.GetHealth(healthCtx, &emptypb.Empty{}); err != nil {
					t.Logf("Health response error: %v", err)
					continue
				} else if healthResponse == nil {
					t.Logf("Health response is nil")
					continue
				} else if !healthResponse.GetValue() {
					t.Log("Health response is not healthy")
					continue
				} else {
					return // test done
				}
			}
		}
	})
	t.Run("incompatible postgres", func(t *testing.T) {
		pgResource, err := postgres.Setup(pool, t, postgres.WithTag("9-alpine"))
		require.NoError(t, err)

		c := config.New()
		c.Set("WAREHOUSE_JOBS_DB_HOST", pgResource.Host)
		c.Set("WAREHOUSE_JOBS_DB_PORT", pgResource.Port)
		c.Set("WAREHOUSE_JOBS_DB_USER", pgResource.User)
		c.Set("WAREHOUSE_JOBS_DB_PASSWORD", pgResource.Password)
		c.Set("WAREHOUSE_JOBS_DB_DB_NAME", pgResource.Database)

		a := New(mockApp, c, logger.NOP, stats.NOP, &bcConfig.NOOP{}, filemanager.New)
		err = a.Setup(context.Background())
		require.EqualError(t, err, "setting up database: warehouse Service needs postgres version >= 10. Exiting")
	})
	t.Run("postgres down", func(t *testing.T) {
		c := config.New()
		c.Set("WAREHOUSE_JOBS_DB_HOST", "localhost")
		c.Set("WAREHOUSE_JOBS_DB_PORT", "5432")
		c.Set("WAREHOUSE_JOBS_DB_USER", "ubuntu")
		c.Set("WAREHOUSE_JOBS_DB_PASSWORD", "ubuntu")
		c.Set("WAREHOUSE_JOBS_DB_DB_NAME", "ubuntu")

		a := New(mockApp, c, logger.NOP, stats.NOP, &bcConfig.NOOP{}, filemanager.New)
		err = a.Setup(context.Background())
		require.ErrorContains(t, err, "setting up database: could not check compatibility:")
	})
	t.Run("without warehouse env vars", func(t *testing.T) {
		pgResource, err := postgres.Setup(pool, t)
		require.NoError(t, err)

		c := config.New()
		c.Set("DB.host", pgResource.Host)
		c.Set("DB.port", pgResource.Port)
		c.Set("DB.user", pgResource.User)
		c.Set("DB.password", pgResource.Password)
		c.Set("DB.name", pgResource.Database)

		a := New(mockApp, c, logger.NOP, stats.NOP, &bcConfig.NOOP{}, filemanager.New)
		err = a.Setup(context.Background())
		require.NoError(t, err)
	})
	t.Run("monitor routers", func(t *testing.T) {
		pgResource, err := postgres.Setup(pool, t)
		require.NoError(t, err)

		webPort, err := kithelper.GetFreePort()
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())

		c := config.New()
		c.Set("WAREHOUSE_JOBS_DB_HOST", pgResource.Host)
		c.Set("WAREHOUSE_JOBS_DB_PORT", pgResource.Port)
		c.Set("WAREHOUSE_JOBS_DB_USER", pgResource.User)
		c.Set("WAREHOUSE_JOBS_DB_PASSWORD", pgResource.Password)
		c.Set("WAREHOUSE_JOBS_DB_DB_NAME", pgResource.Database)
		c.Set("Warehouse.mode", config.MasterMode)
		c.Set("Warehouse.webPort", webPort)

		mockBackendConfig := mocksBackendConfig.NewMockBackendConfig(mockCtrl)
		mockBackendConfig.EXPECT().WaitForConfig(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
			return nil
		}).AnyTimes()
		mockBackendConfig.EXPECT().Identity().Return(nil)
		mockBackendConfig.EXPECT().Subscribe(gomock.Any(), bcConfig.TopicBackendConfig).DoAndReturn(func(ctx context.Context, topic bcConfig.Topic) pubsub.DataChannel {
			ch := make(chan pubsub.DataEvent, 1)
			ch <- pubsub.DataEvent{
				Data: map[string]bcConfig.ConfigT{
					workspaceID: {
						WorkspaceID: workspaceID,
						Sources: []bcConfig.SourceT{
							{
								ID:      sourceID,
								Enabled: true,
								Destinations: []bcConfig.DestinationT{
									{
										ID:      destinationID,
										Enabled: true,
										DestinationDefinition: bcConfig.DestinationDefinitionT{
											Name: whutils.POSTGRES,
										},
									},
									{
										ID:      destinationID,
										Enabled: true,
										DestinationDefinition: bcConfig.DestinationDefinitionT{
											Name: whutils.POSTGRES,
										},
									},
								},
							},
						},
					},
					unsupportedWorkspaceID: {
						WorkspaceID: unsupportedWorkspaceID,
						Sources: []bcConfig.SourceT{
							{
								ID:      unsupportedSourceID,
								Enabled: true,
								Destinations: []bcConfig.DestinationT{
									{
										ID:      unsupportedDestinationID,
										Enabled: true,
										DestinationDefinition: bcConfig.DestinationDefinitionT{
											Name: "unknown_destination_type",
										},
									},
								},
							},
						},
					},
				},
				Topic: string(bcConfig.TopicBackendConfig),
			}
			close(ch)
			return ch
		}).AnyTimes()

		a := New(mockApp, c, logger.NOP, stats.NOP, mockBackendConfig, filemanager.New)
		require.NoError(t, a.Setup(ctx))
		cancel()
		// Cancellation can close WatchConfig before the initial snapshot starts a
		// router. In that case there is no router error to return.
		if err := a.monitorDestRouters(ctx); err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}
	})
	t.Run("rudder core recovery mode", func(t *testing.T) {
		t.Run("stand alone", func(t *testing.T) {
			pgResource, err := postgres.Setup(pool, t)
			require.NoError(t, err)

			webPort, err := kithelper.GetFreePort()
			require.NoError(t, err)

			ctx, stopServer := context.WithCancel(context.Background())

			c := config.New()
			c.Set("WAREHOUSE_JOBS_DB_HOST", pgResource.Host)
			c.Set("WAREHOUSE_JOBS_DB_PORT", pgResource.Port)
			c.Set("WAREHOUSE_JOBS_DB_USER", pgResource.User)
			c.Set("WAREHOUSE_JOBS_DB_PASSWORD", pgResource.Password)
			c.Set("WAREHOUSE_JOBS_DB_DB_NAME", pgResource.Database)
			c.Set("Warehouse.mode", config.MasterMode)
			c.Set("Warehouse.webPort", webPort)

			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			a := New(mockApp, c, logger.NOP, stats.NOP, &emptyBackendConfig{}, filemanager.New)
			err = a.Setup(ctx)
			require.NoError(t, err)

			g, gCtx := errgroup.WithContext(ctx)
			g.Go(func() error {
				return a.Run(gCtx)
			})
			g.Go(func() error {
				defer stopServer()
				health.WaitUntilReady(ctx, t, fmt.Sprintf("http://localhost:%d/health", webPort), time.Second*10, time.Millisecond*100, t.Name())
				return nil
			})
			require.NoError(t, g.Wait())
		})
	})
}
