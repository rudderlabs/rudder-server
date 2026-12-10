package batchrouter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	mocksBackendConfig "github.com/rudderlabs/rudder-server/mocks/backend-config"
	asynccommon "github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	oauthv2 "github.com/rudderlabs/rudder-server/services/oauth/v2"
	"github.com/rudderlabs/rudder-server/utils/pubsub"
)

func testAsyncDestination(revisionID string) backendconfig.DestinationT {
	return backendconfig.DestinationT{
		ID:         "destinationID",
		Name:       "Eloqua",
		RevisionID: revisionID,
		DestinationDefinition: backendconfig.DestinationDefinitionT{
			Name: "ELOQUA",
		},
	}
}

func TestNewAsyncDestinationManagerReturnsInvalidManagerWithFailedAt(t *testing.T) {
	now := time.Date(2024, 2, 3, 4, 5, 6, 0, time.UTC)
	destination := testAsyncDestination("rev-1")
	batchRouter := defaultHandle("ELOQUA")
	batchRouter.now = func() time.Time { return now }
	batchRouter.asyncManagerFactory = func(
		*config.Config,
		logger.Logger,
		stats.Stats,
		*backendconfig.DestinationT,
		backendconfig.BackendConfig,
		oauthv2.SecretVersionProvider,
	) (asynccommon.AsyncDestinationManager, error) {
		return nil, errors.New("transient auth error")
	}

	invalidManager, ok := batchRouter.newAsyncDestinationManager(&destination).(*asynccommon.InvalidManager)
	require.True(t, ok)
	require.Equal(t, now, invalidManager.FailedAt)
	require.EqualError(t, invalidManager.Error, "Eloqua initialization failed with error: transient auth error")

	output := invalidManager.Upload(context.Background(), &asynccommon.AsyncDestinationStruct{
		ImportingJobIDs: []int64{1},
		FailedJobIDs:    []int64{2},
		Destination:     &destination,
	})
	require.Equal(t, []int64{1, 2}, output.AbortJobIDs)
	require.Equal(t, 2, output.AbortCount)
	require.Contains(t, output.AbortReason, "Eloqua could not be initialized")
}

// validManager is a manager the batch router keeps until the destination's revision changes
type validManager struct{ asynccommon.InvalidManager }

func TestBackendConfigSubscriberProvidesAccountSecretVersions(t *testing.T) {
	ctrl := gomock.NewController(t)
	destination := testAsyncDestination("rev-1")
	destination.DeliveryAccount = &backendconfig.Account{ID: "acct-1", SecretVersion: 7}

	ch := make(chan pubsub.DataEvent, 2)
	mockBackendConfig := mocksBackendConfig.NewMockBackendConfig(ctrl)
	mockBackendConfig.EXPECT().Subscribe(gomock.Any(), backendconfig.TopicBackendConfig).Return(pubsub.DataChannel(ch))

	batchRouter := defaultHandle("ELOQUA")
	batchRouter.backendConfig = mockBackendConfig
	batchRouter.backgroundCtx = context.Background()
	batchRouter.backendConfigInitialized = make(chan bool)
	var providers []oauthv2.SecretVersionProvider
	batchRouter.asyncManagerFactory = func(
		_ *config.Config,
		_ logger.Logger,
		_ stats.Stats,
		_ *backendconfig.DestinationT,
		_ backendconfig.BackendConfig,
		secretVersions oauthv2.SecretVersionProvider,
	) (asynccommon.AsyncDestinationManager, error) {
		providers = append(providers, secretVersions)
		return &validManager{}, nil
	}

	configWith := func(destination backendconfig.DestinationT) pubsub.DataEvent {
		return pubsub.DataEvent{Data: map[string]backendconfig.ConfigT{
			"ws-1": {Sources: []backendconfig.SourceT{{ID: "src-1", Destinations: []backendconfig.DestinationT{destination}}}},
		}}
	}
	ch <- configWith(destination)
	// a re-authorization bumps the account's version, not the destination's revision
	destination.DeliveryAccount = &backendconfig.Account{ID: "acct-1", SecretVersion: 8}
	ch <- configWith(destination)
	close(ch)
	batchRouter.backendConfigSubscriber()

	require.Len(t, providers, 1, "the manager is built once, as the destination's revision did not change")
	require.Equal(t, 8, providers[0].SecretVersion("acct-1"), "the manager's handler sees the latest version")
	require.Zero(t, providers[0].SecretVersion("other"))
}
