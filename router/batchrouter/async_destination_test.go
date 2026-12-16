package batchrouter

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	asynccommon "github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	routerutils "github.com/rudderlabs/rudder-server/router/utils"
	oauthv2 "github.com/rudderlabs/rudder-server/services/oauth/v2"
)

func TestSalesforceManagerRefreshesOnAccountOptionsChange(t *testing.T) {
	previousDestination := backendconfig.DestinationT{
		ID:         "destination-1",
		RevisionID: "rev-1",
		DeliveryAccount: &backendconfig.Account{
			ID:      "account-1",
			Options: map[string]any{},
		},
	}
	previousManager := &fakeAsyncManager{}
	brt := defaultHandle("SALESFORCE_BULK_UPLOAD")
	brt.asyncDestinations = map[string]*asyncDestination{
		"destination-1": {
			DestinationWithSources: routerutils.DestinationWithSources{Destination: previousDestination},
			manager:                previousManager,
		},
	}
	var createdFor []*backendconfig.DestinationT
	brt.asyncManagerFactory = func(_ *config.Config, _ logger.Logger, _ stats.Stats, destination *backendconfig.DestinationT, _ backendconfig.BackendConfig, _ oauthv2.SecretVersionProvider) (asynccommon.AsyncDestinationManager, error) {
		createdFor = append(createdFor, destination)
		return &fakeAsyncManager{}, nil
	}

	updatedDestination := previousDestination
	updatedDestination.DeliveryAccount = &backendconfig.Account{
		ID:      "account-1",
		Options: map[string]any{"instance_url": "https://new.salesforce.com"},
	}
	newDestinations := brt.newAsyncDestinations(
		map[string]*routerutils.DestinationWithSources{"destination-1": {Destination: updatedDestination}}, nil,
	)
	require.Len(t, createdFor, 1)
	require.Same(t, updatedDestination.DeliveryAccount, createdFor[0].DeliveryAccount)
	require.NotSame(t, previousManager, newDestinations["destination-1"].manager)

	brt.asyncDestinations = newDestinations
	unchangedDestination := updatedDestination
	unchangedDestination.DeliveryAccount = &backendconfig.Account{
		ID:      "account-1",
		Options: map[string]any{"instance_url": "https://new.salesforce.com"},
	}
	sameDestinations := brt.newAsyncDestinations(
		map[string]*routerutils.DestinationWithSources{"destination-1": {Destination: unchangedDestination}}, nil,
	)
	require.Len(t, createdFor, 1, "unchanged account options must keep the manager")
	require.Same(t, newDestinations["destination-1"].manager, sameDestinations["destination-1"].manager)
}

func TestNewAsyncDestinations(t *testing.T) {
	const retryInterval = time.Minute
	now := time.Now()
	manager := &fakeAsyncManager{}
	invalid := func(age time.Duration) *asynccommon.InvalidManager {
		return &asynccommon.InvalidManager{Error: errors.New("invalid"), FailedAt: now.Add(-age)}
	}
	for _, tc := range []struct {
		name     string
		previous asynccommon.AsyncDestinationManager // nil for a destination that wasn't in the config
		revision string
		keeps    bool
	}{
		{name: "a destination that wasn't in the config gets a manager", revision: "rev-1"},
		{name: "the manager is kept while the revision is the same", previous: manager, revision: "rev-1", keeps: true},
		{name: "a revision gets its own manager", previous: manager, revision: "rev-2"},
		{name: "an invalid manager is kept until its retry is due", previous: invalid(retryInterval / 2), revision: "rev-1", keeps: true},
		{name: "an invalid manager is replaced when its retry is due", previous: invalid(retryInterval), revision: "rev-1"},
		{name: "an invalid manager is replaced by a revision before its retry is due", previous: invalid(0), revision: "rev-2"},
		{name: "an invalid manager without a failure time is replaced", previous: &asynccommon.InvalidManager{Error: errors.New("invalid")}, revision: "rev-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			created := &fakeAsyncManager{}
			brt := defaultHandle("ELOQUA")
			brt.now = func() time.Time { return now }
			brt.invalidManagerRetryInterval = config.SingleValueLoader(retryInterval)
			brt.asyncManagerFactory = func(*config.Config, logger.Logger, stats.Stats, *backendconfig.DestinationT, backendconfig.BackendConfig, oauthv2.SecretVersionProvider) (asynccommon.AsyncDestinationManager, error) {
				if tc.keeps {
					t.Fatal("a kept manager must not be created again")
				}
				return created, nil
			}
			if tc.previous != nil {
				brt.asyncDestinations = map[string]*asyncDestination{"destination-1": {
					DestinationWithSources: routerutils.DestinationWithSources{Destination: backendconfig.DestinationT{ID: "destination-1", RevisionID: "rev-1"}},
					manager:                tc.previous,
				}}
			}

			destinations := brt.newAsyncDestinations(
				map[string]*routerutils.DestinationWithSources{"destination-1": {Destination: backendconfig.DestinationT{ID: "destination-1", RevisionID: tc.revision}}},
				map[string]time.Duration{"destination-1": time.Hour},
			)

			require.Len(t, destinations, 1)
			dest := destinations["destination-1"]
			require.Equal(t, tc.revision, dest.Destination.RevisionID)
			require.Equal(t, time.Hour, dest.uploadInterval)
			if tc.keeps {
				require.Same(t, tc.previous, dest.manager)
			} else {
				require.Same(t, created, dest.manager)
			}
		})
	}

	t.Run("an invalid manager whose retry fails is replaced by one with the time of the new failure", func(t *testing.T) {
		brt := defaultHandle("ELOQUA")
		brt.now = func() time.Time { return now }
		brt.invalidManagerRetryInterval = config.SingleValueLoader(retryInterval)
		brt.asyncManagerFactory = func(*config.Config, logger.Logger, stats.Stats, *backendconfig.DestinationT, backendconfig.BackendConfig, oauthv2.SecretVersionProvider) (asynccommon.AsyncDestinationManager, error) {
			return nil, errors.New("still failing")
		}
		brt.asyncDestinations = map[string]*asyncDestination{"destination-1": {
			DestinationWithSources: routerutils.DestinationWithSources{Destination: backendconfig.DestinationT{ID: "destination-1", RevisionID: "rev-1"}},
			manager:                invalid(2 * retryInterval),
		}}

		destinations := brt.newAsyncDestinations(
			map[string]*routerutils.DestinationWithSources{"destination-1": {Destination: backendconfig.DestinationT{ID: "destination-1", RevisionID: "rev-1"}}},
			map[string]time.Duration{"destination-1": time.Hour},
		)

		invalidManager, ok := destinations["destination-1"].manager.(*asynccommon.InvalidManager)
		require.True(t, ok)
		require.Equal(t, now, invalidManager.FailedAt)
		require.ErrorContains(t, invalidManager.Error, "still failing")
	})
}
