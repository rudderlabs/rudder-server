package batchrouter

import (
	"reflect"
	"time"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	asynccommon "github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	routerutils "github.com/rudderlabs/rudder-server/router/utils"
)

// asyncDestination is what an async worker needs to know about its destination. The config subscriber replaces all
// destinations at once, and workers only read them.
type asyncDestination struct {
	routerutils.DestinationWithSources
	manager        asynccommon.AsyncDestinationManager
	uploadInterval time.Duration
}

// asyncDestination returns the destination, or false if it isn't in the config
func (brt *Handle) asyncDestination(destinationID string) (*asyncDestination, bool) {
	brt.configSubscriberMu.RLock()
	defer brt.configSubscriberMu.RUnlock()
	dest, ok := brt.asyncDestinations[destinationID]
	return dest, ok
}

// newAsyncDestinations returns the async destinations of a config. A destination keeps its manager while its revision
// doesn't change, unless it is an invalid manager due for a retry or its Salesforce delivery account options change.
func (brt *Handle) newAsyncDestinations(destinationsMap map[string]*routerutils.DestinationWithSources, uploadIntervals map[string]time.Duration) map[string]*asyncDestination {
	destinations := make(map[string]*asyncDestination, len(destinationsMap))
	for id, dest := range destinationsMap {
		destinations[id] = &asyncDestination{
			DestinationWithSources: *dest,
			manager:                brt.refreshAsyncManager(id, dest),
			uploadInterval:         uploadIntervals[id],
		}
	}
	return destinations
}

func (brt *Handle) refreshAsyncManager(destinationID string, dest *routerutils.DestinationWithSources) asynccommon.AsyncDestinationManager {
	if previous, ok := brt.asyncDestination(destinationID); ok && previous.Destination.RevisionID == dest.Destination.RevisionID &&
		(brt.destType != "SALESFORCE_BULK_UPLOAD" || sameDeliveryAccountOptions(previous.Destination.DeliveryAccount, dest.Destination.DeliveryAccount)) {
		invalidManager, isInvalid := previous.manager.(*asynccommon.InvalidManager)
		if !isInvalid || !brt.shouldRetryInvalidManager(invalidManager) {
			return previous.manager
		}
	}
	return brt.newAsyncDestinationManager(&dest.Destination)
}

func sameDeliveryAccountOptions(a, b *backendconfig.Account) bool {
	if a == nil || b == nil {
		return a == b
	}
	return reflect.DeepEqual(a.Options, b.Options)
}
