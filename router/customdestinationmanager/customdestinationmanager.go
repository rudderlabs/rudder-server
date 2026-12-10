package customdestinationmanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/sony/gobreaker"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/rruntime"
	"github.com/rudderlabs/rudder-server/services/kvstoremanager"
	"github.com/rudderlabs/rudder-server/services/streammanager"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
)

const (
	STREAM = "stream"
	KV     = "kv"
)

var (
	ObjectStreamDestinations    []string
	KVStoreDestinations         []string
	Destinations                []string
	pkgLogger                   logger.Logger
	disableEgress               bool
	skipBackendConfigSubscriber bool
)

// DestinationManager implements the method to send the events to custom destinations
type DestinationManager interface {
	SendData(jsonData json.RawMessage, destID string) (int, string)
	BackendConfigInitialized() <-chan struct{}
}

// CustomManagerT handles this module
type CustomManagerT struct {
	destType    string
	managerType string

	// destinationsMu protects the destinations map only; each entry has its own lock.
	// It is never taken while holding a destination's lock.
	destinationsMu sync.RWMutex
	destinations   map[string]*destinationState

	timeout                  time.Duration
	breakerTimeout           time.Duration
	backendConfigInitialized chan struct{}
}

// destinationState is the state of one destination. mu protects all its fields.
type destinationState struct {
	mu          sync.RWMutex
	destination backendconfig.DestinationT
	breaker     *breakerHolder
	client      *clientHolder // nil until a client is created, and after it is closed
}

// clientHolder keeps the config of a destination and corresponding producer for a stream destination
type clientHolder struct {
	config map[string]any
	client any
}

type breakerHolder struct {
	config    map[string]any
	breaker   *gobreaker.CircuitBreaker
	lastError error
}

func Init() {
	loadConfig()
	pkgLogger = logger.NewLogger().Child("router").Child("customdestinationmanager")
}

func loadConfig() {
	ObjectStreamDestinations = []string{"KINESIS", "KAFKA", "AZURE_EVENT_HUB", "FIREHOSE", "EVENTBRIDGE", "GOOGLEPUBSUB", "CONFLUENT_CLOUD", "PERSONALIZE", "GOOGLESHEETS", "BQSTREAM", "LAMBDA", "GOOGLE_CLOUD_FUNCTION", "WUNDERKIND"}
	KVStoreDestinations = []string{"REDIS"}
	Destinations = append(ObjectStreamDestinations, KVStoreDestinations...)
	disableEgress = config.GetBoolVar(false, "disableEgress")
}

// createClient creates a client of the manager's type for the destination
func (customManager *CustomManagerT) createClient(destination *backendconfig.DestinationT) (any, error) {
	switch customManager.managerType {
	case STREAM:
		return streammanager.NewProducer(destination, common.Opts{
			Timeout: customManager.timeout,
		})
	case KV:
		return kvstoremanager.New(customManager.destType, destination.Config), nil
	default:
		return nil, fmt.Errorf("no provider configured for Custom Destination Manager")
	}
}

// newClient creates the destination's client through its circuit breaker. The caller must hold d.mu for writing.
func (d *destinationState) newClient(create func(*backendconfig.DestinationT) (any, error)) error {
	destination := d.destination
	_, err := d.breaker.breaker.Execute(func() (any, error) {
		client, err := create(&destination)
		if err == nil {
			d.client = &clientHolder{
				config: destination.Config,
				client: client,
			}
		}
		d.breaker.lastError = err
		return nil, err
	})
	if errors.Is(err, gobreaker.ErrOpenState) && d.breaker.lastError != nil {
		return fmt.Errorf("%s, last error: %w", err, d.breaker.lastError)
	}
	return err
}

func (customManager *CustomManagerT) send(jsonData json.RawMessage, client any, config map[string]any) (int, string) {
	var statusCode int
	var respBody string
	switch customManager.managerType {
	case STREAM:
		// If client is not properly initialized then it won't reach here
		streamProducer, _ := client.(common.StreamProducer)
		statusCode, _, respBody = streamProducer.Produce(jsonData, config)
	case KV:
		var err error
		kvManager, _ := client.(kvstoremanager.KVStoreManager)

		switch {
		case kvManager.ShouldSendDataAsJSON(config):
			_, err = kvManager.SendDataAsJSON(jsonData, config)
		case kvstoremanager.IsHSETCompatibleEvent(jsonData):
			// if the event supports HSET operation then use HSET
			hash, key, value := kvstoremanager.ExtractHashKeyValueFromEvent(jsonData)
			err = kvManager.HSet(hash, key, value)
		default:
			key, fields := kvstoremanager.EventToKeyValue(jsonData)
			err = kvManager.HMSet(key, fields)
		}

		statusCode = kvManager.StatusCode(err)
		if err != nil {
			respBody = err.Error()
		}
	default:
		return 404, "No provider configured for Custom Destination Manager"
	}

	return statusCode, respBody
}

// SendData gets the producer from streamDestinationsMap and sends data
func (customManager *CustomManagerT) SendData(jsonData json.RawMessage, destID string) (int, string) {
	if disableEgress {
		return 200, `200: outgoing disabled`
	}

	customManager.destinationsMu.RLock()
	dest, ok := customManager.destinations[destID]
	customManager.destinationsMu.RUnlock()
	if !ok {
		return 500, fmt.Sprintf("[CDM %s] Unexpected state: Lock missing for %s. Config might not have been updated. Please wait for a min before sending events.", customManager.destType, destID)
	}

	dest.mu.RLock()
	customDestination := dest.client
	dest.mu.RUnlock()

	if customDestination == nil {
		dest.mu.Lock()
		var err error
		if dest.client == nil {
			err = dest.newClient(customManager.createClient)
		}
		customDestination = dest.client
		dest.mu.Unlock()
		if err != nil {
			return 400, fmt.Sprintf("[CDM %s] Unable to create client for %s %s", customManager.destType, destID, err.Error())
		}
	}

	respStatusCode, respBody := customManager.send(jsonData, customDestination.client, customDestination.config)

	return respStatusCode, respBody
}

// close closes the destination's client. The caller must hold d.mu for writing.
func (d *destinationState) close() {
	if closer, ok := d.client.client.(io.Closer); ok {
		_ = closer.Close()
	}
	d.client = nil
}

func (customManager *CustomManagerT) onNewDestination(destination backendconfig.DestinationT) error { // skipcq: CRT-P0003
	customManager.destinationsMu.Lock()
	dest, ok := customManager.destinations[destination.ID]
	if !ok {
		dest = &destinationState{}
		dest.mu.Lock() // before SendData can find it, so that it never sees a destination without a circuit breaker
		customManager.destinations[destination.ID] = dest
	}
	customManager.destinationsMu.Unlock()
	if ok {
		dest.mu.Lock() // after releasing destinationsMu, so SendData of other destinations isn't blocked meanwhile
	}
	defer dest.mu.Unlock()
	dest.destination = destination
	return customManager.onConfigChange(dest, destination.Config)
}

// onConfigChange closes the destination's client and creates a new one if the config changed. The caller must hold
// dest.mu for writing.
func (customManager *CustomManagerT) onConfigChange(dest *destinationState, newDestConfig map[string]any) error {
	destID := dest.destination.ID
	log := pkgLogger.Withn(
		obskit.DestinationType(customManager.destType),
		obskit.DestinationID(destID),
	)

	if dest.breaker != nil {
		hasDestConfigChanged := !reflect.DeepEqual(
			customManager.genComparisonConfig(dest.breaker.config),
			customManager.genComparisonConfig(newDestConfig),
		)

		if !hasDestConfigChanged {
			return nil
		}
		if dest.client != nil {
			log.Infon("[CDM] Config changed. Closing Existing client")
			dest.close()
		}
	}
	dest.breaker = &breakerHolder{
		config: newDestConfig,
		breaker: gobreaker.NewCircuitBreaker(gobreaker.Settings{
			Name:    destID,
			Timeout: customManager.breakerTimeout,
		}),
	}
	if err := dest.newClient(customManager.createClient); err != nil {
		log.Errorn("[CDM] Error while creating new customer client", obskit.Error(err))
		return err
	}
	log.Infon("[CDM] Created new client")
	return nil
}

type Opts struct {
	Timeout time.Duration
}

// New returns CustomdestinationManager
func New(destType string, o Opts) DestinationManager {
	if slices.Contains(Destinations, destType) {

		managerType := STREAM
		if slices.Contains(KVStoreDestinations, destType) {
			managerType = KV
		}

		customManager := &CustomManagerT{
			timeout:                  o.Timeout,
			destType:                 destType,
			managerType:              managerType,
			destinations:             make(map[string]*destinationState),
			backendConfigInitialized: make(chan struct{}),
		}

		if !skipBackendConfigSubscriber {
			rruntime.Go(func() {
				customManager.backendConfigSubscriber()
			})
		} else {
			close(customManager.backendConfigInitialized)
		}

		return customManager
	}

	return nil
}

func (customManager *CustomManagerT) BackendConfigInitialized() <-chan struct{} {
	return customManager.backendConfigInitialized
}

func (customManager *CustomManagerT) backendConfigSubscriber() {
	var once sync.Once
	ch := backendconfig.DefaultBackendConfig.Subscribe(context.TODO(), "backendConfig")
	for data := range ch {
		config := data.Data.(map[string]backendconfig.ConfigT)
		for _, wConfig := range config {
			for _, source := range wConfig.Sources {
				for _, destination := range source.Destinations {
					if destination.DestinationDefinition.Name == customManager.destType && destination.Enabled {
						err := customManager.onNewDestination(destination)
						if err != nil {
							pkgLogger.Errorn("[CDM] Error while subscribing to BackendConfig for destination id",
								obskit.DestinationType(customManager.destType),
								obskit.DestinationID(destination.ID),
								obskit.Error(err),
							)
						}
					}
				}
			}
		}
		once.Do(func() {
			close(customManager.backendConfigInitialized)
		})
	}
}

func (customManager *CustomManagerT) genComparisonConfig(config any) map[string]any {
	relevantConfigs := make(map[string]any)
	configMap, ok := config.(map[string]any)
	if !ok {
		pkgLogger.Errorn("[CDM] Destination config is not of expected type (map). Returning empty map",
			obskit.DestinationType(customManager.destType),
		)
		return map[string]any{}
	}

	for k, v := range configMap {
		if k != "eventDeliveryTS" && k != "eventDelivery" {
			relevantConfigs[k] = v
		}
	}
	return relevantConfigs
}
