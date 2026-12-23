package googlepubsub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/cenkalti/backoff/v5"
	"github.com/tidwall/gjson"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
	"github.com/rudderlabs/rudder-server/utils/backoffvoid"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
)

// Pub/Sub rules for message attributes, see https://cloud.google.com/pubsub/docs/publisher#using-attributes
const (
	maxAttributes              = 100
	maxAttributeKeySize        = 256
	maxAttributeValueSize      = 1024
	reservedAttributeKeyPrefix = "goog" // case-insensitive
)

type PubSubConfig struct {
	Credentials                          string              `json:"credentials"`
	ProjectId                            string              `json:"projectId"`
	EventToTopicMap                      []map[string]string `json:"eventToTopicMap"`
	TestConfig                           TestConfig          `json:"testConfig"`
	AuthMethod                           string              `json:"authMethod"`
	WorkloadIdentityProjectNumber        string              `json:"workloadIdentityProjectNumber"`
	WorkloadIdentityPoolID               string              `json:"workloadIdentityPoolId"`
	WorkloadIdentityProviderID           string              `json:"workloadIdentityProviderId"`
	WorkloadIdentityTargetServiceAccount string              `json:"workloadIdentityTargetServiceAccount"`
}

type TestConfig struct {
	Endpoint string `json:"endpoint"`
}

type PubsubClient struct {
	pbs      *pubsub.Client
	topicMap map[string]*pubsub.Publisher
	opts     common.Opts
}

var pkgLogger logger.Logger

func init() {
	pkgLogger = logger.NewLogger().Child("streammanager").Child("googlepubsub")
}

type GooglePubSubProducer struct {
	client *PubsubClient
	conf   *config.Config
	// Retry configuration
	enableRetry          *config.Reloadable[bool]
	retryInitialInterval *config.Reloadable[time.Duration]
	retryMaxInterval     *config.Reloadable[time.Duration]
	retryMaxElapsedTime  *config.Reloadable[time.Duration]
	retryMaxRetries      *config.Reloadable[int]
}

// NewProducer creates a producer based on destination config
func NewProducer(destination *backendconfig.DestinationT, o common.Opts) (*GooglePubSubProducer, error) {
	return newProducer(config.Default, stats.Default, destination, o)
}

func newProducer(conf *config.Config, stat stats.Stats, destination *backendconfig.DestinationT, o common.Opts) (*GooglePubSubProducer, error) {
	if err := testconfig.CheckField(conf, stat, testconfig.DestOf(destination), destination.Config, testconfig.TestConfigField); err != nil {
		return nil, fmt.Errorf("[GooglePubSub] invalid destination config :: %w", err)
	}
	var pubsubConfig PubSubConfig
	ctx := context.Background()
	jsonConfig, err := jsonrs.Marshal(destination.Config)
	if err != nil {
		return nil, fmt.Errorf("[GooglePubSub] Error while marshalling destination config :: %w", err)
	}
	err = jsonrs.Unmarshal(jsonConfig, &pubsubConfig)
	if err != nil {
		return nil, fmt.Errorf("[GooglePubSub] error  :: error in GooglePubSub while unmarshelling destination config:: %w", err)
	}
	if pubsubConfig.ProjectId == "" {
		return nil, fmt.Errorf("invalid configuration provided, missing projectId")
	}
	var client *pubsub.Client
	var options []option.ClientOption
	if pubsubConfig.TestConfig.Endpoint != "" { // Normal configuration requires credentials
		options = append(options,
			option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
			option.WithEndpoint(pubsubConfig.TestConfig.Endpoint),
		)
		// A custom gRPC dialer bypasses gRPC's proxy support, so it is only installed when blocking is enabled.
		if privateip.Enabled(conf, destination.DestinationDefinition.Name) {
			dialer := privateip.NewDialer(conf, destination.DestinationDefinition.Name)
			options = append(options, option.WithGRPCDialOption(grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
				return dialer.DialContext(ctx, "tcp", addr)
			})))
		}
	} else if pubsubConfig.AuthMethod == googleutil.AuthMethodWorkloadIdentityFederation {
		roleARN, region := misc.GetRudderGCPFederationAWSRoleAndRegion(conf)
		ts, err := googleutil.AWSFederatedTokenSource(ctx, googleutil.AWSFederationConfig{
			ProjectNumber:        pubsubConfig.WorkloadIdentityProjectNumber,
			PoolID:               pubsubConfig.WorkloadIdentityPoolID,
			ProviderID:           pubsubConfig.WorkloadIdentityProviderID,
			TargetServiceAccount: pubsubConfig.WorkloadIdentityTargetServiceAccount,
			WorkspaceID:          destination.WorkspaceID,
			RoleARN:              roleARN,
			Region:               region,
		}, []string{pubsub.ScopePubSub})
		if err != nil {
			return nil, fmt.Errorf("creating Google Pub/Sub workload identity credentials: %w", err)
		}
		options = append(options, option.WithTokenSource(ts))
	} else if !googleutil.ShouldSkipCredentialsInit(pubsubConfig.Credentials) { // Test configuration requires a custom endpoint
		credsBytes := []byte(pubsubConfig.Credentials)
		if err := testconfig.CheckServiceAccountKey(conf, stat, testconfig.DestOf(destination), credsBytes); err != nil {
			return nil, fmt.Errorf("incompatible credentials: %w", err)
		}
		options = append(options, option.WithAuthCredentialsJSON(option.ServiceAccount, credsBytes))
	}
	if client, err = pubsub.NewClient(ctx, pubsubConfig.ProjectId, options...); err != nil {
		return nil, err
	}
	topicMap := make(map[string]*pubsub.Publisher, len(pubsubConfig.EventToTopicMap))
	for _, s := range pubsubConfig.EventToTopicMap {
		topic := client.Publisher(s["to"])
		topic.PublishSettings.NumGoroutines = config.GetIntVar(25, 1, "Router.GOOGLEPUBSUB.Client.NumGoroutines")
		topic.PublishSettings.EnableCompression = config.GetBoolVar(false, "Router.GOOGLEPUBSUB.Client.EnableCompression")
		topic.PublishSettings.DelayThreshold = config.GetDurationVar(10, time.Millisecond, "Router.GOOGLEPUBSUB.Client.DelayThreshold")
		topic.PublishSettings.CountThreshold = config.GetIntVar(64, 1, "Router.GOOGLEPUBSUB.Client.CountThreshold", "Router.GOOGLEPUBSUB.noOfWorkers", "Router.noOfWorkers")
		topic.PublishSettings.ByteThreshold = config.GetIntVar(int(10*bytesize.MB), 1, "Router.GOOGLEPUBSUB.Client.ByteThreshold")
		topic.PublishSettings.FlowControlSettings = pubsub.FlowControlSettings{
			LimitExceededBehavior: pubsub.FlowControlBlock,
		}
		topic.PublishSettings.FlowControlSettings.MaxOutstandingMessages = config.GetIntVar(1000, 1, "Router.GOOGLEPUBSUB.Client.MaxOutstandingMessages")
		topic.PublishSettings.FlowControlSettings.MaxOutstandingBytes = config.GetIntVar(-1, 1, "Router.GOOGLEPUBSUB.Client.MaxOutstandingBytes")
		topicMap[s["to"]] = topic
	}

	return &GooglePubSubProducer{
		client: &PubsubClient{client, topicMap, o},
		conf:   config.Default,
		// Initialize retry configuration
		enableRetry:          config.GetReloadableBoolVar(false, "Router.GOOGLEPUBSUB.Client.EnableRetries"),
		retryInitialInterval: config.GetReloadableDurationVar(10, time.Millisecond, "Router.GOOGLEPUBSUB.Client.Retry.InitialInterval"),
		retryMaxInterval:     config.GetReloadableDurationVar(500, time.Millisecond, "Router.GOOGLEPUBSUB.Client.Retry.MaxInterval"),
		retryMaxElapsedTime:  config.GetReloadableDurationVar(2, time.Second, "Router.GOOGLEPUBSUB.Client.Retry.MaxElapsedTime"),
		retryMaxRetries:      config.GetReloadableIntVar(3, 1, "Router.GOOGLEPUBSUB.Client.Retry.MaxRetries"),
	}, nil
}

func (producer *GooglePubSubProducer) publish(ctx context.Context, topic *pubsub.Publisher, message *pubsub.Message) (string, error) {
	return topic.Publish(ctx, message).Get(ctx)
}

// publishWithRetry publishes a message with retry logic for intermittent authentication errors
func (producer *GooglePubSubProducer) publishWithRetry(ctx context.Context, topic *pubsub.Publisher, message *pubsub.Message) (string, error) {
	var serverID string

	operation := func() error {
		var err error
		serverID, err = producer.publish(ctx, topic, message)
		if err == nil {
			return nil
		}

		// Only retry on specific authentication error
		if strings.Contains(err.Error(), "Request had invalid authentication credentials. Expected OAuth 2 access token, login cookie or other valid authentication credential") {
			pkgLogger.Warnn("[GooglePubSub] Authentication error, retrying", obskit.Error(err))
			return err // Return error to trigger retry
		}

		// For non-authentication errors, mark as permanent to avoid retry
		return backoff.Permanent(err)
	}

	// Use configurable exponential backoff
	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = producer.retryInitialInterval.Load()
	bo.MaxInterval = producer.retryMaxInterval.Load()
	bo.Multiplier = 2
	err := backoffvoid.Retry(ctx,
		operation,
		backoff.WithBackOff(bo),
		backoff.WithMaxElapsedTime(producer.retryMaxElapsedTime.Load()),
		backoff.WithMaxTries(uint(producer.retryMaxRetries.Load()+1)),
		backoff.WithNotify(func(err error, t time.Duration) {
			pkgLogger.Warnn("[GooglePubSub] Retrying due to authentication error", logger.NewDurationField("retryAfter", t), obskit.Error(err))
		}),
	)

	return serverID, err
}

func (producer *GooglePubSubProducer) Produce(jsonData json.RawMessage, _ any) (statusCode int, respStatus, responseMessage string) {
	parsedJSON := gjson.ParseBytes(jsonData)
	pbs := producer.client
	if pbs == nil {
		respStatus = "Failure"
		responseMessage = "[GooglePubSub] error :: Could not create producer"
		return http.StatusBadRequest, respStatus, responseMessage
	}
	ctx, cancel := context.WithTimeout(context.Background(), pbs.opts.Timeout)
	defer cancel()

	var data any
	if parsedJSON.Get("message").Value() != nil {
		data = parsedJSON.Get("message").Value()
	} else {
		respStatus = "Failure"
		responseMessage = "[GooglePubSub] error :: message from payload not found"
		return http.StatusBadRequest, respStatus, responseMessage
	}
	value, err := jsonrs.Marshal(data)
	if err != nil {
		respStatus = "Failure"
		pkgLogger.Errorn("[GooglePubSub] error", obskit.Error(err))
		statusCode := http.StatusBadRequest
		responseMessage = "[GooglePubSub] error  :: " + err.Error()
		return statusCode, respStatus, responseMessage
	}

	if parsedJSON.Get("topicId").Value() == nil {
		respStatus = "Failure"
		responseMessage = "[GooglePubSub] error  :: Topic Id not found"
		return http.StatusBadRequest, respStatus, responseMessage
	}
	topicIdString, ok := parsedJSON.Get("topicId").Value().(string)
	if !ok {
		respStatus = "Failure"
		responseMessage = "[GooglePubSub] error :: Could not parse topic id to string"
		pkgLogger.Errorn("[GooglePubSub] response error", logger.NewStringField("responseMessage", responseMessage))
		statusCode := http.StatusBadRequest
		return statusCode, respStatus, responseMessage
	}
	if topicIdString == "" {
		respStatus = "Failure"
		responseMessage = "[GooglePubSub] error :: empty topic id string"
		return http.StatusBadRequest, respStatus, responseMessage
	}
	topic := pbs.topicMap[topicIdString]
	if topic == nil {
		statusCode = http.StatusBadRequest
		responseMessage = "[GooglePubSub] error :: Topic not found in project"
		respStatus = "Failure"
		return statusCode, respStatus, responseMessage
	}

	attributes := parsedJSON.Get("attributes").Map()
	var message *pubsub.Message

	if len(attributes) != 0 {
		attributesMap := make(map[string]string)
		for k, v := range attributes {
			attributesMap[k] = v.Str
		}
		if err := validateAttributes(attributesMap); err != nil {
			return http.StatusBadRequest, "Failure", "[GooglePubSub] error :: " + err.Error()
		}
		message = &pubsub.Message{
			Data:       value,
			Attributes: attributesMap,
		}
	} else {
		message = &pubsub.Message{
			Data: value,
		}
	}

	var serverID string
	if producer.enableRetry.Load() {
		serverID, err = producer.publishWithRetry(ctx, topic, message)
	} else {
		serverID, err = producer.publish(ctx, topic, message)
	}

	if err != nil {
		if ctx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
			statusCode = http.StatusGatewayTimeout
		} else {
			statusCode = getError(err)
		}
		responseMessage = "[GooglePubSub] error :: Failed to publish:" + err.Error()
		respStatus = "Failure"
		return statusCode, respStatus, responseMessage
	} else {
		responseMessage = "Message publish with serverID" + serverID
	}
	respStatus = "Success"
	return http.StatusOK, respStatus, responseMessage
}

// validateAttributes checks the attributes against the Pub/Sub rules. The client publishes messages in batches and
// Pub/Sub rejects a whole batch if one of its messages is invalid, so an invalid message must not reach the client.
func validateAttributes(attributes map[string]string) error {
	if len(attributes) > maxAttributes {
		return fmt.Errorf("message has %d attributes, limit is %d", len(attributes), maxAttributes)
	}
	for k, v := range attributes {
		if k == "" {
			return errors.New("attribute key is empty")
		}
		if len(k) > maxAttributeKeySize {
			return fmt.Errorf("attribute key size is %d bytes, limit is %d", len(k), maxAttributeKeySize)
		}
		if len(k) >= len(reservedAttributeKeyPrefix) && strings.EqualFold(k[:len(reservedAttributeKeyPrefix)], reservedAttributeKeyPrefix) {
			return fmt.Errorf("attribute key %q starts with the reserved prefix %q", k, reservedAttributeKeyPrefix)
		}
		if len(v) > maxAttributeValueSize {
			return fmt.Errorf("attribute %q value size is %d bytes, limit is %d", k, len(v), maxAttributeValueSize)
		}
	}
	return nil
}

// Close closes a given producer
func (producer *GooglePubSubProducer) Close() error {
	var err error
	client := producer.client
	if client != nil {
		for _, s := range client.topicMap {
			s.Stop()
		}
		err := client.pbs.Close()
		if err != nil {
			pkgLogger.Errorn("error in closing Google Pub/Sub producer", obskit.Error(err))
		}
	}
	return err
}

// statusClientClosedRequest is the non-standard 499 Client Closed Request status, which net/http has no constant for.
const statusClientClosedRequest = 499

func getError(err error) (statusCode int) {
	if status.Code(err) == codes.Unauthenticated && strings.Contains(status.Convert(err).Message(), "per-RPC creds failed") {
		return http.StatusServiceUnavailable
	}
	if errors.Is(err, pubsub.ErrOversizedMessage) {
		return http.StatusBadRequest
	}
	switch status.Code(err) {
	case codes.Canceled:
		statusCode = statusClientClosedRequest
	case codes.Unknown, codes.InvalidArgument, codes.FailedPrecondition, codes.Aborted, codes.OutOfRange, codes.Unimplemented:
		// The error is shared by all messages of a batch, so a 4xx would abort valid messages along with the invalid one.
		// With a 5xx the router retries them, up to its retry limits.
		statusCode = http.StatusInternalServerError
	case codes.DataLoss:
		statusCode = http.StatusBadRequest
	case codes.DeadlineExceeded:
		statusCode = http.StatusGatewayTimeout
	case codes.NotFound:
		statusCode = http.StatusNotFound
	case codes.AlreadyExists:
		statusCode = http.StatusConflict
	case codes.PermissionDenied:
		statusCode = http.StatusForbidden
	case codes.ResourceExhausted:
		statusCode = http.StatusTooManyRequests
	case codes.Internal:
		statusCode = http.StatusInternalServerError
	case codes.Unavailable:
		statusCode = http.StatusServiceUnavailable
	case codes.Unauthenticated:
		statusCode = http.StatusUnauthorized
	default:
		statusCode = http.StatusBadRequest
	}
	return statusCode
}
