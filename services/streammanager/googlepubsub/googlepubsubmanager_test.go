package googlepubsub

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
)

const (
	projectId = "my-project-id"
	topic     = "my-topic"
)

func Test_Timeout(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	pool.MaxWait = 2 * time.Minute

	testConfig, err := SetupTestGooglePubSub(pool, t)
	require.NoError(t, err)

	config := map[string]any{
		"ProjectId": projectId,
		"EventToTopicMap": []map[string]string{
			{"to": topic},
		},
		"TestConfig": testConfig,
	}
	destination := backendconfig.DestinationT{Config: config}

	producer, err := NewProducer(&destination, common.Opts{Timeout: 1 * time.Microsecond})
	if err != nil {
		t.Fatalf("Expected no error, got: %s.", err)
	}
	json := `{"topicId": "my-topic", "message": "{}"}`
	statusCode, respStatus, responseMessage := producer.Produce([]byte(json), nil)

	const expectedStatusCode = http.StatusGatewayTimeout
	if statusCode != expectedStatusCode {
		t.Errorf("Expected status code %d, got %d.", expectedStatusCode, statusCode)
	}

	const expectedRespStatus = "Failure"
	if respStatus != expectedRespStatus {
		t.Errorf("Expected response status %s, got %s.", expectedRespStatus, respStatus)
	}

	const expectedResponseMessage = "[GooglePubSub] error :: Failed to publish:context deadline exceeded"
	if responseMessage != expectedResponseMessage {
		t.Errorf("Expected response message %s, got %s.", expectedResponseMessage, responseMessage)
	}
}

func TestUnsupportedCredentials(t *testing.T) {
	config := map[string]any{
		"ProjectId": projectId,
		"EventToTopicMap": []map[string]string{
			{"to": topic},
		},
		"Credentials": "{\"installed\":{\"client_id\":\"1234.apps.googleusercontent.com\",\"project_id\":\"project_id\",\"auth_uri\":\"https://accounts.google.com/o/oauth2/auth\",\"token_uri\":\"https://oauth2.googleapis.com/token\",\"auth_provider_x509_cert_url\":\"https://www.googleapis.com/oauth2/v1/certs\",\"client_secret\":\"client_secret\",\"redirect_uris\":[\"urn:ietf:wg:oauth:2.0:oob\",\"http://localhost\"]}}",
	}
	destination := backendconfig.DestinationT{Config: config}

	_, err := NewProducer(&destination, common.Opts{})

	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "client_credentials.json file is not supported")
}

func TestNewProducer_TestConfig(t *testing.T) {
	destination := backendconfig.DestinationT{
		ID:          "dest-id",
		WorkspaceID: "ws-id",
		DestinationDefinition: backendconfig.DestinationDefinitionT{
			Name: "GOOGLEPUBSUB",
		},
		Config: map[string]any{
			"projectId":       projectId,
			"eventToTopicMap": []map[string]string{{"to": topic}},
			"testConfig":      map[string]any{"endpoint": "localhost:8085"},
		},
	}

	t.Run("off by default: not counted and accepted", func(t *testing.T) {
		statsStore, err := memstats.New()
		require.NoError(t, err)
		producer, err := newProducer(config.New(), statsStore, &destination, common.Opts{})
		require.NoError(t, err)
		if producer != nil {
			require.NoError(t, producer.Close())
		}
		require.Empty(t, statsStore.GetAll())
	})

	t.Run("report: counted and accepted", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.GOOGLEPUBSUB.testConfigMode", "report")
		statsStore, err := memstats.New()
		require.NoError(t, err)
		producer, err := newProducer(conf, statsStore, &destination, common.Opts{})
		require.NoError(t, err)
		require.NoError(t, producer.Close())
		require.EqualValues(t, 1, statsStore.Get(testconfig.MetricName, stats.Tags{
			"destType": "GOOGLEPUBSUB", "workspaceId": "ws-id", "destinationId": "dest-id", "field": "testConfig", "blocked": "false",
		}).LastValue())
	})

	t.Run("block: refused and counted", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.GOOGLEPUBSUB.testConfigMode", "block")
		statsStore, err := memstats.New()
		require.NoError(t, err)
		_, err = newProducer(conf, statsStore, &destination, common.Opts{})
		require.ErrorIs(t, err, testconfig.ErrBlocked)
		require.ErrorContains(t, err, "testConfig")
		require.EqualValues(t, 1, statsStore.Get(testconfig.MetricName, stats.Tags{
			"destType": "GOOGLEPUBSUB", "workspaceId": "ws-id", "destinationId": "dest-id", "field": "testConfig", "blocked": "true",
		}).LastValue())
	})
}

// TestNewProducer_ConfigurationValidation tests producer creation with various configuration scenarios
func TestNewProducer_ConfigurationValidation(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name        string
		config      map[string]any
		opts        common.Opts
		wantErr     bool
		errorSubstr string
	}{
		{
			name: "valid configuration with test endpoint",
			config: map[string]any{
				"ProjectId": projectId,
				"EventToTopicMap": []map[string]string{
					{"to": topic},
				},
				"TestConfig": TestConfig{Endpoint: "localhost:8085"},
			},
			opts:    common.Opts{Timeout: 10 * time.Second},
			wantErr: false,
		},
		{
			name: "missing project ID should fail",
			config: map[string]any{
				"EventToTopicMap": []map[string]string{
					{"to": topic},
				},
			},
			opts:        common.Opts{Timeout: 10 * time.Second},
			wantErr:     true,
			errorSubstr: "missing projectId",
		},
		{
			name: "empty project ID should fail",
			config: map[string]any{
				"ProjectId": "",
				"EventToTopicMap": []map[string]string{
					{"to": topic},
				},
			},
			opts:        common.Opts{Timeout: 10 * time.Second},
			wantErr:     true,
			errorSubstr: "missing projectId",
		},
		{
			name: "invalid JSON config should fail marshalling",
			config: map[string]any{
				"ProjectId": make(chan int), // This will cause JSON marshaling to fail
			},
			opts:        common.Opts{Timeout: 10 * time.Second},
			wantErr:     true,
			errorSubstr: "marshalling destination config",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			destination := backendconfig.DestinationT{Config: tc.config}
			producer, err := NewProducer(&destination, tc.opts)

			if tc.wantErr {
				require.Error(t, err)
				if tc.errorSubstr != "" {
					require.Contains(t, err.Error(), tc.errorSubstr)
				}
				return
			}

			require.NoError(t, err)
			require.NotNil(t, producer)
			require.NotNil(t, producer.client)
			require.NotNil(t, producer.conf)
		})
	}
}

func TestNewProducer_AuthMethods(t *testing.T) {
	// The shared federation helper uses an AWS HTTP client that cannot apply AWS_CA_BUNDLE.
	t.Setenv("AWS_CA_BUNDLE", "")

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	credentials, err := jsonrs.Marshal(map[string]string{
		"type":         "service_account",
		"project_id":   projectId,
		"client_email": "publisher@example.com",
		"private_key": string(pem.EncodeToMemory(&pem.Block{
			Type:  "PRIVATE KEY",
			Bytes: x509.MarshalPKCS1PrivateKey(key),
		})),
	})
	require.NoError(t, err)

	wifConfig := func(field string, value any) map[string]any {
		cfg := map[string]any{
			"projectId":                     projectId,
			"authMethod":                    googleutil.AuthMethodWorkloadIdentityFederation,
			"credentials":                   "not a service account key",
			"workloadIdentityProjectNumber": "123456789",
			"workloadIdentityPoolId":        "pool",
			"workloadIdentityProviderId":    "provider",
		}
		if field != "" {
			if value == nil {
				delete(cfg, field)
			} else {
				cfg[field] = value
			}
		}
		return cfg
	}

	tests := []struct {
		name    string
		config  map[string]any
		wantErr string
	}{
		{name: "legacy key", config: map[string]any{"projectId": projectId, "credentials": string(credentials)}},
		{name: "explicit key", config: map[string]any{"projectId": projectId, "authMethod": "serviceAccountKey", "credentials": string(credentials)}},
		{name: "WIF without key", config: wifConfig("", nil)},
		{name: "WIF with impersonation", config: wifConfig("workloadIdentityTargetServiceAccount", "publisher@example.com")},
		{name: "missing WIF project number", config: wifConfig("workloadIdentityProjectNumber", nil), wantErr: "project number is required"},
		{name: "missing WIF pool", config: wifConfig("workloadIdentityPoolId", nil), wantErr: "pool id is required"},
		{name: "missing WIF provider", config: wifConfig("workloadIdentityProviderId", nil), wantErr: "provider id is required"},
		{name: "test endpoint takes precedence over WIF", config: map[string]any{
			"projectId":  projectId,
			"authMethod": googleutil.AuthMethodWorkloadIdentityFederation,
			"testConfig": TestConfig{Endpoint: "localhost:8085"},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			destination := backendconfig.DestinationT{WorkspaceID: "workspace-123", Config: tt.config}
			producer, err := NewProducer(&destination, common.Opts{})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, producer.client.pbs)
			require.NoError(t, producer.Close())
		})
	}
}

// TestProduce_MessageValidation tests the Produce method with various message validation scenarios
func TestProduce_MessageValidation(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	pool.MaxWait = 2 * time.Minute

	testConfig, err := SetupTestGooglePubSub(pool, t)
	require.NoError(t, err)

	baseConfig := map[string]any{
		"ProjectId": projectId,
		"EventToTopicMap": []map[string]string{
			{"to": topic},
		},
		"TestConfig": testConfig,
	}

	testCases := []struct {
		name               string
		jsonData           string
		expectedStatusCode int
		expectedRespStatus string
		expectedMessage    string
	}{
		{
			name:               "valid message should succeed",
			jsonData:           `{"topicId": "my-topic", "message": {"key": "value"}}`,
			expectedStatusCode: http.StatusOK,
			expectedRespStatus: "Success",
			expectedMessage:    "Message publish with serverID",
		},
		{
			name:               "message with attributes should succeed",
			jsonData:           `{"topicId": "my-topic", "message": {"key": "value"}, "attributes": {"attr1": "value1", "attr2": "value2"}}`,
			expectedStatusCode: http.StatusOK,
			expectedRespStatus: "Success",
			expectedMessage:    "Message publish with serverID",
		},
		{
			name:               "missing message should fail with 400",
			jsonData:           `{"topicId": "my-topic"}`,
			expectedStatusCode: http.StatusBadRequest,
			expectedRespStatus: "Failure",
			expectedMessage:    "message from payload not found",
		},
		{
			name:               "missing topic ID should fail with 400",
			jsonData:           `{"message": {"key": "value"}}`,
			expectedStatusCode: http.StatusBadRequest,
			expectedRespStatus: "Failure",
			expectedMessage:    "Topic Id not found",
		},
		{
			name:               "empty topic ID should fail with 400",
			jsonData:           `{"topicId": "", "message": {"key": "value"}}`,
			expectedStatusCode: http.StatusBadRequest,
			expectedRespStatus: "Failure",
			expectedMessage:    "empty topic id string",
		},
		{
			name:               "non-string topic ID should fail with 400",
			jsonData:           `{"topicId": 123, "message": {"key": "value"}}`,
			expectedStatusCode: http.StatusBadRequest,
			expectedRespStatus: "Failure",
			expectedMessage:    "Could not parse topic id to string",
		},
		{
			name:               "topic not found should fail with 400",
			jsonData:           `{"topicId": "non-existent-topic", "message": {"key": "value"}}`,
			expectedStatusCode: http.StatusBadRequest,
			expectedRespStatus: "Failure",
			expectedMessage:    "Topic not found in project",
		},
		{
			name:               "invalid JSON should fail with 400",
			jsonData:           `invalid json`,
			expectedStatusCode: http.StatusBadRequest,
			expectedRespStatus: "Failure",
			expectedMessage:    "[GooglePubSub] error",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			destination := backendconfig.DestinationT{Config: baseConfig}
			producer, err := NewProducer(&destination, common.Opts{Timeout: 10 * time.Second})
			require.NoError(t, err)

			statusCode, respStatus, responseMessage := producer.Produce([]byte(tc.jsonData), nil)

			require.Equal(t, tc.expectedStatusCode, statusCode, "Status code mismatch")
			require.Equal(t, tc.expectedRespStatus, respStatus, "Response status mismatch")
			require.Contains(t, responseMessage, tc.expectedMessage, "Response message should contain expected text")
		})
	}
}

// TestRetryConfiguration_Initialization tests that retry configuration is properly initialized
func TestRetryConfiguration_Initialization(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name                string
		config              map[string]any
		expectedRetryFields int
	}{
		{
			name: "producer should initialize all retry configuration fields",
			config: map[string]any{
				"ProjectId": projectId,
				"EventToTopicMap": []map[string]string{
					{"to": topic},
				},
				"TestConfig": TestConfig{Endpoint: "localhost:8085"},
			},
			expectedRetryFields: 5, // enableRetry, initialInterval, maxInterval, maxElapsedTime, maxRetries
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			destination := backendconfig.DestinationT{Config: tc.config}
			producer, err := NewProducer(&destination, common.Opts{Timeout: 10 * time.Second})
			require.NoError(t, err)

			// Verify all retry configuration fields are properly initialized
			require.NotNil(t, producer.enableRetry, "enableRetry should be initialized")
			require.NotNil(t, producer.retryInitialInterval, "retryInitialInterval should be initialized")
			require.NotNil(t, producer.retryMaxInterval, "retryMaxInterval should be initialized")
			require.NotNil(t, producer.retryMaxElapsedTime, "retryMaxElapsedTime should be initialized")
			require.NotNil(t, producer.retryMaxRetries, "retryMaxRetries should be initialized")

			// Test that retry configuration can be loaded and has reasonable values
			initialInterval := producer.retryInitialInterval.Load()
			maxInterval := producer.retryMaxInterval.Load()
			maxElapsedTime := producer.retryMaxElapsedTime.Load()
			maxRetries := producer.retryMaxRetries.Load()

			require.Greater(t, initialInterval, time.Duration(0), "Initial interval should be positive")
			require.Greater(t, maxInterval, time.Duration(0), "Max interval should be positive")
			require.Greater(t, maxElapsedTime, time.Duration(0), "Max elapsed time should be positive")
			require.GreaterOrEqual(t, maxRetries, 0, "Max retries should be non-negative")
		})
	}
}

// TestClose_ProducerCleanup tests that the Close method properly cleans up resources
func TestClose_ProducerCleanup(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name   string
		config map[string]any
	}{
		{
			name: "close should not panic and handle cleanup properly",
			config: map[string]any{
				"ProjectId": projectId,
				"EventToTopicMap": []map[string]string{
					{"to": topic},
				},
				"TestConfig": TestConfig{Endpoint: "localhost:8085"},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			destination := backendconfig.DestinationT{Config: tc.config}
			producer, err := NewProducer(&destination, common.Opts{Timeout: 10 * time.Second})
			require.NoError(t, err)

			// Test that Close doesn't panic and returns no error
			err = producer.Close()
			require.NoError(t, err, "Close should not return an error")
		})
	}
}

func TestGetError_DefaultCase(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name           string
		err            error
		expectedStatus int
	}{
		{
			name:           "regular error should return 500 (codes.Unknown)",
			err:            fmt.Errorf("mock error"),
			expectedStatus: http.StatusInternalServerError,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			statusCode := getError(tc.err)
			require.Equal(t, tc.expectedStatus, statusCode, "Status code should match expected value")
		})
	}
}

func TestGetError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "client credential exchange failure", err: status.Error(codes.Unauthenticated, "transport: per-RPC creds failed: token exchange unavailable"), want: http.StatusServiceUnavailable},
		{name: "plain unauthenticated", err: status.Error(codes.Unauthenticated, "invalid authentication credentials"), want: http.StatusUnauthorized},
		{name: "other error mentioning per-RPC creds failed", err: status.Error(codes.PermissionDenied, "per-RPC creds failed"), want: http.StatusForbidden},
		{name: "canceled", err: status.Error(codes.Canceled, "test"), want: statusClientClosedRequest},
		{name: "deadline exceeded", err: status.Error(codes.DeadlineExceeded, "test"), want: http.StatusGatewayTimeout},
		{name: "not found", err: status.Error(codes.NotFound, "test"), want: http.StatusNotFound},
		{name: "already exists", err: status.Error(codes.AlreadyExists, "test"), want: http.StatusConflict},
		{name: "permission denied", err: status.Error(codes.PermissionDenied, "test"), want: http.StatusForbidden},
		{name: "resource exhausted", err: status.Error(codes.ResourceExhausted, "test"), want: http.StatusTooManyRequests},
		{name: "internal", err: status.Error(codes.Internal, "test"), want: http.StatusInternalServerError},
		{name: "unavailable", err: status.Error(codes.Unavailable, "test"), want: http.StatusServiceUnavailable},
		{name: "unknown", err: status.Error(codes.Unknown, "test"), want: http.StatusInternalServerError},
		{name: "invalid argument", err: status.Error(codes.InvalidArgument, "test"), want: http.StatusInternalServerError},
		{name: "failed precondition", err: status.Error(codes.FailedPrecondition, "test"), want: http.StatusInternalServerError},
		{name: "aborted", err: status.Error(codes.Aborted, "test"), want: http.StatusInternalServerError},
		{name: "out of range", err: status.Error(codes.OutOfRange, "test"), want: http.StatusInternalServerError},
		{name: "unimplemented", err: status.Error(codes.Unimplemented, "test"), want: http.StatusInternalServerError},
		{name: "oversized message", err: fmt.Errorf("publishing: %w", pubsub.ErrOversizedMessage), want: http.StatusBadRequest},
		{name: "data loss", err: status.Error(codes.DataLoss, "test"), want: http.StatusBadRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, getError(tt.err))
		})
	}
}

func TestProduce_AttributeLimits(t *testing.T) {
	producer := newFakeServerProducer(t, func(*pubsubpb.PublishRequest) error { return nil })

	attributes := func(n int) map[string]string {
		m := make(map[string]string, n)
		for i := range n {
			m[fmt.Sprintf("key-%d", i)] = "value"
		}
		return m
	}

	tests := []struct {
		name        string
		attributes  map[string]string
		wantStatus  int
		wantMessage string
	}{
		{name: "value at limit", attributes: map[string]string{"event": strings.Repeat("a", 1024)}, wantStatus: http.StatusOK},
		{name: "value over limit", attributes: map[string]string{"event": strings.Repeat("a", 1025)}, wantStatus: http.StatusBadRequest, wantMessage: `attribute "event" value size is 1025 bytes, limit is 1024`},
		{name: "multi-byte value over limit", attributes: map[string]string{"event": strings.Repeat("é", 513)}, wantStatus: http.StatusBadRequest, wantMessage: `attribute "event" value size is 1026 bytes, limit is 1024`},
		{name: "key at limit", attributes: map[string]string{strings.Repeat("k", 256): "value"}, wantStatus: http.StatusOK},
		{name: "key over limit", attributes: map[string]string{strings.Repeat("k", 257): "value"}, wantStatus: http.StatusBadRequest, wantMessage: "attribute key size is 257 bytes, limit is 256"},
		{name: "reserved key prefix", attributes: map[string]string{"google_click_id": "value"}, wantStatus: http.StatusBadRequest, wantMessage: `attribute key "google_click_id" starts with the reserved prefix "goog"`},
		{name: "reserved key prefix in different case", attributes: map[string]string{"Google_click_id": "value"}, wantStatus: http.StatusBadRequest, wantMessage: `attribute key "Google_click_id" starts with the reserved prefix "goog"`},
		{name: "key shorter than reserved prefix", attributes: map[string]string{"goo": "value"}, wantStatus: http.StatusOK},
		{name: "empty key", attributes: map[string]string{"": "value"}, wantStatus: http.StatusBadRequest, wantMessage: "attribute key is empty"},
		{name: "reserved prefix inside key", attributes: map[string]string{"my_google_id": "value"}, wantStatus: http.StatusOK},
		{name: "count at limit", attributes: attributes(100), wantStatus: http.StatusOK},
		{name: "count over limit", attributes: attributes(101), wantStatus: http.StatusBadRequest, wantMessage: "message has 101 attributes, limit is 100"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload, err := jsonrs.Marshal(map[string]any{"topicId": topic, "message": "{}", "attributes": tt.attributes})
			require.NoError(t, err)
			statusCode, respStatus, responseMessage := producer.Produce(payload, nil)
			require.Equal(t, tt.wantStatus, statusCode, responseMessage)
			require.Equal(t, tt.wantStatus == http.StatusOK, respStatus == "Success", respStatus)
			require.Contains(t, responseMessage, tt.wantMessage)
		})
	}
}

func TestProduce_InvalidMessageInBatch(t *testing.T) {
	const batchSize = 2
	produceBatch := func(t *testing.T, invalidAttribute string) (invalidStatus, validStatus int) {
		t.Helper()
		var requests atomic.Int64
		producer := newFakeServerProducer(t, func(req *pubsubpb.PublishRequest) error {
			requests.Add(1)
			for _, m := range req.Messages {
				if m.Attributes["event"] == "rejected" {
					return status.Error(codes.InvalidArgument, "invalid message")
				}
			}
			return nil
		})
		settings := &producer.client.topicMap[topic].PublishSettings
		settings.CountThreshold = batchSize
		settings.DelayThreshold = 2 * time.Second

		var wg sync.WaitGroup
		produce := func(event string, statusCode *int) {
			wg.Go(func() {
				payload := fmt.Sprintf(`{"topicId": %q, "message": {}, "attributes": {"event": %q}}`, topic, event)
				*statusCode, _, _ = producer.Produce([]byte(payload), nil)
			})
		}
		produce(invalidAttribute, &invalidStatus)
		produce("valid", &validStatus)
		wg.Wait()
		require.EqualValues(t, 1, requests.Load(), "messages should be published in a single request")
		return invalidStatus, validStatus
	}

	t.Run("message over the limits is aborted without affecting the valid one", func(t *testing.T) {
		invalidStatus, validStatus := produceBatch(t, strings.Repeat("a", maxAttributeValueSize+1))
		require.Equal(t, http.StatusBadRequest, invalidStatus)
		require.Equal(t, http.StatusOK, validStatus)
	})

	t.Run("batch rejected by the server is retryable for all its messages", func(t *testing.T) {
		invalidStatus, validStatus := produceBatch(t, "rejected")
		require.Equal(t, http.StatusInternalServerError, invalidStatus)
		require.Equal(t, http.StatusInternalServerError, validStatus)
	})
}

// newFakeServerProducer creates a producer for an in-process Pub/Sub server, which fails the publish requests that
// onPublish returns an error for.
func newFakeServerProducer(t *testing.T, onPublish publishReactor) *GooglePubSubProducer {
	t.Helper()
	srv := pstest.NewServer(pstest.ServerReactorOption{FuncName: "Publish", Reactor: onPublish})
	t.Cleanup(func() { _ = srv.Close() })

	producer, err := NewProducer(&backendconfig.DestinationT{Config: map[string]any{
		"ProjectId":       projectId,
		"EventToTopicMap": []map[string]string{{"to": topic}},
		"TestConfig":      TestConfig{Endpoint: srv.Addr},
	}}, common.Opts{Timeout: 30 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, producer.Close()) })
	_, err = producer.client.pbs.TopicAdminClient.CreateTopic(t.Context(), &pubsubpb.Topic{
		Name: fmt.Sprintf("projects/%s/topics/%s", projectId, topic),
	})
	require.NoError(t, err)
	return producer
}

type publishReactor func(*pubsubpb.PublishRequest) error

func (f publishReactor) React(req any) (handled bool, ret any, err error) {
	err = f(req.(*pubsubpb.PublishRequest))
	return err != nil, nil, err
}

// TestProducerNilClient_ErrorHandling tests behavior when client is nil
func TestProducerNilClient_ErrorHandling(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name               string
		producer           *GooglePubSubProducer
		jsonData           string
		expectedStatusCode int
		expectedRespStatus string
		expectedMessage    string
	}{
		{
			name: "nil client should return 400 with appropriate error message",
			producer: &GooglePubSubProducer{
				client: nil,
				conf:   nil,
			},
			jsonData:           `{"topicId": "my-topic", "message": {"key": "value"}}`,
			expectedStatusCode: http.StatusBadRequest,
			expectedRespStatus: "Failure",
			expectedMessage:    "Could not create producer",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			statusCode, respStatus, responseMessage := tc.producer.Produce([]byte(tc.jsonData), nil)

			require.Equal(t, tc.expectedStatusCode, statusCode, "Status code should be 400 for nil client")
			require.Equal(t, tc.expectedRespStatus, respStatus, "Response status should be Failure")
			require.Contains(t, responseMessage, tc.expectedMessage, "Response message should contain expected error text")
		})
	}
}

// TestProducerWithTimeout_Behavior tests producer behavior with different timeout values
func TestProducerWithTimeout_Behavior(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	pool.MaxWait = 2 * time.Minute

	testConfig, err := SetupTestGooglePubSub(pool, t)
	require.NoError(t, err)

	testCases := []struct {
		name               string
		timeout            time.Duration
		expectedStatusCode int
		expectedBehavior   string
	}{
		{
			name:               "very short timeout should result in 504 gateway timeout",
			timeout:            1 * time.Microsecond,
			expectedStatusCode: http.StatusGatewayTimeout,
			expectedBehavior:   "Gateway Timeout",
		},
		{
			name:               "reasonable timeout should result in 200 success",
			timeout:            10 * time.Second,
			expectedStatusCode: http.StatusOK,
			expectedBehavior:   "Success",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := map[string]any{
				"ProjectId": projectId,
				"EventToTopicMap": []map[string]string{
					{"to": topic},
				},
				"TestConfig": testConfig,
			}
			destination := backendconfig.DestinationT{Config: config}
			producer, err := NewProducer(&destination, common.Opts{Timeout: tc.timeout})
			require.NoError(t, err)

			jsonData := `{"topicId": "my-topic", "message": {"key": "value"}}`
			statusCode, _, _ := producer.Produce([]byte(jsonData), nil)

			require.Equal(t, tc.expectedStatusCode, statusCode, "Status code should match expected value for timeout behavior")
		})
	}
}

type cleaner interface {
	Cleanup(func())
	Log(...any)
}

func SetupTestGooglePubSub(pool *dockertest.Pool, cln cleaner) (*TestConfig, error) {
	var testConfig TestConfig
	pubsubContainer, err := pool.Run("messagebird/gcloud-pubsub-emulator", "latest", []string{
		"PUBSUB_PROJECT1=my-project-id,my-topic1",
	})
	if err != nil {
		return nil, fmt.Errorf("Could not start resource: %s", err)
	}
	cln.Cleanup(func() {
		if err := pool.Purge(pubsubContainer); err != nil {
			cln.Log(fmt.Errorf("could not purge resource: %v", err))
		}
	})
	testConfig.Endpoint = fmt.Sprintf("127.0.0.1:%s", pubsubContainer.GetPort("8681/tcp"))

	client, err := pubsub.NewClient(
		context.Background(),
		projectId,
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		option.WithEndpoint(testConfig.Endpoint))
	if err != nil {
		return nil, err
	}
	if err := pool.Retry(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, err = client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{
			Name: fmt.Sprintf("projects/%s/topics/%s", projectId, topic),
		})
		return err
	}); err != nil {
		return nil, err
	}
	return &testConfig, nil
}

func TestNewProducer_TokenURI(t *testing.T) {
	dest := &backendconfig.DestinationT{
		DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "GOOGLEPUBSUB"},
		Config:                map[string]any{"credentials": `{"type":"service_account","token_uri":"https://attacker.example/token"}`, "projectId": "p"},
	}
	newConf := func(mode string) *config.Config {
		conf := config.New()
		conf.Set("Google.tokenURIMode", mode)
		return conf
	}

	_, err := newProducer(config.New(), stats.NOP, dest, common.Opts{})
	require.NotErrorIs(t, err, testconfig.ErrTokenURI, "off by default")

	_, err = newProducer(newConf("block"), stats.NOP, dest, common.Opts{})
	require.ErrorIs(t, err, testconfig.ErrTokenURI)
}
