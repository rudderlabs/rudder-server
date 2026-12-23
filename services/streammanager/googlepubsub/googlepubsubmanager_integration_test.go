package googlepubsub

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
)

const (
	wifCredentialsKey = "BIGQUERY_WIF_INTEGRATION_TEST_CREDENTIALS"
	// wifTestTopic lives in the fixture's project and grants roles/pubsub.publisher to the
	// impersonated service account and to the fixture workspace's federated principal.
	wifTestTopic = "rudder-server-wif-integration-test"
	// wifOtherWorkspaceID is not the fixture workspace, so both pools must reject it.
	wifOtherWorkspaceID = "2zzzzzzzzzzzzzzzzzzzzzzzzzz"
)

// TestIntegrationWorkloadIdentityFederation publishes to a real Pub/Sub topic using the
// AWS federation setup shared with the BigQuery integration test. It covers service
// account impersonation and federated identities, and checks that another workspace's
// credentials are rejected with a retryable status.
func TestIntegrationWorkloadIdentityFederation(t *testing.T) {
	fixture := loadWIFFixture(t)

	tests := []struct {
		name                 string
		workspaceID          string
		poolID               string
		providerID           string
		targetServiceAccount string
		wantStatusCode       int
	}{
		{
			name:                 "service account impersonation",
			workspaceID:          fixture.WorkspaceID,
			poolID:               fixture.ServiceAccount.PoolID,
			providerID:           fixture.ServiceAccount.ProviderID,
			targetServiceAccount: fixture.ServiceAccount.TargetServiceAccount,
			wantStatusCode:       http.StatusOK,
		},
		{
			name:           "federated identities",
			workspaceID:    fixture.WorkspaceID,
			poolID:         fixture.FederatedIdentities.PoolID,
			providerID:     fixture.FederatedIdentities.ProviderID,
			wantStatusCode: http.StatusOK,
		},
		{
			name:                 "service account impersonation rejects another workspace",
			workspaceID:          wifOtherWorkspaceID,
			poolID:               fixture.ServiceAccount.PoolID,
			providerID:           fixture.ServiceAccount.ProviderID,
			targetServiceAccount: fixture.ServiceAccount.TargetServiceAccount,
			wantStatusCode:       http.StatusServiceUnavailable,
		},
		{
			name:           "federated identities reject another workspace",
			workspaceID:    wifOtherWorkspaceID,
			poolID:         fixture.FederatedIdentities.PoolID,
			providerID:     fixture.FederatedIdentities.ProviderID,
			wantStatusCode: http.StatusServiceUnavailable,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			destination := backendconfig.DestinationT{
				WorkspaceID: tc.workspaceID,
				Config: map[string]any{
					"projectId":                            fixture.ProjectID,
					"authMethod":                           googleutil.AuthMethodWorkloadIdentityFederation,
					"workloadIdentityProjectNumber":        fixture.ProjectNumber,
					"workloadIdentityPoolId":               tc.poolID,
					"workloadIdentityProviderId":           tc.providerID,
					"workloadIdentityTargetServiceAccount": tc.targetServiceAccount,
					"eventToTopicMap": []map[string]string{
						{"to": wifTestTopic},
					},
				},
			}
			producer, err := NewProducer(&destination, common.Opts{Timeout: time.Minute})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, producer.Close()) })

			payload, err := jsonrs.Marshal(map[string]any{
				"topicId": wifTestTopic,
				"message": map[string]string{"source": "rudder-server WIF integration test", "case": tc.name},
			})
			require.NoError(t, err)
			statusCode, _, responseMessage := producer.Produce(payload, nil)
			require.Equal(t, tc.wantStatusCode, statusCode, responseMessage)
			if tc.wantStatusCode != http.StatusOK {
				require.Contains(t, responseMessage, "per-RPC creds failed")
			}
		})
	}
}

// TestIntegrationInvalidAttributes checks the Pub/Sub behaviour that our error handling relies on: it rejects messages
// with invalid attributes, along with the valid messages of the same request. It publishes with the client directly,
// since the producer refuses such messages. No message gets published to the topic.
func TestIntegrationInvalidAttributes(t *testing.T) {
	fixture := loadWIFFixture(t)
	producer, err := NewProducer(&backendconfig.DestinationT{
		WorkspaceID: fixture.WorkspaceID,
		Config: map[string]any{
			"projectId":                            fixture.ProjectID,
			"authMethod":                           googleutil.AuthMethodWorkloadIdentityFederation,
			"workloadIdentityProjectNumber":        fixture.ProjectNumber,
			"workloadIdentityPoolId":               fixture.ServiceAccount.PoolID,
			"workloadIdentityProviderId":           fixture.ServiceAccount.ProviderID,
			"workloadIdentityTargetServiceAccount": fixture.ServiceAccount.TargetServiceAccount,
			"eventToTopicMap":                      []map[string]string{{"to": wifTestTopic}},
		},
	}, common.Opts{Timeout: time.Minute})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, producer.Close()) })
	publisher := producer.client.topicMap[wifTestTopic]
	publisher.PublishSettings.CountThreshold = 2 // each case publishes an invalid and a valid message in one request
	publisher.PublishSettings.DelayThreshold = 10 * time.Second

	tooManyAttributes := make(map[string]string, maxAttributes+1)
	for i := range maxAttributes + 1 {
		tooManyAttributes[fmt.Sprintf("key-%d", i)] = "value"
	}
	tests := []struct {
		name       string
		attributes map[string]string
	}{
		{name: "value over limit", attributes: map[string]string{"event": strings.Repeat("a", maxAttributeValueSize+1)}},
		{name: "key over limit", attributes: map[string]string{strings.Repeat("k", maxAttributeKeySize+1): "value"}},
		{name: "count over limit", attributes: tooManyAttributes},
		{name: "reserved key prefix", attributes: map[string]string{"google_click_id": "value"}},
		{name: "empty key", attributes: map[string]string{"": "value"}},
		{name: "reserved key prefix capitalized", attributes: map[string]string{"Google_click_id": "value"}},
		{name: "reserved key prefix in mixed case", attributes: map[string]string{"gOOgle_click_id": "value"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			invalid := publisher.Publish(ctx, &pubsub.Message{Data: []byte("{}"), Attributes: tc.attributes})
			valid := publisher.Publish(ctx, &pubsub.Message{Data: []byte("{}"), Attributes: map[string]string{"event": "valid"}})

			_, invalidErr := invalid.Get(ctx)
			_, validErr := valid.Get(ctx)
			require.Equal(t, codes.InvalidArgument, status.Code(invalidErr), "invalid message: %v", invalidErr)
			require.Equal(t, codes.InvalidArgument, status.Code(validErr), "valid message: %v", validErr)
			require.Equal(t, http.StatusInternalServerError, getError(validErr))
		})
	}
}

type wifFixture struct {
	ProjectID      string `json:"projectID"`
	ProjectNumber  string `json:"projectNumber"`
	WorkspaceID    string `json:"workspaceID"`
	AWSRoleARN     string `json:"awsRoleARN"`
	ServiceAccount struct {
		PoolID               string `json:"poolID"`
		ProviderID           string `json:"providerID"`
		TargetServiceAccount string `json:"targetServiceAccount"`
	} `json:"serviceAccount"`
	FederatedIdentities struct {
		PoolID     string `json:"poolID"`
		ProviderID string `json:"providerID"`
	} `json:"federatedIdentities"`
}

func loadWIFFixture(t *testing.T) wifFixture {
	t.Helper()
	if os.Getenv(wifCredentialsKey) == "" {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", wifCredentialsKey)
		}
		t.Skipf("%s environment variable not set", wifCredentialsKey)
	}

	var fixture wifFixture
	require.NoError(t, jsonrs.Unmarshal([]byte(os.Getenv(wifCredentialsKey)), &fixture))
	require.NotEmpty(t, fixture.ProjectID)
	require.NotEmpty(t, fixture.ProjectNumber)
	require.NotEmpty(t, fixture.WorkspaceID)
	require.NotEmpty(t, fixture.AWSRoleARN)
	require.NotEmpty(t, fixture.ServiceAccount.PoolID)
	require.NotEmpty(t, fixture.ServiceAccount.ProviderID)
	require.NotEmpty(t, fixture.ServiceAccount.TargetServiceAccount)
	require.NotEmpty(t, fixture.FederatedIdentities.PoolID)
	require.NotEmpty(t, fixture.FederatedIdentities.ProviderID)

	// CI assumes this role with static AWS keys from the default credential chain, as the
	// BigQuery integration test does.
	t.Setenv("RUDDER_GCP_FEDERATION_AWS_ROLE_ARN", fixture.AWSRoleARN)
	t.Setenv("AWS_CA_BUNDLE", "")
	return fixture
}
