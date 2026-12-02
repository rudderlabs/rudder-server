package googlepubsub

import (
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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
	if os.Getenv(wifCredentialsKey) == "" {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", wifCredentialsKey)
		}
		t.Skipf("%s environment variable not set", wifCredentialsKey)
	}

	var fixture struct {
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
