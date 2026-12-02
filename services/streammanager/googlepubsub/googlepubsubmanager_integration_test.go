package googlepubsub

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
)

// TestIntegrationWorkloadIdentityFederation publishes to a real Pub/Sub topic using
// the AWS federation setup shared with the BigQuery integration test. The target
// service account needs roles/pubsub.publisher on GOOGLEPUBSUB_WIF_INTEGRATION_TEST_TOPIC.
func TestIntegrationWorkloadIdentityFederation(t *testing.T) {
	if os.Getenv("SLOW") != "1" {
		t.Skip("set SLOW=1 to run the live Pub/Sub WIF integration test")
	}
	const credentialsKey = "BIGQUERY_WIF_INTEGRATION_TEST_CREDENTIALS"
	const topicKey = "GOOGLEPUBSUB_WIF_INTEGRATION_TEST_TOPIC"
	for _, key := range []string{credentialsKey, topicKey} {
		if os.Getenv(key) == "" {
			if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
				t.Fatalf("%s environment variable not set", key)
			}
			t.Skipf("%s environment variable not set", key)
		}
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
	}
	require.NoError(t, jsonrs.Unmarshal([]byte(os.Getenv(credentialsKey)), &fixture))
	require.NotEmpty(t, fixture.ProjectID)
	require.NotEmpty(t, fixture.ProjectNumber)
	require.NotEmpty(t, fixture.WorkspaceID)
	require.NotEmpty(t, fixture.AWSRoleARN)
	require.NotEmpty(t, fixture.ServiceAccount.PoolID)
	require.NotEmpty(t, fixture.ServiceAccount.ProviderID)
	require.NotEmpty(t, fixture.ServiceAccount.TargetServiceAccount)

	// CI assumes this role with static AWS keys, as the BigQuery integration test does.
	t.Setenv("RUDDER_GCP_FEDERATION_AWS_ROLE_ARN", fixture.AWSRoleARN)
	t.Setenv("AWS_CA_BUNDLE", "")
	topicID := os.Getenv(topicKey)
	destination := backendconfig.DestinationT{
		WorkspaceID: fixture.WorkspaceID,
		Config: map[string]any{
			"projectId":                            fixture.ProjectID,
			"authMethod":                           googleutil.AuthMethodWorkloadIdentityFederation,
			"workloadIdentityProjectNumber":        fixture.ProjectNumber,
			"workloadIdentityPoolId":               fixture.ServiceAccount.PoolID,
			"workloadIdentityProviderId":           fixture.ServiceAccount.ProviderID,
			"workloadIdentityTargetServiceAccount": fixture.ServiceAccount.TargetServiceAccount,
			"eventToTopicMap": []map[string]string{
				{"to": topicID},
			},
		},
	}
	producer, err := NewProducer(&destination, common.Opts{Timeout: time.Minute})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, producer.Close()) })

	payload, err := jsonrs.Marshal(map[string]any{
		"topicId": topicID,
		"message": map[string]string{"source": "rudder-server WIF integration test"},
	})
	require.NoError(t, err)
	statusCode, responseStatus, responseMessage := producer.Produce(payload, nil)
	require.Equal(t, 200, statusCode, responseMessage)
	require.Equal(t, "Success", responseStatus, responseMessage)
}
