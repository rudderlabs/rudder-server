package googlecloudfunction

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/idtoken"

	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/services/streammanager/common"
)

const (
	wifCredentialsKey = "BIGQUERY_WIF_INTEGRATION_TEST_CREDENTIALS"
	// wifOtherWorkspaceID is not the fixture workspace, so the pool must reject it.
	wifOtherWorkspaceID = "2zzzzzzzzzzzzzzzzzzzzzzzzzz"
)

// TestIntegrationWorkloadIdentityFederation mints real Google-signed ID tokens through service account
// impersonation, using the AWS federation setup shared with the BigQuery integration test. A local server
// stands in for the function: it validates the token's signature, audience and service account, which is
// what Cloud Run checks before applying the Cloud Run Invoker role.
func TestIntegrationWorkloadIdentityFederation(t *testing.T) {
	if os.Getenv(wifCredentialsKey) == "" {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", wifCredentialsKey)
		}
		t.Skipf("%s environment variable not set", wifCredentialsKey)
	}

	var fixture struct {
		ProjectNumber  string `json:"projectNumber"`
		WorkspaceID    string `json:"workspaceID"`
		AWSRoleARN     string `json:"awsRoleARN"`
		ServiceAccount struct {
			PoolID               string `json:"poolID"`
			ProviderID           string `json:"providerID"`
			TargetServiceAccount string `json:"targetServiceAccount"`
		} `json:"serviceAccount"`
	}
	require.NoError(t, jsonrs.Unmarshal([]byte(os.Getenv(wifCredentialsKey)), &fixture))
	require.NotEmpty(t, fixture.ProjectNumber)
	require.NotEmpty(t, fixture.WorkspaceID)
	require.NotEmpty(t, fixture.AWSRoleARN)
	require.NotEmpty(t, fixture.ServiceAccount.PoolID)
	require.NotEmpty(t, fixture.ServiceAccount.ProviderID)
	require.NotEmpty(t, fixture.ServiceAccount.TargetServiceAccount)

	// CI assumes this role with static AWS keys from the default credential chain, as the
	// BigQuery integration test does.
	t.Setenv("RUDDER_GCP_FEDERATION_AWS_ROLE_ARN", fixture.AWSRoleARN)
	t.Setenv("AWS_CA_BUNDLE", "")

	tests := []struct {
		name           string
		workspaceID    string
		wantStatusCode int
	}{
		{name: "service account impersonation", workspaceID: fixture.WorkspaceID, wantStatusCode: http.StatusOK},
		{name: "rejects another workspace", workspaceID: wifOtherWorkspaceID, wantStatusCode: http.StatusServiceUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var functionURL string
			var requests atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
				if !ok {
					http.Error(w, "missing bearer token", http.StatusUnauthorized)
					return
				}
				payload, err := idtoken.Validate(r.Context(), token, functionURL)
				if err != nil {
					http.Error(w, err.Error(), http.StatusUnauthorized)
					return
				}
				if payload.Claims["email"] != fixture.ServiceAccount.TargetServiceAccount {
					http.Error(w, "unexpected service account", http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()
			functionURL = srv.URL

			producer, err := NewProducer(&backendconfig.DestinationT{
				WorkspaceID: tc.workspaceID,
				Config: map[string]any{
					"googleCloudFunctionUrl":               functionURL,
					"requireAuthentication":                true,
					"authMethod":                           googleutil.AuthMethodWorkloadIdentityFederation,
					"workloadIdentityProjectNumber":        fixture.ProjectNumber,
					"workloadIdentityPoolId":               fixture.ServiceAccount.PoolID,
					"workloadIdentityProviderId":           fixture.ServiceAccount.ProviderID,
					"workloadIdentityTargetServiceAccount": fixture.ServiceAccount.TargetServiceAccount,
				},
			}, common.Opts{})
			require.NoError(t, err)
			defer func() { _ = producer.Close() }()

			statusCode, _, responseMessage := producer.Produce([]byte(validData), nil)
			require.Equal(t, tc.wantStatusCode, statusCode, responseMessage)
			if tc.wantStatusCode != http.StatusOK {
				require.Zero(t, requests.Load(), "the function must not be called without a token")
			}
		})
	}
}
