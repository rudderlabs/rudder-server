package bqstreamallevents

import (
	"context"
	"fmt"
	"os"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/googleutil"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	"github.com/rudderlabs/rudder-server/utils/misc"
	bqhelper "github.com/rudderlabs/rudder-server/warehouse/integrations/bigquery/testhelper"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestStreamWriterIntegration(t *testing.T) {
	if _, exists := os.LookupEnv(bqhelper.TestKey); !exists {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", bqhelper.TestKey)
		}
		t.Skipf("Skipping %s as %s is not set", t.Name(), bqhelper.TestKey)
	}

	credentials, err := bqhelper.GetBQTestCredentials()
	require.NoError(t, err)

	ctx := context.Background()
	namespace := "bqstreamallevents_swtest_" + whutils.RandHex()
	tableName := "pages"
	tableSchema := whutils.ModelTableSchema{"id": "string", "received_at": "datetime", "val": "int"}

	bqClient, err := bigquery.NewClient(
		ctx,
		credentials.ProjectID,
		option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(credentials.Credentials)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = bqClient.Close() })

	dataset := bqClient.Dataset(namespace)
	require.NoError(t, dataset.Create(ctx, &bigquery.DatasetMetadata{Location: credentials.Location}))
	t.Cleanup(func() {
		if err := dataset.DeleteWithContents(ctx); err != nil {
			t.Logf("error deleting dataset: %v", err)
		}
	})
	require.NoError(t, dataset.Table(tableName).Create(ctx, &bigquery.TableMetadata{Schema: toBigQuerySchema(tableSchema)}))

	factory := newTableStreamWriterFactory("test-workspace", "", "", 10, 10*1024*1024)

	t.Run("incompatible credentials", func(t *testing.T) {
		_, err := factory.NewTableStreamWriter(ctx, destConfig{
			ProjectID:   credentials.ProjectID,
			Namespace:   namespace,
			Credentials: "{}",
		}, tableName, tableSchema)
		require.Error(t, err)
	})

	t.Run("append rows end-to-end", func(t *testing.T) {
		tableStreamWriter, err := factory.NewTableStreamWriter(ctx, destConfig{
			ProjectID:   credentials.ProjectID,
			Namespace:   namespace,
			Credentials: credentials.Credentials,
		}, tableName, tableSchema)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tableStreamWriter.Close() })

		md, err := descriptorForSchema(tableSchema)
		require.NoError(t, err)

		encoded, err := encodeRows([]Row{
			{"id": "1", "received_at": "2025-01-02T03:04:05.000Z", "val": 10},
			{"id": "2", "received_at": "2025-01-02T03:04:06.000Z", "val": 20},
		}, md, tableSchema)
		require.NoError(t, err)

		err = tableStreamWriter.AppendRows(ctx, encoded)
		require.NoError(t, err)

		records := bqhelper.RetrieveRecordsFromWarehouse(t, bqClient,
			fmt.Sprintf("SELECT id, val FROM `%s`.`%s` ORDER BY id;", namespace, tableName),
		)
		require.Equal(t, [][]string{{"1", "10"}, {"2", "20"}}, records)
	})
}

func TestStreamWriterAuthOption(t *testing.T) {
	factory := newTableStreamWriterFactory("test-workspace", "arn:aws:iam::123456789012:role/rudder-gcp-federation", "us-east-1", 10, 10*1024*1024)

	t.Run("service account key rejects incompatible credentials", func(t *testing.T) {
		for _, authMethod := range []string{"", "serviceAccountKey"} {
			_, err := factory.authOption(context.Background(), destConfig{AuthMethod: authMethod, Credentials: "{}"})
			require.ErrorContains(t, err, "incompatible credentials")
		}
	})

	t.Run("workload identity federation shares one token source across writers", func(t *testing.T) {
		cfg := destConfig{
			AuthMethod:                    googleutil.AuthMethodWorkloadIdentityFederation,
			WorkloadIdentityProjectNumber: "123456789012",
			WorkloadIdentityPoolID:        "aws-pool",
			WorkloadIdentityProviderID:    "aws-provider",
		}
		first, err := factory.federatedTokenSource(context.Background(), cfg)
		require.NoError(t, err)
		second, err := factory.federatedTokenSource(context.Background(), cfg)
		require.NoError(t, err)
		require.Same(t, first, second)
	})

	t.Run("workload identity federation ignores credentials", func(t *testing.T) {
		_, err := newTableStreamWriterFactory("test-workspace", "", "us-east-1", 10, 10*1024*1024).authOption(context.Background(), destConfig{
			AuthMethod:                    googleutil.AuthMethodWorkloadIdentityFederation,
			Credentials:                   "{}",
			WorkloadIdentityProjectNumber: "123456789012",
			WorkloadIdentityProviderID:    "aws-provider",
		})
		require.ErrorContains(t, err, "workload identity federation: pool id is required")
	})
}

const wifCredentialsKey = "BIGQUERY_WIF_INTEGRATION_TEST_CREDENTIALS"

// TestStreamWriterWorkloadIdentityFederation streams rows into a real table through the AWS federation setup
// shared with the BigQuery warehouse integration test. It covers service account impersonation and federated
// identities, and checks that another workspace is rejected with a retryable error.
func TestStreamWriterWorkloadIdentityFederation(t *testing.T) {
	if os.Getenv(wifCredentialsKey) == "" {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", wifCredentialsKey)
		}
		t.Skipf("Skipping %s as %s is not set", t.Name(), wifCredentialsKey)
	}

	var fixture struct {
		ProjectID      string `json:"projectID"`
		ProjectNumber  string `json:"projectNumber"`
		Location       string `json:"location"`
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

	// the dedicated role path: CI has static AWS keys, which the pod IRSA fallback would reject
	t.Setenv("RUDDER_GCP_FEDERATION_AWS_ROLE_ARN", fixture.AWSRoleARN)
	t.Setenv("AWS_CA_BUNDLE", "")
	roleARN, region := misc.GetRudderGCPFederationAWSRoleAndRegion(config.New())

	ctx := context.Background()
	tableName := "pages"
	tableSchema := whutils.ModelTableSchema{"id": "string", "received_at": "datetime", "val": "int"}

	destConfigFor := func(namespace, poolID, providerID, targetServiceAccount string) destConfig {
		return destConfig{
			ProjectID:                            fixture.ProjectID,
			Namespace:                            namespace,
			AuthMethod:                           googleutil.AuthMethodWorkloadIdentityFederation,
			WorkloadIdentityProjectNumber:        fixture.ProjectNumber,
			WorkloadIdentityPoolID:               poolID,
			WorkloadIdentityProviderID:           providerID,
			WorkloadIdentityTargetServiceAccount: targetServiceAccount,
		}
	}

	// streamThroughFederation creates the dataset and table, then appends rows, authenticating to BigQuery only
	// through workload identity federation.
	streamThroughFederation := func(t *testing.T, poolID, providerID, targetServiceAccount string) {
		t.Helper()
		namespace := "bqstreamallevents_wiftest_" + whutils.RandHex()
		cfg := destConfigFor(namespace, poolID, providerID, targetServiceAccount)

		factory := newTableStreamWriterFactory(fixture.WorkspaceID, roleARN, region, 10, 10*1024*1024)
		authOption, err := factory.authOption(ctx, cfg)
		require.NoError(t, err)
		bqClient, err := bigquery.NewClient(ctx, fixture.ProjectID, authOption)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bqClient.Close() })

		dataset := bqClient.Dataset(namespace)
		require.NoError(t, dataset.Create(ctx, &bigquery.DatasetMetadata{Location: fixture.Location}))
		t.Cleanup(func() {
			if err := dataset.DeleteWithContents(ctx); err != nil {
				t.Logf("error deleting dataset: %v", err)
			}
		})
		require.NoError(t, dataset.Table(tableName).Create(ctx, &bigquery.TableMetadata{Schema: toBigQuerySchema(tableSchema)}))

		tableStreamWriter, err := factory.NewTableStreamWriter(ctx, cfg, tableName, tableSchema)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tableStreamWriter.Close() })

		md, err := descriptorForSchema(tableSchema)
		require.NoError(t, err)
		encoded, err := encodeRows([]Row{
			{"id": "1", "received_at": "2025-01-02T03:04:05.000Z", "val": 10},
			{"id": "2", "received_at": "2025-01-02T03:04:06.000Z", "val": 20},
		}, md, tableSchema)
		require.NoError(t, err)
		require.NoError(t, tableStreamWriter.AppendRows(ctx, encoded))

		records := bqhelper.RetrieveRecordsFromWarehouse(t, bqClient,
			fmt.Sprintf("SELECT id, val FROM `%s`.`%s` ORDER BY id;", namespace, tableName),
		)
		require.Equal(t, [][]string{{"1", "10"}, {"2", "20"}}, records)
	}

	// rejectedForAnotherWorkspace checks that the pool rejects a workspace it was not granted to, and that the
	// failure is retried rather than aborted. Creating the managed stream is the first authenticated call.
	rejectedForAnotherWorkspace := func(t *testing.T, poolID, providerID, targetServiceAccount string) {
		t.Helper()
		cfg := destConfigFor("bqstreamallevents_wiftest_"+whutils.RandHex(), poolID, providerID, targetServiceAccount)
		factory := newTableStreamWriterFactory("2zzzzzzzzzzzzzzzzzzzzzzzzzz", roleARN, region, 10, 10*1024*1024)

		_, err := factory.NewTableStreamWriter(ctx, cfg, tableName, tableSchema)
		require.ErrorContains(t, err, "rejected by the attribute condition")
		require.True(t, credentialFetchFailed(err), err.Error())
		require.False(t, shouldAbort(cfg.AuthMethod, err), err.Error())
	}

	t.Run("service account impersonation", func(t *testing.T) {
		pool := fixture.ServiceAccount
		t.Run("streams rows", func(t *testing.T) {
			streamThroughFederation(t, pool.PoolID, pool.ProviderID, pool.TargetServiceAccount)
		})
		t.Run("another workspace is rejected", func(t *testing.T) {
			rejectedForAnotherWorkspace(t, pool.PoolID, pool.ProviderID, pool.TargetServiceAccount)
		})
	})

	t.Run("federated identities", func(t *testing.T) {
		pool := fixture.FederatedIdentities
		t.Run("streams rows", func(t *testing.T) {
			streamThroughFederation(t, pool.PoolID, pool.ProviderID, "")
		})
		t.Run("another workspace is rejected", func(t *testing.T) {
			rejectedForAnotherWorkspace(t, pool.PoolID, pool.ProviderID, "")
		})
	})
}
