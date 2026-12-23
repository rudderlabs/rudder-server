package downloader_test

import (
	"bytes"
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/internal/service/loadfiles/downloader"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const (
	wifCredentialsKey = "BIGQUERY_WIF_INTEGRATION_TEST_CREDENTIALS"
	otherWorkspaceID  = "2zzzzzzzzzzzzzzzzzzzzzzzzzz" // well-formed, so only the pool's attribute condition rejects it
)

// wifFixture is the CI workload identity federation setup shared with the BigQuery tests.
type wifFixture struct {
	BucketName     string `json:"bucketName"`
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

// TestDownloaderWorkloadIdentityFederation stages a load file in GCS and downloads it back for a
// warehouse that loads from local files (Postgres here; MSSQL, ClickHouse and Azure Synapse share
// the path), authenticating only through workload identity federation.
func TestDownloaderWorkloadIdentityFederation(t *testing.T) {
	raw := os.Getenv(wifCredentialsKey)
	if raw == "" {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", wifCredentialsKey)
		}
		t.Skipf("%s environment variable not set", wifCredentialsKey)
	}
	var fixture wifFixture
	require.NoError(t, jsonrs.Unmarshal([]byte(raw), &fixture))
	require.NotEmpty(t, fixture.BucketName)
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

	sample, err := os.ReadFile("testdata/sample.csv.gz")
	require.NoError(t, err)

	newDestination := func(workspaceID, poolID, providerID, targetServiceAccount string) backendconfig.DestinationT {
		return backendconfig.DestinationT{
			ID:          "test-destination-id",
			WorkspaceID: workspaceID,
			Config: map[string]any{
				"bucketProvider":                       warehouseutils.GCS,
				"bucketName":                           fixture.BucketName,
				"authMethod":                           "workloadIdentityFederation",
				"workloadIdentityProjectNumber":        fixture.ProjectNumber,
				"workloadIdentityPoolId":               poolID,
				"workloadIdentityProviderId":           providerID,
				"workloadIdentityTargetServiceAccount": targetServiceAccount,
			},
			DestinationDefinition: backendconfig.DestinationDefinitionT{Name: warehouseutils.POSTGRES},
		}
	}

	// newFileManager builds the GCS manager from the destination config with the workspace injected, as staging does.
	newFileManager := func(t *testing.T, dest backendconfig.DestinationT) filemanager.FileManager {
		t.Helper()
		fm, err := filemanager.New(&filemanager.Settings{
			Provider: warehouseutils.GCS,
			Config: misc.GetObjectStorageConfig(misc.ObjectStorageOptsT{
				Provider:    warehouseutils.GCS,
				Config:      dest.Config,
				WorkspaceID: dest.WorkspaceID,
			}),
			Conf: config.Default,
		})
		require.NoError(t, err)
		return fm
	}

	stageAndDownload := func(t *testing.T, dest backendconfig.DestinationT) {
		t.Helper()
		ctx := context.Background()
		fm := newFileManager(t, dest)
		prefix := "rudder-server-wif-integration-test/" + uuid.NewString()

		f, err := os.Open("testdata/sample.csv.gz")
		require.NoError(t, err)
		defer func() { _ = f.Close() }()
		uploaded, err := fm.Upload(ctx, f, prefix)
		require.NoError(t, err)
		// best effort: the test identities can create and read objects but not delete them, so each run
		// leaves its small load file under rudder-server-wif-integration-test/
		t.Cleanup(func() { _ = fm.Delete(context.Background(), []string{uploaded.ObjectName}) })

		lfd := downloader.NewDownloader(
			&model.Warehouse{Destination: dest},
			newMockUploader(t, []warehouseutils.LoadFile{{Location: uploaded.Location}}),
			1,
		)
		fileNames, err := lfd.Download(ctx, "test-table")
		require.NoError(t, err)
		t.Cleanup(func() { misc.RemoveFilePaths(fileNames...) })
		require.Len(t, fileNames, 1)
		downloaded, err := os.ReadFile(fileNames[0])
		require.NoError(t, err)
		require.True(t, bytes.Equal(sample, downloaded), "downloaded load file differs from the uploaded one")
	}

	// deniedForAnotherWorkspace checks that the pool rejects a workspace it was not granted to.
	deniedForAnotherWorkspace := func(t *testing.T, dest backendconfig.DestinationT) {
		t.Helper()
		f, err := os.Open("testdata/sample.csv.gz")
		require.NoError(t, err)
		defer func() { _ = f.Close() }()
		_, err = newFileManager(t, dest).Upload(context.Background(), f, "rudder-server-wif-integration-test/"+uuid.NewString())
		require.ErrorContains(t, err, "rejected by the attribute condition")
	}

	t.Run("service account impersonation", func(t *testing.T) {
		pool := fixture.ServiceAccount
		t.Run("stages and downloads", func(t *testing.T) {
			stageAndDownload(t, newDestination(fixture.WorkspaceID, pool.PoolID, pool.ProviderID, pool.TargetServiceAccount))
		})
		t.Run("another workspace is denied", func(t *testing.T) {
			deniedForAnotherWorkspace(t, newDestination(otherWorkspaceID, pool.PoolID, pool.ProviderID, pool.TargetServiceAccount))
		})
	})

	t.Run("federated identities", func(t *testing.T) {
		pool := fixture.FederatedIdentities
		t.Run("stages and downloads", func(t *testing.T) {
			stageAndDownload(t, newDestination(fixture.WorkspaceID, pool.PoolID, pool.ProviderID, ""))
		})
		t.Run("another workspace is denied", func(t *testing.T) {
			deniedForAnotherWorkspace(t, newDestination(otherWorkspaceID, pool.PoolID, pool.ProviderID, ""))
		})
	})
}
