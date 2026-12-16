package downloader_test

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/internal/service/loadfiles/downloader"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestDownloaderObjectOutsideDownloadDir(t *testing.T) {
	testCases := []struct {
		name          string
		destinationID string
		location      string
	}{
		{
			name:          "object name",
			destinationID: "dest1",
			location:      "http://localhost:1/testbucket/../../outside/load.csv.gz",
		},
		{
			name:          "destination id",
			destinationID: "x/../../outside/y",
			location:      "http://localhost:1/testbucket/load.csv.gz",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			t.Setenv("RUDDER_TMPDIR", tmpDir)

			ctx, cancel := context.WithCancel(context.Background())
			cancel() // nothing should be downloaded

			lfd := downloader.NewDownloader(
				&model.Warehouse{
					Destination: backendconfig.DestinationT{
						ID: tc.destinationID,
						Config: map[string]any{
							"bucketName":      "testbucket",
							"accessKeyID":     "key",
							"secretAccessKey": "secret",
							"endPoint":        "localhost:1",
							"bucketProvider":  "MINIO",
						},
						DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "POSTGRES"},
					},
				},
				newMockUploader(t, []warehouseutils.LoadFile{{Location: tc.location}}),
				1,
			)

			_, err := lfd.Download(ctx, "test-table")
			entries, readErr := os.ReadDir(tmpDir)
			require.NoError(t, readErr)
			require.Empty(t, entries, "nothing should be created")
			require.ErrorIs(t, err, warehouseutils.ErrPathOutsideBaseDir)
		})
	}
}
