package slave

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/warehouse/encoding"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestStagingFilePath(t *testing.T) {
	misc.Init()

	setup := func(t *testing.T, destinationID string) (*jobRun, string) {
		t.Helper()
		tmpDir := filepath.Join(t.TempDir(), "tmp")
		t.Setenv("RUDDER_TMPDIR", tmpDir)
		jr := newJobRun(
			basePayload{
				DestinationType:   "POSTGRES",
				DestinationID:     destinationID,
				DestinationConfig: map[string]any{"bucketProvider": "MINIO", "bucketName": "bucket", "endPoint": "localhost:1"},
			},
			7, config.New(), logger.NOP, stats.NOP, encoding.NewFactory(config.New()),
		)
		return jr, filepath.Join(tmpDir, misc.RudderWarehouseJsonUploadsTmp, "_7")
	}

	t.Run("location within the job directory", func(t *testing.T) {
		jr, workerDir := setup(t, "dest1")

		got, err := jr.path(stagingFileInfo{ID: 1, Location: "logs/source/events.json.gz"})
		require.NoError(t, err)
		require.Equal(t, filepath.Join(workerDir, "POSTGRES_dest1", "logs/source/events.json.gz"), got)
		require.DirExists(t, filepath.Dir(got))
	})

	t.Run("location outside the job directory", func(t *testing.T) {
		jr, workerDir := setup(t, "dest1")

		// The job directory exists once any other staging file of the job is downloaded.
		_, err := jr.path(stagingFileInfo{ID: 1, Location: "events.json.gz"})
		require.NoError(t, err)

		target := filepath.Join(workerDir, "existing.json.gz")
		require.NoError(t, os.WriteFile(target, []byte("content"), 0o600))

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // nothing should be downloaded
		downloadErr := jr.downloadStagingFile(ctx, stagingFileInfo{ID: 2, Location: "../existing.json.gz"})

		content, err := os.ReadFile(target)
		require.NoError(t, err)
		require.Equal(t, "content", string(content))
		require.ErrorIs(t, downloadErr, warehouseutils.ErrPathOutsideBaseDir)
	})

	t.Run("destination id outside the worker directory", func(t *testing.T) {
		jr, workerDir := setup(t, "x/../../outside")

		_, err := jr.path(stagingFileInfo{ID: 1, Location: "events.json.gz"})
		require.ErrorIs(t, err, warehouseutils.ErrPathOutsideBaseDir)
		require.NoDirExists(t, filepath.Join(filepath.Dir(workerDir), "outside"))
	})
}
