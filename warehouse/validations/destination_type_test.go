package validations_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
	"github.com/rudderlabs/rudder-server/warehouse/validations"
)

// setupTmpDir points the temp dir at a nested directory and returns its root along with the temp dir.
func setupTmpDir(t *testing.T) (root, tmpDir string) {
	t.Helper()

	root = t.TempDir()
	tmpDir = filepath.Join(root, "tmp")
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, misc.RudderTestPayload), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "victim", "empty"), 0o755))
	t.Setenv("RUDDER_TMPDIR", tmpDir)

	misc.Init()
	warehouseutils.Init()
	validations.Init()
	return root, tmpDir
}

func listTree(t *testing.T, root string) (paths []string) {
	t.Helper()

	require.NoError(t, filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		paths = append(paths, path)
		return err
	}))
	return paths
}

func newDestination(destType string) *backendconfig.DestinationT {
	return &backendconfig.DestinationT{
		DestinationDefinition: backendconfig.DestinationDefinitionT{Name: destType},
		Config:                map[string]any{"bucketProvider": "invalid"},
	}
}

func TestValidate_UnsupportedDestinationType(t *testing.T) {
	for _, destType := range []string{
		"",
		"invalid",
		"postgres",
		"POSTGRES/../../../escape/new/file",
		"../../escape/new/file",
		"../../victim/empty/file",
		"/etc/file",
		"S3",
	} {
		for _, path := range []string{"validate", "steps"} {
			t.Run(path+":"+destType, func(t *testing.T) {
				root, _ := setupTmpDir(t)
				before := listTree(t, root)

				res, err := validations.Validate(context.Background(), &model.ValidationRequest{
					Path:        path,
					Step:        "1",
					Destination: newDestination(destType),
				})
				require.NoError(t, err)
				require.Contains(t, res.Error, "unsupported destination type")
				require.Empty(t, res.Data)
				require.Equal(t, before, listTree(t, root))
			})
		}
	}
}

func TestValidate_SupportedDestinationTypes(t *testing.T) {
	setupTmpDir(t)

	require.NotEmpty(t, warehouseutils.PseudoWarehouseDestinationMap)
	for destType := range warehouseutils.PseudoWarehouseDestinationMap {
		t.Run(destType, func(t *testing.T) {
			res, err := validations.Validate(context.Background(), &model.ValidationRequest{
				Path:        "steps",
				Destination: newDestination(destType),
			})
			require.NoError(t, err)
			require.Empty(t, res.Error)
			require.NotEmpty(t, res.Data)
		})
	}
}

func TestCreateTempLoadFile_StaysInsideTestingFolder(t *testing.T) {
	for _, destType := range []string{
		warehouseutils.POSTGRES,
		warehouseutils.BQ,
		warehouseutils.S3Datalake,
		warehouseutils.S3,
		warehouseutils.MINIO,
		"../../escape/new/file",
		"/etc/file",
	} {
		t.Run(destType, func(t *testing.T) {
			_, tmpDir := setupTmpDir(t)

			path, err := validations.CreateTempLoadFile(newDestination(destType))
			require.NoError(t, err)
			require.FileExists(t, path)
			require.Equal(t, filepath.Join(tmpDir, misc.RudderTestPayload), filepath.Dir(path))
		})
	}
}

func TestObjectStorage_RemovesTempFileWhenFileManagerFails(t *testing.T) {
	// The traversal type bypasses validations.Validate to cover the sink on its own.
	for _, destType := range []string{warehouseutils.POSTGRES, "../../victim/empty/file"} {
		t.Run(destType, func(t *testing.T) {
			root, _ := setupTmpDir(t)
			before := listTree(t, root)

			v, err := validations.NewValidator(context.Background(), model.VerifyingObjectStorage, newDestination(destType))
			require.NoError(t, err)
			require.ErrorContains(t, v.Validate(context.Background()), "creating file manager")
			require.Equal(t, before, listTree(t, root))
		})
	}
}
