package downloader

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

type Downloader interface {
	Download(ctx context.Context, tableName string) ([]string, error)
}

type downloaderImpl struct {
	warehouse  *model.Warehouse
	uploader   warehouseutils.Uploader
	numWorkers int
}

func NewDownloader(
	warehouse *model.Warehouse,
	uploader warehouseutils.Uploader,
	numWorkers int,
) Downloader {
	return &downloaderImpl{
		warehouse: warehouse, uploader: uploader, numWorkers: numWorkers,
	}
}

func (l *downloaderImpl) Download(ctx context.Context, tableName string) ([]string, error) {
	var (
		fileNames     []string
		fileNamesLock sync.RWMutex
	)

	objects, err := l.uploader.GetLoadFilesMetadata(ctx, warehouseutils.GetLoadFilesOptions{Table: tableName})
	if err != nil {
		return nil, fmt.Errorf("getting load files metadata: %w", err)
	}
	useRudderStorage := l.uploader.UseRudderStorage()
	storageProvider := warehouseutils.ObjectStorageType(
		l.warehouse.Destination.DestinationDefinition.Name,
		l.warehouse.Destination.Config,
		useRudderStorage,
	)
	storageConfig := misc.GetObjectStorageConfig(misc.ObjectStorageOptsT{
		Provider: storageProvider, Config: l.warehouse.Destination.Config,
		UseRudderStorage: useRudderStorage, WorkspaceID: l.warehouse.Destination.WorkspaceID,
	})
	if err := testconfig.CheckDestinationStorage(config.Default, stats.Default, &l.warehouse.Destination, storageProvider, useRudderStorage); err != nil {
		return nil, fmt.Errorf("creating filemanager for destination: %w", err)
	}
	dialer := privateip.NewFileManagerDialer(config.Default, storageProvider)
	fileManager, err := filemanager.New(&filemanager.Settings{
		Provider: storageProvider,
		Config:   storageConfig,
		Conf:     config.Default,
		Dialer:   dialer,
	})
	if err != nil {
		return nil, fmt.Errorf("creating filemanager for destination: %w", err)
	}

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(l.numWorkers)

	for _, object := range objects {
		g.Go(func() error {
			objectName, err := l.downloadSingleObject(ctx, fileManager, object)
			if err != nil {
				return fmt.Errorf("downloading object: %w", err)
			}

			fileNamesLock.Lock()
			fileNames = append(fileNames, objectName)
			fileNamesLock.Unlock()
			return nil
		})
	}
	if err = g.Wait(); err != nil {
		return nil, fmt.Errorf("downloading batch: %w", err)
	}
	return fileNames, nil
}

func (l *downloaderImpl) downloadSingleObject(ctx context.Context, fileManager filemanager.FileManager, object warehouseutils.LoadFile) (string, error) {
	var (
		objectName string
		tmpDirPath string
		err        error
		objectFile *os.File
	)

	storageProvider := warehouseutils.ObjectStorageType(l.warehouse.Destination.DestinationDefinition.Name, l.warehouse.Destination.Config, l.uploader.UseRudderStorage())
	if storageProvider == warehouseutils.AlibabaOSS {
		objectName, err = fileManager.GetObjectNameFromLocation(object.Location)
	} else {
		objectName, err = warehouseutils.GetObjectName(object.Location, l.warehouse.Destination.Config, storageProvider)
	}
	if err != nil {
		return "", fmt.Errorf("object name for location: %s, %w", object.Location, err)
	}

	if tmpDirPath, err = misc.GetTmpDir(); err != nil {
		return "", fmt.Errorf("creating tmp dir: %w", err)
	}

	downloadDir, err := warehouseutils.SafeJoin(
		filepath.Join(tmpDirPath, misc.RudderWarehouseLoadUploadsTmp),
		fmt.Sprintf(`%s_%s_%s`, l.warehouse.Destination.DestinationDefinition.Name, l.warehouse.Destination.ID, misc.FastUUID().String()),
	)
	if err != nil {
		return "", fmt.Errorf("load file download directory: %w", err)
	}
	objectPath, err := warehouseutils.SafeJoin(downloadDir, objectName)
	if err != nil {
		return "", fmt.Errorf("load file object name: %w", err)
	}
	if err = os.MkdirAll(filepath.Dir(objectPath), os.ModePerm); err != nil {
		return "", fmt.Errorf("making tmp dir: %w", err)
	}

	if objectFile, err = os.Create(objectPath); err != nil {
		return "", fmt.Errorf("creating file in tmp dir: %w", err)
	}

	if err = fileManager.Download(ctx, objectFile, objectName); err != nil {
		return "", fmt.Errorf("downloading file from object storage: %w", err)
	}

	if err = objectFile.Close(); err != nil {
		return "", fmt.Errorf("closing downloaded file in tmp directory: %w", err)
	}

	return objectFile.Name(), nil
}
