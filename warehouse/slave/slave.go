package slave

import (
	"context"
	"os"
	"path/filepath"

	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/services/notifier"
	"github.com/rudderlabs/rudder-server/utils/crash"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/warehouse/bcm"
	"github.com/rudderlabs/rudder-server/warehouse/constraints"
	"github.com/rudderlabs/rudder-server/warehouse/encoding"
)

type slaveNotifier interface {
	Subscribe(ctx context.Context, workerId string, jobsBufferSize int) <-chan *notifier.ClaimJob
	RunMaintenance(ctx context.Context) error
	UpdateClaim(ctx context.Context, job *notifier.ClaimJob, response *notifier.ClaimJobResponse)
	RefreshClaim(ctx context.Context, jobId int64) error
}

type Slave struct {
	conf               *config.Config
	log                logger.Logger
	stats              stats.Stats
	notifier           slaveNotifier
	bcManager          *bcm.BackendConfigManager
	constraintsManager *constraints.Manager
	encodingFactory    *encoding.Factory

	config struct {
		noOfSlaveWorkerRoutines config.ValueLoader[int]
	}
}

func New(
	conf *config.Config,
	logger logger.Logger,
	stats stats.Stats,
	notifier slaveNotifier,
	bcManager *bcm.BackendConfigManager,
	constraintsManager *constraints.Manager,
	encodingFactory *encoding.Factory,
) *Slave {
	s := &Slave{}

	s.conf = conf
	s.log = logger
	s.stats = stats
	s.notifier = notifier
	s.bcManager = bcManager
	s.constraintsManager = constraintsManager
	s.encodingFactory = encodingFactory
	s.config.noOfSlaveWorkerRoutines = conf.GetReloadableIntVar(4, 1, "Warehouse.noOfSlaveWorkerRoutines")

	return s
}

func (s *Slave) SetupSlave(ctx context.Context) error {
	slaveID := misc.FastUUID().String()

	// Must run before Subscribe, which starts claiming jobs.
	s.removeLeftoverFiles()

	jobNotificationChannel := s.notifier.Subscribe(ctx, slaveID, s.config.noOfSlaveWorkerRoutines.Load())

	g, gCtx := errgroup.WithContext(ctx)

	for workerIdx := 0; workerIdx <= s.config.noOfSlaveWorkerRoutines.Load()-1; workerIdx++ {
		idx := workerIdx

		g.Go(crash.NotifyWarehouse(func() error {
			slaveWorker := newWorker(s.conf, s.log, s.stats, s.notifier, s.bcManager, s.constraintsManager, s.encodingFactory, idx)
			slaveWorker.start(gCtx, jobNotificationChannel, slaveID)
			return nil
		}))
	}

	g.Go(crash.NotifyWarehouse(func() error {
		return s.notifier.RunMaintenance(gCtx)
	}))

	return g.Wait()
}

// removeLeftoverFiles deletes the staging and load files of jobs that a previous process did not finish.
// Jobs delete their own files when they end, but not if the process is killed, and the tmp dir can outlive the process.
func (s *Slave) removeLeftoverFiles() {
	tmpDir, err := misc.GetTmpDir()
	if err == nil {
		err = os.RemoveAll(filepath.Join(tmpDir, misc.RudderWarehouseJsonUploadsTmp))
	}
	if err != nil {
		s.log.Warnn("Failed to remove leftover files of previous slave jobs", obskit.Error(err))
		return
	}
	s.log.Infon("Removed any leftover files of previous slave jobs", logger.NewStringField("tmpDir", tmpDir))
}
