package suppression

/*
The suppression package manages the user suppression lists of the gateway.

When the full suppression repository is not synced yet and a suppression-backup-service is configured, the
gateway restores the backup service's latest export, which holds the suppressions of the last 30 days. If the
latest export cannot be fetched and restored within backupServiceMaxWait, the gateway syncs the suppressions of
the last 30 days from the data-regulation-service. Setup returns once the first sync is done, or after maxSeedWait.
Meanwhile, a separate badgerdb repository is restored from the full export, retrying until it succeeds, and synced;
the gateway then switches to it.
*/

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/cenkalti/backoff/v5"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/enterprise/suppress-user/model"
	"github.com/rudderlabs/rudder-server/rruntime"
	"github.com/rudderlabs/rudder-server/services/controlplane/identity"
	"github.com/rudderlabs/rudder-server/utils/backoffvoid"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/types"
)

type Factory struct {
	EnterpriseToken string
	Log             logger.Logger
}

// Setup initializes the user suppression feature
func (m *Factory) Setup(ctx context.Context, backendConfig backendconfig.BackendConfig) (types.UserSuppression, error) {
	if m.Log == nil {
		m.Log = logger.NewLogger().Child("enterprise").Child("suppress-user")
	}

	if m.EnterpriseToken == "" {
		m.Log.Infon("Suppress User feature is enterprise only")
		return &NOOP{}, nil
	}

	m.Log.Infon("Setting up Suppress User Feature")
	setupStart := time.Now()

	backendConfig.WaitForConfig(ctx)

	s := &setup{
		log:          m.Log,
		identifier:   backendConfig.Identity(),
		pollInterval: config.GetReloadableDurationVar(300, time.Second, "BackendConfig.Regulations.pollInterval"),
		maxSeedWait:  config.GetDurationVar(5, time.Second, "BackendConfig.Regulations.maxSeedWait"),

		backupServiceMaxWait:       config.GetDurationVar(30, time.Second, "BackendConfig.Regulations.backupServiceMaxWait"),
		latestSyncDuration:         config.GetDurationVar(model.LatestSyncHours, time.Hour, "BackendConfig.Regulations.latestSyncDuration"),
		backupServiceTimeout:       config.GetDurationVar(10, time.Second, "BackendConfig.Regulations.backupServiceTimeout"),
		backupServiceRetryInterval: config.GetDurationVar(2, time.Second, "BackendConfig.Regulations.backupServiceRetryInterval"),
	}

	mode := "memory"
	var repo Repository
	var err error
	if config.GetBoolVar(true, "BackendConfig.Regulations.useBadgerDB") {
		s.fullSuppressionPath, s.latestSuppressionPath, err = getRepoPath()
		if err != nil {
			return nil, fmt.Errorf("could not get repo path: %w", err)
		}
		switch {
		case alreadySynced(s.fullSuppressionPath):
			mode = "alreadySynced"
			repo, err = s.setupFromAPI(ctx)
		case config.IsSet("SUPPRESS_USER_BACKUP_SERVICE_URL"):
			mode = "backupService"
			repo, err = s.setupFromBackupService(ctx)
		default:
			mode = "noBackupService"
			repo, err = s.setupFromAPI(ctx)
		}
	} else {
		repo, err = s.setupInMemory(ctx)
	}
	if err != nil {
		return nil, err
	}
	m.Log.Infon("Suppress User Feature set up", logger.NewStringField("mode", mode), logger.NewDurationField("elapsed", time.Since(setupStart)))
	return newHandler(repo, m.Log), nil
}

// setup holds the values that Setup resolves once, for the helpers that start the suppression repositories.
type setup struct {
	log          logger.Logger
	identifier   identity.Identifier
	pollInterval config.ValueLoader[time.Duration]
	maxSeedWait  time.Duration

	fullSuppressionPath   string
	latestSuppressionPath string

	backupServiceMaxWait       time.Duration
	latestSyncDuration         time.Duration
	backupServiceTimeout       time.Duration
	backupServiceRetryInterval time.Duration
}

// setupFromBackupService restores the backup service's latest export, or syncs the suppressions of the
// last latestSyncDuration from the API when that fails, and returns once the first sync is done, or after
// maxSeedWait. The returned repository switches to the full export once that is restored and synced
// in the background.
func (s *setup) setupFromBackupService(ctx context.Context) (Repository, error) {
	_ = os.RemoveAll(s.fullSuppressionPath)
	_ = os.RemoveAll(s.latestSuppressionPath)

	// Fetching and restoring the latest export is retried until backupServiceMaxWait passes; 4xx responses fail
	// right away. The deadline cancels the download: a restore busy writing stops at its next read, and then its
	// database is closed and removed.
	start := time.Now()
	latestCtx, cancelLatest := context.WithTimeout(ctx, s.backupServiceMaxWait)
	var latestSyncer *Syncer
	var latestRepo Repository
	err := backoffvoid.Retry(latestCtx,
		func() (err error) {
			latestSyncer, latestRepo, err = s.newSyncerFromExport(latestCtx, s.latestSuppressionPath, "latest-export")
			if status, ok := errors.AsType[statusCodeError](err); ok && status < http.StatusInternalServerError {
				return backoff.Permanent(err)
			}
			return err
		},
		backoff.WithBackOff(backoff.NewConstantBackOff(s.backupServiceRetryInterval)),
		backoff.WithMaxElapsedTime(s.backupServiceMaxWait),
	)
	cancelLatest()
	if err == nil {
		s.log.Infon("Latest suppressions export restored", logger.NewDurationField("elapsed", time.Since(start)))
	} else {
		s.log.Warnn("Could not restore the latest suppressions export, syncing the latest suppressions from the API",
			logger.NewDurationField("elapsed", time.Since(start)),
			obskit.Error(err),
		)
		latestSyncer, latestRepo, err = s.newSyncerWithBadgerRepo(s.latestSuppressionPath)
		if err != nil {
			return nil, err
		}
		token, err := model.NewSyncToken(time.Now().Add(-s.latestSyncDuration))
		if err == nil {
			err = latestRepo.Add(nil, token)
		}
		if err != nil {
			_ = latestRepo.Stop()
			return nil, fmt.Errorf("adding the latest sync token: %w", err)
		}
	}

	latestSyncCtx, stopLatestSync := context.WithCancel(ctx)
	latestFirstSyncDone := s.startSyncLoop(latestSyncCtx, latestSyncer, latestRepo, func() {
		if err := os.RemoveAll(s.latestSuppressionPath); err != nil {
			s.log.Errorn("Latest Sync failed: could not remove repo", obskit.Error(err))
		}
		s.log.Infon("Latest suppression sync stopped")
	})

	repo := &RepoSwitcher{Repository: latestRepo}
	latestRepoActive := stats.Default.NewStat("suppress_user_latest_repository_active", stats.GaugeType)
	latestRepoActive.Gauge(1)
	rruntime.Go(func() {
		s.switchToFullExport(ctx, repo, stopLatestSync, latestRepoActive)
	})
	s.waitForFirstSync(ctx, latestFirstSyncDone)
	return repo, nil
}

// switchToFullExport restores the full export, retrying with an exponential backoff from backupServiceRetryInterval
// up to a minute until it is restored or ctx is done, and syncs it. 4xx responses are retried too, since the full
// export is missing until the backup service creates it. After its first successful sync, the full repository is
// marked as synced, repo switches to it, latestRepoActive is set to 0 and stopLatestSync stops the sync of the
// latest repository.
func (s *setup) switchToFullExport(ctx context.Context, repo *RepoSwitcher, stopLatestSync context.CancelFunc, latestRepoActive stats.Gauge) {
	retryBackoff := backoff.NewExponentialBackOff()
	retryBackoff.InitialInterval = s.backupServiceRetryInterval
	retryBackoff.MaxInterval = time.Minute
	var fullSyncer *Syncer
	var fullRepo Repository
	start := time.Now()
	err := backoffvoid.Retry(ctx,
		func() (err error) {
			fullSyncer, fullRepo, err = s.newSyncerFromExport(ctx, s.fullSuppressionPath, "full-export")
			return err
		},
		backoff.WithBackOff(retryBackoff),
		backoff.WithMaxElapsedTime(0),
		backoff.WithNotify(func(err error, next time.Duration) {
			s.log.Errorn("Could not restore the full suppressions export, retrying", logger.NewDurationField("retryIn", next), obskit.Error(err))
		}),
	)
	if err != nil { // ctx is done
		return
	}

	s.log.Infon("Full suppressions export restored", logger.NewDurationField("elapsed", time.Since(start)))
	select {
	case <-s.startSyncLoop(ctx, fullSyncer, fullRepo, nil):
	case <-ctx.Done():
		return
	}

	marker, err := os.Create(filepath.Join(s.fullSuppressionPath, model.SyncDoneMarker))
	if err == nil {
		err = marker.Close()
	}
	if err != nil {
		s.log.Errorn("Could not create sync done marker", obskit.Error(err))
	}
	repo.Switch(fullRepo)
	latestRepoActive.Gauge(0)
	s.log.Infon("Switched to full suppression repository")
	stopLatestSync()
}

// setupFromAPI syncs the full repository from the API and returns it once the first sync is done,
// or after maxSeedWait.
func (s *setup) setupFromAPI(ctx context.Context) (Repository, error) {
	syncer, fullRepo, err := s.newSyncerWithBadgerRepo(s.fullSuppressionPath)
	if err != nil {
		return nil, err
	}
	s.waitForFirstSync(ctx, s.startSyncLoop(ctx, syncer, fullRepo, nil))
	return fullRepo, nil
}

// setupInMemory syncs a memory repository from the API and returns it once the first sync is done,
// or after maxSeedWait.
func (s *setup) setupInMemory(ctx context.Context) (Repository, error) {
	memoryRepo := NewMemoryRepository(s.log)
	syncer, err := s.newSyncer(memoryRepo, s.log)
	if err != nil {
		return nil, err
	}
	s.waitForFirstSync(ctx, s.startSyncLoop(ctx, syncer, memoryRepo, nil))
	return memoryRepo, nil
}

func alreadySynced(repoPath string) bool {
	_, err := os.Stat(filepath.Join(repoPath, model.SyncDoneMarker))
	return err == nil
}

// startSyncLoop runs the sync loop of syncer in the background until ctx is done, and then stops repo and
// calls onStop, if not nil. The returned channel is closed after the first successful sync.
func (s *setup) startSyncLoop(ctx context.Context, syncer *Syncer, repo Repository, onStop func()) <-chan struct{} {
	firstSyncDone := make(chan struct{})
	rruntime.Go(func() {
		syncer.SyncLoop(ctx, func() { close(firstSyncDone) })
		if err := repo.Stop(); err != nil {
			s.log.Warnn("Could not stop suppression repository", obskit.Error(err))
		}
		if onStop != nil {
			onStop()
		}
	})
	return firstSyncDone
}

func (s *setup) waitForFirstSync(ctx context.Context, firstSyncDone <-chan struct{}) {
	select {
	case <-firstSyncDone:
	case <-ctx.Done():
	case <-time.After(s.maxSeedWait):
		s.log.Warnn("First suppression sync not done after period, proceeding...", logger.NewDurationField("period", s.maxSeedWait))
	}
}

// newSyncer returns a syncer of repo for the regulations API.
func (s *setup) newSyncer(repo Repository, log logger.Logger) (*Syncer, error) {
	return NewSyncer(
		config.GetStringVar("https://api.rudderstack.com", "SUPPRESS_USER_BACKEND_URL"),
		s.identifier,
		repo,
		WithLogger(log),
		WithHttpClient(&http.Client{Timeout: config.GetDurationVar(30, time.Second, "HttpClient.suppressUser.timeout")}),
		WithPageSize(config.GetIntVar(5000, 1, "BackendConfig.Regulations.pageSize")),
		WithPollIntervalFn(func() time.Duration { return s.pollInterval.Load() }),
	)
}

func (s *setup) newSyncerWithBadgerRepo(repoPath string) (*Syncer, Repository, error) {
	log := s.log.Withn(logger.NewStringField("repo", filepath.Base(repoPath)))
	repo, err := NewBadgerRepository(repoPath, log)
	if err != nil {
		return nil, nil, fmt.Errorf("could not create badger repository: %w", err)
	}
	syncer, err := s.newSyncer(repo, log)
	if err != nil {
		return nil, nil, err
	}
	return syncer, repo, nil
}

// newSyncerFromExport fetches the backup service's export at endpoint, restores it into a badger repository
// created at repoPath, and returns the repository with its syncer. An export without a token counts as failed,
// since a repository without a token syncs all suppressions from the API. When the restore fails, the repository
// is closed and its directory removed, since a failed restore can leave the database unusable.
func (s *setup) newSyncerFromExport(ctx context.Context, repoPath, endpoint string) (*Syncer, Repository, error) {
	export, err := fetchExport(ctx, endpoint, s.backupServiceTimeout)
	if err != nil {
		return nil, nil, fmt.Errorf("fetching the export: %w", err)
	}
	defer func() { _ = export.Close() }()

	syncer, repo, err := s.newSyncerWithBadgerRepo(repoPath)
	if err != nil {
		return nil, nil, err
	}
	restore := func() error {
		if err := repo.Restore(export); err != nil {
			return fmt.Errorf("restoring the export: %w", err)
		}
		token, err := repo.GetToken()
		if err != nil {
			return fmt.Errorf("getting the export token: %w", err)
		}
		if len(token) == 0 {
			return errors.New("export has no sync token")
		}
		return nil
	}
	if err := restore(); err != nil {
		_ = repo.Stop()
		_ = os.RemoveAll(repoPath)
		return nil, nil, err
	}
	return syncer, repo, nil
}

func getRepoPath() (fullSuppressionPath, latestSuppressionPath string, err error) {
	tmpDir, err := misc.GetTmpDir()
	if err != nil {
		return "", "", fmt.Errorf("could not create tmp dir: %w", err)
	}
	fullSuppressionPath = filepath.Join(tmpDir, "fullSuppression")
	latestSuppressionPath = filepath.Join(tmpDir, "latestSuppression")
	return fullSuppressionPath, latestSuppressionPath, err
}

// statusCodeError is the status code of an export response other than 200.
type statusCodeError int

func (e statusCodeError) Error() string {
	return fmt.Sprintf("unexpected status code: %d", int(e))
}

// fetchExport requests an export from the backup service. The request is canceled when the backup service sends
// nothing for timeout: while connecting, while waiting for the response and during each read of the body. The
// time between reads does not count, and the download has no other time limit, since an export can take long to
// download and restore.
func fetchExport(ctx context.Context, endpoint string, timeout time.Duration) (_ io.ReadCloser, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	idle := time.AfterFunc(timeout, func() { cancel(fmt.Errorf("no data from the backup service for %s", timeout)) })
	defer func() {
		idle.Stop()
		if err != nil {
			cancel(nil)
		}
	}()
	baseURL := config.GetStringVar("https://api.rudderstack.com", "SUPPRESS_USER_BACKUP_SERVICE_URL")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/%s", baseURL, endpoint), http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("could not create request: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("could not perform request: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, statusCodeError(resp.StatusCode)
	}
	return &idleTimeoutBody{ReadCloser: resp.Body, idle: idle, timeout: timeout, cancel: cancel}, nil
}

// idleTimeoutBody runs the idle timer of its request during each read, and cancels the request when closed.
type idleTimeoutBody struct {
	io.ReadCloser
	idle    *time.Timer
	timeout time.Duration
	cancel  context.CancelCauseFunc
}

func (b *idleTimeoutBody) Read(p []byte) (int, error) {
	b.idle.Reset(b.timeout)
	defer b.idle.Stop()
	return b.ReadCloser.Read(p)
}

func (b *idleTimeoutBody) Close() error {
	b.cancel(nil)
	return b.ReadCloser.Close()
}
