package archiver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	kitsync "github.com/rudderlabs/rudder-go-kit/sync"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
)

type fakeJobsDB struct {
	jobsdb.JobsDB
	mu       sync.Mutex
	jobs     []*jobsdb.JobT
	statuses []*jobsdb.JobStatusT
}

func (f *fakeJobsDB) GetUnprocessed(context.Context, jobsdb.GetQueryParams) (jobsdb.JobsResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	jobs := f.jobs
	f.jobs = nil
	return jobsdb.JobsResult{Jobs: jobs}, nil
}

func (f *fakeJobsDB) UpdateJobStatus(_ context.Context, statuses []*jobsdb.JobStatusT) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses = append(f.statuses, statuses...)
	return nil
}

type fakeStorageProvider struct {
	fileManagerErr error
}

func (p fakeStorageProvider) GetFileManager(context.Context, string) (filemanager.FileManager, error) {
	return nil, p.fileManagerErr
}

func (fakeStorageProvider) GetStoragePreferences(context.Context, string) (backendconfig.StoragePreferences, error) {
	return backendconfig.StoragePreferences{GatewayDumps: true}, nil
}

func TestWorkerUploadFailure(t *testing.T) {
	run := func(t *testing.T, fileManagerErr error) *fakeJobsDB {
		t.Helper()
		var wg sync.WaitGroup
		t.Cleanup(wg.Wait)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		limiter := kitsync.NewLimiter(ctx, &wg, "archiver_test", 1, stats.NOP)

		jd := &fakeJobsDB{jobs: []*jobsdb.JobT{
			{JobID: 1, WorkspaceId: "ws", UserID: "u", EventPayload: []byte(`{}`), CreatedAt: time.Now()},
			{JobID: 2, WorkspaceId: "ws", UserID: "u", EventPayload: []byte(`{}`), CreatedAt: time.Now()},
		}}
		w := &worker{
			log:              logger.NOP,
			sourceID:         "source",
			archiveFrom:      "gw",
			jobsDB:           jd,
			payloadLimitFunc: func(limit int64) int64 { return limit },
			storageProvider:  fakeStorageProvider{fileManagerErr: fileManagerErr},
			stats:            stats.NOP,
			fetchLimiter:     limiter,
			uploadLimiter:    limiter,
			updateLimiter:    limiter,
		}
		w.lifecycle.ctx, w.lifecycle.cancel = ctx, cancel
		w.config.payloadLimit = func() int64 { return 1 << 20 }
		w.config.jobsdbMaxRetries = func() int { return 1 }
		w.config.eventsLimit = func() int { return 100 }
		w.config.uploadFrequency = time.Second

		w.Work()
		return jd
	}

	t.Run("refused storage config aborts the jobs", func(t *testing.T) {
		jd := run(t, fmt.Errorf("creating file manager: %w", fmt.Errorf("%w: endpoint", testconfig.ErrBlocked)))
		require.Len(t, jd.statuses, 2)
		for _, status := range jd.statuses {
			require.Equal(t, jobsdb.Aborted.State, status.JobState)
			require.Contains(t, string(status.ErrorResponse), testconfig.ErrBlocked.Error())
		}
	})

	t.Run("denied private endpoint aborts the jobs", func(t *testing.T) {
		jd := run(t, fmt.Errorf("creating file manager: %w", fmt.Errorf("%w: endpoint", privateip.ErrDenied)))
		require.Len(t, jd.statuses, 2)
		for _, status := range jd.statuses {
			require.Equal(t, jobsdb.Aborted.State, status.JobState)
			require.Contains(t, string(status.ErrorResponse), privateip.ErrDenied.Error())
		}
	})

	t.Run("other upload errors leave the jobs unprocessed", func(t *testing.T) {
		jd := run(t, errors.New("storage unavailable"))
		require.Empty(t, jd.statuses)
	})
}
