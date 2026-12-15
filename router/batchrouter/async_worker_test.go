package batchrouter

import (
	"cmp"
	"context"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/ory/dockertest/v3"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	asynccommon "github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	routerutils "github.com/rudderlabs/rudder-server/router/utils"
	destinationdebugger "github.com/rudderlabs/rudder-server/services/debugger/destination"
	oauthv2 "github.com/rudderlabs/rudder-server/services/oauth/v2"
	"github.com/rudderlabs/rudder-server/services/rsources"
	migrator "github.com/rudderlabs/rudder-server/services/sql-migrator"
	"github.com/rudderlabs/rudder-server/services/transientsource"
	"github.com/rudderlabs/rudder-server/testhelper/backendconfigtest"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/tx"
	utilTypes "github.com/rudderlabs/rudder-server/utils/types"
	"github.com/rudderlabs/rudder-server/utils/workerpool"
)

const asyncWorkerTestDestType = "SNOWPIPE_STREAMING"

// fakeAsyncManager records the batches it receives. Its behaviour is set per destination with the hooks below.
type fakeAsyncManager struct {
	destinationID string
	env           *asyncWorkerTestEnv
}

func (m *fakeAsyncManager) Transform(job *jobsdb.JobT) (string, error) {
	m.env.mu.Lock()
	transform := m.env.transform
	m.env.mu.Unlock()
	if transform != nil {
		if err := transform(job); err != nil {
			return "", err
		}
	}
	return asynccommon.GetMarshalledData(string(job.EventPayload), job.JobID)
}

func (m *fakeAsyncManager) Upload(ctx context.Context, input *asynccommon.AsyncUploadInput) asynccommon.AsyncUploadOutput {
	jobIDs := slices.Clone(input.ImportingJobIDs)
	if input.FileName != "" {
		assert.Equal(m.env.t, jobIDs, uploadFileJobIDs(m.env.t, input.FileName), "the upload file holds a line for each job")
	}
	m.env.mu.Lock()
	m.env.uploads[m.destinationID] = append(m.env.uploads[m.destinationID], jobIDs)
	m.env.partNumbers = append(m.env.partNumbers, input.PartFileNumber)
	upload, beforeOutcome := m.env.upload, m.env.beforeOutcome
	m.env.mu.Unlock()
	if beforeOutcome != nil {
		beforeOutcome()
	}
	if upload != nil {
		return upload(ctx, m.destinationID, jobIDs)
	}
	return asynccommon.AsyncUploadOutput{DestinationID: m.destinationID, SucceededJobIDs: jobIDs}
}

func (m *fakeAsyncManager) Poll(ctx context.Context, input asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
	m.env.mu.Lock()
	m.env.polls[m.destinationID]++
	poll, beforeOutcome := m.env.poll, m.env.beforeOutcome
	m.env.mu.Unlock()
	if beforeOutcome != nil {
		beforeOutcome()
	}
	if poll != nil {
		return poll(ctx, m.destinationID, input)
	}
	return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true}
}

func (m *fakeAsyncManager) GetUploadStats(input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse {
	m.env.mu.Lock()
	stats := m.env.uploadStats
	m.env.mu.Unlock()
	if stats != nil {
		return stats(m.destinationID, input)
	}
	return asynccommon.GetUploadStatsResponse{StatusCode: http.StatusOK}
}

// uploadFileJobIDs returns the job IDs of the lines of an upload file
func uploadFileJobIDs(t *testing.T, fileName string) []int64 {
	content, err := os.ReadFile(fileName)
	if !assert.NoError(t, err) {
		return nil
	}
	lines := strings.Split(strings.TrimSuffix(string(content), "\n"), "\n")
	return lo.Map(lines, func(line string, _ int) int64 { return gjson.Get(line, "metadata.job_id").Int() })
}

// fakeReporting records the reported metrics
type fakeReporting struct {
	utilTypes.Reporting
	env *asyncWorkerTestEnv
}

func (r *fakeReporting) Report(_ context.Context, metrics []*utilTypes.PUReportedMetric, _ *tx.Tx) error {
	r.env.set(func() { r.env.reports = append(r.env.reports, metrics...) })
	return nil
}

type asyncWorkerTestEnv struct {
	t             *testing.T
	pg            *postgres.Resource
	prefix        string
	db            jobsdb.JobsDB
	addDS         chan time.Time
	configs       map[string]backendconfig.ConfigT
	dests         []string
	adaptiveLimit func(int64) int64 // the batch router's, if set

	mu          sync.Mutex
	uploads     map[string][][]int64 // destinationID -> job IDs of each upload
	polls       map[string]int
	partNumbers []int // part number of each upload
	managerErr  error // why managers can't be created
	transform   func(job *jobsdb.JobT) error
	upload      func(ctx context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput
	poll        func(ctx context.Context, destinationID string, input asynccommon.AsyncPoll) asynccommon.PollStatusResponse
	uploadStats func(destinationID string, input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse
	// called by the managers before they return the outcome of an upload or a poll
	beforeOutcome func()
	reports       []*utilTypes.PUReportedMetric
}

func newAsyncWorkerTestEnv(t *testing.T, pg *postgres.Resource, destinations int) *asyncWorkerTestEnv {
	misc.Init()
	config.Reset()
	t.Cleanup(config.Reset)
	config.Set("BatchRouter."+asyncWorkerTestDestType+".pollStatusLoopSleep", "10ms")
	config.Set("BatchRouter.asyncUploadTimeout", "200ms")
	config.Set("BatchRouter.maxEventsInABatch", 10)
	config.Set("BatchRouter.maxPayloadSizeInBytes", 1_000_000)
	config.Set("BatchRouter.minIdleSleep", "1ms")
	config.Set("BatchRouter.uploadFreq", "10ms")
	config.Set("BatchRouter.pingFrequency", "10ms")
	config.Set("Router.jobRetention", "175200h")
	config.Set("JobsDB.maxDSSize", 1) // so that rotate always adds a dataset
	// read cursors, which fail the test if they turn themselves off
	config.Set("JobsDB.readCursor.mode", "on")
	config.Set("JobsDB.readCursor.panicOnDisable", true)

	tablePrefix := fmt.Sprintf("brt_%d", time.Now().UnixNano())
	addDS, never := make(chan time.Time), make(chan time.Time)
	handle := jobsdb.NewForReadWrite(tablePrefix, jobsdb.WithDBHandle(pg.DB), jobsdb.WithStats(stats.NOP),
		jobsdb.WithTriggerAddNewDS(func() <-chan time.Time { return addDS }), jobsdb.WithDSLimit(config.GetReloadableIntVar(0, 1, "JobsDB.dsLimit")))
	handle.TriggerCompaction = func() <-chan time.Time { return never }
	db := jobsdb.NewReadCursor(handle, handle)
	require.NoError(t, db.Start())
	t.Cleanup(func() {
		db.Stop()
		handle.Close()
	})

	env := &asyncWorkerTestEnv{
		t:       t,
		pg:      pg,
		prefix:  tablePrefix,
		db:      db,
		addDS:   addDS,
		uploads: map[string][][]int64{},
		polls:   map[string]int{},
	}
	source := backendconfigtest.NewSourceBuilder().WithID("source-1").WithWorkspaceID("workspace-1")
	for i := range destinations {
		dest := backendconfigtest.NewDestinationBuilder(asyncWorkerTestDestType).WithID(fmt.Sprintf("dest-%d", i)).Build()
		source.WithConnection(dest)
		env.dests = append(env.dests, dest.ID)
	}
	env.configs = map[string]backendconfig.ConfigT{
		"workspace-1": backendconfigtest.NewConfigBuilder().WithWorkspaceID("workspace-1").WithSource(source.Build()).Build(),
	}
	return env
}

// setup sets up a batch router without starting its main loop
func (env *asyncWorkerTestEnv) setup() (brt *Handle, stop func()) {
	brt = &Handle{
		adaptiveLimit: env.adaptiveLimit,
		asyncManagerFactory: func(_ *config.Config, _ logger.Logger, _ stats.Stats, destination *backendconfig.DestinationT, _ backendconfig.BackendConfig, _ oauthv2.SecretVersionProvider) (asynccommon.AsyncDestinationManager, error) {
			env.mu.Lock()
			defer env.mu.Unlock()
			return &fakeAsyncManager{destinationID: destination.ID, env: env}, env.managerErr
		},
	}
	brt.Setup(asyncWorkerTestDestType, backendconfigtest.NewStaticLibrary(env.configs), env.db, &fakeReporting{env: env},
		transientsource.NewEmptyService(), rsources.NewNoOpService(), rsources.NewStaticSyncSettingDelegate("", nil),
		destinationdebugger.NewNoOpService(), config.Default)
	<-brt.backendConfigInitialized
	var once sync.Once
	stop = func() { once.Do(brt.Shutdown) }
	env.t.Cleanup(stop)
	return brt, stop
}

// newWorker returns the worker of the first destination, which works only when the test calls it.
func (env *asyncWorkerTestEnv) newWorker() *asyncWorker {
	brt, _ := env.setup()
	return brt.asyncWorkerSupplier(env.t.Context())(env.dests[0]).(*asyncWorker)
}

// start starts a batch router. Stopping it simulates a restart.
func (env *asyncWorkerTestEnv) start() (stop func()) {
	brt, stop := env.setup()
	brt.Start()
	return stop
}

// replaceManager replaces the manager of a destination, as a config update does. The new manager records its calls
// under its own ID.
func (env *asyncWorkerTestEnv) replaceManager(brt *Handle, destinationID, managerID string) {
	brt.configSubscriberMu.Lock()
	defer brt.configSubscriberMu.Unlock()
	destinations := maps.Clone(brt.asyncDestinations)
	updated := *destinations[destinationID]
	updated.manager = &fakeAsyncManager{destinationID: managerID, env: env}
	destinations[destinationID] = &updated
	brt.asyncDestinations = destinations
}

// releaser returns a function that closes the channel. The channel is also closed at cleanup, before batch routers that
// are already started stop, so that a failed test doesn't hang.
func (env *asyncWorkerTestEnv) releaser(ch chan struct{}) (release func()) {
	var once sync.Once
	release = func() { once.Do(func() { close(ch) }) }
	env.t.Cleanup(release)
	return release
}

func (env *asyncWorkerTestEnv) storeJobs(destinationID string, n int) {
	env.storeSourceJobs("source-1", destinationID, n)
}

// storeInDatasets stores jobs in as many datasets as sizes
func (env *asyncWorkerTestEnv) storeInDatasets(destinationID string, sizes ...int) {
	for i, n := range sizes {
		if i > 0 {
			env.rotate()
		}
		env.storeJobs(destinationID, n)
	}
}

// rotate seals the last dataset, so that the jobs stored next go to a new one
func (env *asyncWorkerTestEnv) rotate() {
	env.addDS <- time.Now()
	env.addDS <- time.Now() // the loop takes the second only after it handled the first
}

func (env *asyncWorkerTestEnv) storeSourceJobs(sourceID, destinationID string, n int) {
	jobs := make([]*jobsdb.JobT, n)
	for i := range jobs {
		jobs[i] = &jobsdb.JobT{
			UUID:         uuid.New(),
			UserID:       "user",
			WorkspaceId:  "workspace-1",
			EventPayload: fmt.Appendf(nil, `{"type":"track","event":"e%d"}`, i), // unique among the jobs stored together, so that a sample event tells its job
			Parameters:   fmt.Appendf(nil, `{"source_id":%q,"destination_id":%q,"receivedAt":%q}`, sourceID, destinationID, time.Now().Format(misc.RFC3339Milli)),
			CustomVal:    asyncWorkerTestDestType,
			CreatedAt:    time.Now(),
			ExpireAt:     time.Now(),
		}
	}
	require.NoError(env.t, env.db.Store(context.Background(), jobs))
}

// datasets returns the union of the tables of a kind, jobs or job_status, of all datasets
func (env *asyncWorkerTestEnv) datasets(kind string) string {
	rows, err := env.pg.DB.Query(`SELECT tablename FROM pg_tables WHERE tablename LIKE $1`, env.prefix+"_"+kind+"_%")
	require.NoError(env.t, err)
	defer func() { _ = rows.Close() }()
	var tables []string
	for rows.Next() {
		var table string
		require.NoError(env.t, rows.Scan(&table))
		tables = append(tables, fmt.Sprintf("SELECT * FROM %q", table))
	}
	require.NoError(env.t, rows.Err())
	return "(" + strings.Join(tables, " UNION ALL ") + ")"
}

// lastStatus is the state and attempt of the last status of a job. A job without status has an empty state.
type lastStatus struct {
	state   string
	attempt int
}

// lastStatuses returns the last status of each job of the destination
func (env *asyncWorkerTestEnv) lastStatuses(destinationID string) map[int64]lastStatus {
	rows, err := env.pg.DB.Query(fmt.Sprintf(`SELECT j.job_id, coalesce(s.job_state, ''), coalesce(s.attempt, 0) FROM %s j
		LEFT JOIN (SELECT DISTINCT ON (job_id) job_id, job_state, attempt FROM %s s ORDER BY job_id, id DESC) s ON s.job_id = j.job_id
		WHERE j.parameters->>'destination_id' = $1`, env.datasets("jobs"), env.datasets("job_status")), destinationID)
	require.NoError(env.t, err)
	defer func() { _ = rows.Close() }()
	statuses := map[int64]lastStatus{}
	for rows.Next() {
		var id int64
		var status lastStatus
		require.NoError(env.t, rows.Scan(&id, &status.state, &status.attempt))
		statuses[id] = status
	}
	require.NoError(env.t, rows.Err())
	return statuses
}

// jobsInState returns the IDs of the destination's jobs whose last status is the given state
func (env *asyncWorkerTestEnv) jobsInState(destinationID string, states ...string) []int64 {
	ids := lo.Keys(lo.PickBy(env.lastStatuses(destinationID), func(_ int64, s lastStatus) bool { return slices.Contains(states, s.state) }))
	slices.Sort(ids)
	return ids
}

// failures returns the number of failed statuses of each job of the destination that ever failed
func (env *asyncWorkerTestEnv) failures(destinationID string) map[int64]int {
	rows, err := env.pg.DB.Query(fmt.Sprintf(`SELECT s.job_id, count(*) FROM %s s JOIN %s j ON s.job_id = j.job_id
		WHERE j.parameters->>'destination_id' = $1 AND s.job_state = 'failed' GROUP BY s.job_id`, env.datasets("job_status"), env.datasets("jobs")), destinationID)
	require.NoError(env.t, err)
	defer func() { _ = rows.Close() }()
	failures := map[int64]int{}
	for rows.Next() {
		var id int64
		var n int
		require.NoError(env.t, rows.Scan(&id, &n))
		failures[id] = n
	}
	require.NoError(env.t, rows.Err())
	return failures
}

func (env *asyncWorkerTestEnv) uploadsOf(destinationID string) [][]int64 {
	env.mu.Lock()
	defer env.mu.Unlock()
	return slices.Clone(env.uploads[destinationID])
}

// importAll makes uploads leave all their jobs importing, as import-1
func (env *asyncWorkerTestEnv) importAll() {
	env.set(func() {
		env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
			return asynccommon.AsyncUploadOutput{
				DestinationID:       destinationID,
				ImportingJobIDs:     jobIDs,
				ImportingParameters: fmt.Appendf(nil, `{"importId":"import-1","importCount":%d}`, len(jobIDs)),
			}
		}
	})
}

// pollWith makes polls return the given response
func (env *asyncWorkerTestEnv) pollWith(resp asynccommon.PollStatusResponse) {
	env.set(func() {
		env.poll = func(context.Context, string, asynccommon.AsyncPoll) asynccommon.PollStatusResponse { return resp }
	})
}

func (env *asyncWorkerTestEnv) pollsOf(destinationID string) int {
	env.mu.Lock()
	defer env.mu.Unlock()
	return env.polls[destinationID]
}

func (env *asyncWorkerTestEnv) requireJobsInState(destinationID, state string, n int) {
	env.t.Helper()
	require.Eventually(env.t, func() bool { return len(env.jobsInState(destinationID, state)) == n }, 30*time.Second, 10*time.Millisecond)
}

func (env *asyncWorkerTestEnv) set(f func()) {
	env.mu.Lock()
	defer env.mu.Unlock()
	f()
}

// requireSamples requires that each reported sample event is the payload of a job that had the reported status, and
// that the given statuses were reported.
func (env *asyncWorkerTestEnv) requireSamples(statuses ...string) {
	env.t.Helper()
	jobOf := map[string]int64{} // payload -> job ID
	rows, err := env.pg.DB.Query(fmt.Sprintf(`SELECT job_id, event_payload FROM %s j`, env.datasets("jobs")))
	require.NoError(env.t, err)
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id int64
		var payload string
		require.NoError(env.t, rows.Scan(&id, &payload))
		jobOf[payload] = id
	}
	require.NoError(env.t, rows.Err())
	var reported []string
	env.set(func() {
		for _, m := range env.reports {
			jobID, ok := jobOf[string(m.StatusDetail.SampleEvent)]
			require.True(env.t, ok, "the sample event of a %s report is the payload of a job", m.StatusDetail.Status)
			var n int
			require.NoError(env.t, env.pg.DB.QueryRow(fmt.Sprintf(`SELECT count(*) FROM %s s WHERE job_id = $1 AND job_state = $2`, env.datasets("job_status")),
				jobID, m.StatusDetail.Status).Scan(&n))
			require.Positive(env.t, n, "the sample event of a %s report is the payload of a job that had that status", m.StatusDetail.Status)
			reported = append(reported, m.StatusDetail.Status)
		}
	})
	require.Subset(env.t, reported, statuses)
}

// setStatuses writes a status for each of the unprocessed jobs with the given IDs
func (env *asyncWorkerTestEnv) setStatuses(ids []int64, status func(job *jobsdb.JobT, i int) *jobsdb.JobStatusT) {
	res, err := env.db.GetUnprocessed(context.Background(), jobsdb.GetQueryParams{CustomValFilters: []string{asyncWorkerTestDestType}, JobsLimit: 1000})
	require.NoError(env.t, err)
	jobs := lo.Filter(res.Jobs, func(job *jobsdb.JobT, _ int) bool { return slices.Contains(ids, job.JobID) })
	require.Len(env.t, jobs, len(ids))
	require.NoError(env.t, env.db.UpdateJobStatus(context.Background(), lo.Map(jobs, status)))
}

// outcomes of the fake destination for a job, besides job states
const (
	leftOut    = ""            // the manager leaves the job out of the outcome
	importLost = "import lost" // the job goes to an import whose ID can't be found
)

// destination makes the managers give each job the outcome that atUpload, then atImport, return for it, given the
// number of its earlier uploads: a job state, leftOut, or importLost at upload. It also requires that no job goes out
// before an older job that waits to be retried.
func (env *asyncWorkerTestEnv) destination(atUpload, atImport func(jobID int64, earlier int) string) {
	uploads := map[int64]int{} // job ID -> uploads so far
	retrying := map[int64]bool{}
	env.set(func() {
		env.upload = func(_ context.Context, destinationID string, ids []int64) asynccommon.AsyncUploadOutput {
			env.mu.Lock()
			defer env.mu.Unlock()
			for id := range retrying {
				assert.True(env.t, slices.Contains(ids, id) || id > slices.Max(ids), "job %d goes out before the older job %d, which waits to be retried", slices.Max(ids), id)
			}
			out := asynccommon.AsyncUploadOutput{DestinationID: destinationID, FailedReason: "failed", AbortReason: "aborted"}
			var lost bool
			for _, id := range ids {
				delete(retrying, id)
				switch atUpload(id, uploads[id]) {
				case jobsdb.Succeeded.State:
					out.SucceededJobIDs = append(out.SucceededJobIDs, id)
				case jobsdb.Failed.State:
					out.FailedJobIDs = append(out.FailedJobIDs, id)
					retrying[id] = true
				case jobsdb.Aborted.State:
					out.AbortJobIDs = append(out.AbortJobIDs, id)
				case leftOut:
					retrying[id] = true
				case importLost:
					lost = true
					fallthrough
				case jobsdb.Importing.State:
					out.ImportingJobIDs = append(out.ImportingJobIDs, id)
				}
				uploads[id]++
			}
			if len(out.ImportingJobIDs) > 0 {
				out.ImportingParameters = fmt.Appendf(nil, `{"importId":"import-%d-%d"}`, ids[0], uploads[ids[0]])
			}
			if lost {
				out.ImportingParameters = []byte(`{"importIdRef":"lost"}`)
				for _, id := range out.ImportingJobIDs {
					retrying[id] = true
				}
			}
			return out
		}
		env.poll = func(context.Context, string, asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
			return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true, HasFailed: true}
		}
		env.uploadStats = func(_ string, input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse {
			env.mu.Lock()
			defer env.mu.Unlock()
			meta := asynccommon.EventStatMeta{FailedReasons: map[int64]string{}, AbortedReasons: map[int64]string{}}
			for _, job := range input.ImportingList {
				id := job.JobID
				switch atImport(id, uploads[id]-1) {
				case jobsdb.Succeeded.State:
					meta.SucceededKeys = append(meta.SucceededKeys, id)
				case jobsdb.Failed.State:
					meta.FailedKeys = append(meta.FailedKeys, id)
					meta.FailedReasons[id] = "failed"
					retrying[id] = true
				case jobsdb.Aborted.State:
					meta.AbortedKeys = append(meta.AbortedKeys, id)
					meta.AbortedReasons[id] = "aborted"
				case leftOut:
					retrying[id] = true
				}
			}
			return asynccommon.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: meta}
		}
	})
}

// asyncFiles returns the local files of async destinations
func asyncFiles() ([]string, error) {
	tmpDir, err := misc.GetTmpDir()
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(tmpDir, misc.RudderAsyncDestinationLogs))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return lo.Map(entries, func(e os.DirEntry, _ int) string { return e.Name() }), nil
}

func TestAsyncWorker(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	pg, err := postgres.Setup(pool, t)
	require.NoError(t, err)
	require.NoError(t, (&migrator.Migrator{Handle: pg.DB, MigrationsTable: "node_migrations"}).Migrate("node"))

	t.Run("batches fill up to the limit, with no overflow jobs", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		env.storeJobs(dest, 35)
		env.start()

		require.Eventually(t, func() bool { return len(env.jobsInState(dest, jobsdb.Succeeded.State)) == 35 }, 30*time.Second, 50*time.Millisecond)
		uploads := env.uploadsOf(dest)
		require.Equal(t, []int{10, 10, 10, 5}, lo.Map(uploads, func(u []int64, _ int) int { return len(u) }))
		require.True(t, slices.IsSorted(slices.Concat(uploads...)), "batches go out in job ID order")
		require.Empty(t, env.failures(dest), "no job is marked failed because its batch was full")
	})

	t.Run("with a backlog, a worker continues without waiting for a ping", func(t *testing.T) {
		newEnv := func(t *testing.T) *asyncWorkerTestEnv {
			env := newAsyncWorkerTestEnv(t, pg, 1)
			config.Set("BatchRouter.asyncUploadTimeout", "1h")
			config.Set("BatchRouter.jobQueryBatchSize", 4) // a batch takes 3 fetches
			return env
		}
		batchSizes := func(env *asyncWorkerTestEnv) []int {
			return lo.Map(env.uploadsOf(env.dests[0]), func(u []int64, _ int) int { return len(u) })
		}

		t.Run("until the batch that fills isn't full", func(t *testing.T) {
			env := newEnv(t)
			env.storeJobs(env.dests[0], 23)
			require.True(t, env.newWorker().Work())
			require.Equal(t, []int{10, 10}, batchSizes(env))
			require.Len(t, env.jobsInState(env.dests[0], jobsdb.Executing.State), 3)
		})

		t.Run("until an import starts, and again when it finishes", func(t *testing.T) {
			env := newEnv(t)
			config.Set("BatchRouter."+asyncWorkerTestDestType+".pollStatusLoopSleep", "1s")
			env.importAll()
			env.storeJobs(env.dests[0], 23)
			w := env.newWorker()
			require.True(t, w.Work())
			require.Equal(t, []int{10}, batchSizes(env))
			require.False(t, w.Work(), "the poll isn't due")
			require.Eventually(t, w.Work, 30*time.Second, 10*time.Millisecond)
			require.Equal(t, []int{10, 10}, batchSizes(env))
			require.Equal(t, 1, env.pollsOf(env.dests[0]))
		})

		t.Run("until an upload fails", func(t *testing.T) {
			env := newEnv(t)
			env.set(func() {
				env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
					return asynccommon.AsyncUploadOutput{DestinationID: destinationID, FailedJobIDs: jobIDs, FailedReason: "unavailable"}
				}
			})
			env.storeJobs(env.dests[0], 23)
			require.True(t, env.newWorker().Work())
			require.Equal(t, []int{10}, batchSizes(env))
		})

		t.Run("when a batch is full, even without a backlog", func(t *testing.T) {
			env := newEnv(t)
			config.Set("BatchRouter.maxPayloadSizeInBytes", 50) // more than the job's event, but less than its line
			env.storeJobs(env.dests[0], 1)
			w := env.newWorker()
			require.True(t, w.Work())
			require.False(t, w.backlog)
			require.Equal(t, []int{1}, batchSizes(env))
		})

		t.Run("after a batch that left a job behind because of its bytes", func(t *testing.T) {
			env := newEnv(t)
			// the events of both jobs fit in a batch, but their lines, which are larger, don't
			config.Set("BatchRouter.maxPayloadSizeInBytes", 100)
			env.storeJobs(env.dests[0], 2)
			require.True(t, env.newWorker().Work())
			require.Equal(t, []int{1}, batchSizes(env))
			require.Len(t, env.jobsInState(env.dests[0], jobsdb.Executing.State), 1)
		})

		t.Run("but not under memory pressure", func(t *testing.T) {
			env := newEnv(t)
			env.storeJobs(env.dests[0], 8)
			w := env.newWorker()
			w.brt.adaptiveLimit = func(int64) int64 { return 1 } // the limit when memory is critical
			require.True(t, w.Work())
			require.Len(t, env.jobsInState(env.dests[0], jobsdb.Executing.State), 1, "one fetch, then wait for a ping")
		})
	})

	t.Run("a slow destination doesn't hold up the others", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 2)
		slow, fast := env.dests[0], env.dests[1]
		release := make(chan struct{})
		env.set(func() {
			env.upload = func(ctx context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
				if destinationID == slow {
					<-release
				}
				return asynccommon.AsyncUploadOutput{DestinationID: destinationID, SucceededJobIDs: jobIDs}
			}
		})
		env.storeJobs(slow, 10)
		env.storeJobs(fast, 25)
		stop := env.start()
		unblock := env.releaser(release)

		require.Eventually(t, func() bool { return len(env.uploadsOf(slow)) == 1 }, 30*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool { return len(env.jobsInState(fast, jobsdb.Succeeded.State)) == 25 }, 30*time.Second, 50*time.Millisecond)
		require.Empty(t, env.jobsInState(slow, jobsdb.Succeeded.State))
		unblock()
		require.Eventually(t, func() bool { return len(env.jobsInState(slow, jobsdb.Succeeded.State)) == 10 }, 30*time.Second, 50*time.Millisecond)
		stop()
	})

	t.Run("a limited number of destinations upload at the same time", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 4)
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.uploadLimit", 2)
		release := make(chan struct{})
		var uploading int
		env.set(func() {
			env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
				env.set(func() { uploading++ })
				<-release
				return asynccommon.AsyncUploadOutput{DestinationID: destinationID, SucceededJobIDs: jobIDs}
			}
		})
		uploads := func() (n int) {
			env.set(func() { n = uploading })
			return n
		}
		for _, dest := range env.dests {
			env.storeJobs(dest, 10)
		}
		env.start()
		unblock := env.releaser(release)
		require.Eventually(t, func() bool { return uploads() == 2 }, 30*time.Second, 10*time.Millisecond)
		require.Never(t, func() bool { return uploads() > 2 }, 500*time.Millisecond, 50*time.Millisecond)
		unblock()
		for _, dest := range env.dests {
			env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
		}
	})

	t.Run("each destination has its own worker, whatever the isolation mode", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 2)
		config.Set("BatchRouter.isolationMode", "none")
		for _, dest := range env.dests {
			env.storeJobs(dest, 1)
		}
		brt, _ := env.setup()
		require.ElementsMatch(t, env.dests, brt.activePartitions(t.Context()))
	})

	t.Run("a worker fetches no more than its batch can take", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		env.storeJobs(env.dests[0], 20)
		w := env.newWorker()
		fetchable := func() int {
			jobs, _ := w.getJobs(t.Context(), w.batch)
			return len(jobs)
		}
		require.Equal(t, 10, fetchable())
		w.batch.jobs = make([]*jobsdb.JobT, 3)
		require.Equal(t, 7, fetchable())
		w.batch.size = w.batch.limits.bytes - 1
		require.Equal(t, 1, fetchable())
	})

	t.Run("a batch that is old enough takes the jobs that arrived while it waited", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		w := env.newWorker()
		env.storeJobs(dest, 3)
		require.True(t, w.Work())
		require.Empty(t, env.uploadsOf(dest))

		env.storeJobs(dest, 2)
		w.batch.createdAt = time.Now().Add(-time.Hour)
		require.True(t, w.Work())
		require.Equal(t, [][]int64{{1, 2, 3, 4, 5}}, env.uploadsOf(dest))
	})

	t.Run("a worker doesn't sleep past its next poll or upload", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("BatchRouter.minIdleSleep", "10m")
		config.Set("BatchRouter.uploadFreq", "1h")
		config.Set("BatchRouter.asyncUploadTimeout", "2m")
		config.Set("BatchRouter.maxConsecutiveFailures", 1)
		w := env.newWorker()
		requireSleeps := func(minSleep, maxSleep time.Duration) {
			t.Helper()
			actualMin, actualMax := w.SleepDurations()
			require.InDelta(t, minSleep, actualMin, float64(10*time.Second))
			require.InDelta(t, maxSleep, actualMax, float64(10*time.Second))
		}
		requireSleeps(10*time.Minute, 30*time.Minute)

		w.batch.jobs = []*jobsdb.JobT{{JobID: 1}}
		w.batch.createdAt = time.Now()
		requireSleeps(2*time.Minute, 2*time.Minute)
		w.batch.createdAt = time.Now().Add(-time.Hour)
		requireSleeps(0, 0)

		w.imports = []*asyncImport{{nextPoll: time.Now().Add(time.Minute)}}
		requireSleeps(time.Minute, time.Minute)

		w.imports = nil
		w.cb.Failure()
		require.True(t, w.cb.IsOpen())
		requireSleeps(10*time.Minute, 30*time.Minute) // the batch waits for the breaker
	})

	t.Run("part numbers restart with each source job run", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		w := env.newWorker()
		dest, ok := w.brt.asyncDestination(env.dests[0])
		require.True(t, ok)
		for _, run := range []string{"run-1", "run-1", "run-2"} {
			w.upload(dest, &asyncBatch{jobs: []*jobsdb.JobT{{JobID: 1, Parameters: fmt.Appendf(nil, `{"source_job_run_id":%q}`, run)}}})
		}
		env.set(func() { require.Equal(t, []int{1, 2, 1}, env.partNumbers) })
	})

	t.Run("the jobs of a destination whose manager can't be created are aborted, and its worker is paused", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("BatchRouter.maxConsecutiveFailures", 1)
		dest := env.dests[0]
		env.set(func() { env.managerErr = errors.New("invalid credentials") })
		env.storeJobs(dest, 25)
		w := env.newWorker()
		require.True(t, w.Work())
		require.Len(t, env.jobsInState(dest, jobsdb.Aborted.State), 10)
		require.True(t, w.cb.IsOpen())
		require.False(t, w.Work())
		require.Len(t, env.jobsInState(dest, jobsdb.Aborted.State), 10)
	})

	for _, refs := range []bool{false, true} {
		t.Run(fmt.Sprintf("an import whose statuses were written before start is finished without uploading its jobs again (import ID references: %t)", refs), func(t *testing.T) {
			env := newAsyncWorkerTestEnv(t, pg, 1)
			config.Set("BatchRouter.writeImportIdRefs", refs)
			dest := env.dests[0]
			env.importAll()
			env.storeJobs(dest, 10)
			brt, stop := env.setup()
			res, err := env.db.GetUnprocessed(t.Context(), jobsdb.GetQueryParams{CustomValFilters: []string{asyncWorkerTestDestType}, JobsLimit: 10})
			require.NoError(t, err)
			brt.setMultipleJobStatus(setMultipleJobStatusParams{
				asyncJobMetadata: newAsyncJobMetadata(res.Jobs),
				AsyncOutput:      env.upload(t.Context(), dest, jobIDs(res.Jobs)),
				Attempted:        true,
			})
			env.requireJobsInState(dest, jobsdb.Importing.State, 10)
			stop()
			uploads := len(env.uploadsOf(dest))

			var importIDs []string
			env.set(func() {
				env.poll = func(_ context.Context, _ string, input asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
					env.set(func() { importIDs = append(importIDs, input.ImportId) })
					return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true}
				}
			})
			env.start()
			env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
			require.Len(t, env.uploadsOf(dest), uploads)
			env.set(func() { require.Equal(t, []string{"import-1"}, importIDs) })
		})
	}

	t.Run("an import finishes with a partial outcome, and failed jobs are retried before newer jobs", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		var failOnce sync.Once
		var failedJobID, abortedJobID int64
		env.set(func() {
			env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
				return asynccommon.AsyncUploadOutput{
					DestinationID:       destinationID,
					ImportingJobIDs:     jobIDs,
					ImportingParameters: fmt.Appendf(nil, `{"importId":"import-%d","importCount":%d}`, jobIDs[0], len(jobIDs)),
				}
			}
			polls := 0
			env.poll = func(_ context.Context, _ string, _ asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
				polls++
				if polls%2 == 1 {
					return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, InProgress: true}
				}
				return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true, HasFailed: true}
			}
			env.uploadStats = func(_ string, input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse {
				ids := lo.Map(input.ImportingList, func(j *jobsdb.JobT, _ int) int64 { return j.JobID })
				meta := asynccommon.EventStatMeta{FailedReasons: map[int64]string{}}
				failOnce.Do(func() {
					failedJobID, abortedJobID = ids[2], ids[4]
					meta.FailedKeys = []int64{failedJobID}
					meta.FailedReasons[failedJobID] = "rejected"
					meta.AbortedKeys = []int64{abortedJobID}
					meta.AbortedReasons = map[int64]string{abortedJobID: "invalid"}
				})
				meta.SucceededKeys = lo.Without(ids, append(meta.FailedKeys, meta.AbortedKeys...)...)
				return asynccommon.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: meta}
			}
		})
		env.storeJobs(dest, 25)
		env.start()

		require.Eventually(t, func() bool { return len(env.jobsInState(dest, jobsdb.Succeeded.State)) == 24 }, 30*time.Second, 50*time.Millisecond)
		require.Equal(t, []int64{abortedJobID}, env.jobsInState(dest, jobsdb.Aborted.State))
		uploads := env.uploadsOf(dest)
		require.Len(t, uploads, 3)
		require.Equal(t, failedJobID, uploads[1][0], "the failed job is retried first, in the next batch")
		for _, u := range uploads {
			require.True(t, slices.IsSorted(u))
		}
	})

	for _, onDisk := range []bool{false, true} {
		t.Run(fmt.Sprintf("an import with a partial outcome reports a sample event of each status, and leaves no files (payloads on disk: %t)", onDisk), func(t *testing.T) {
			env := newAsyncWorkerTestEnv(t, pg, 1)
			config.Set("RUDDER_TMPDIR", t.TempDir())
			config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.payloadsOnDisk", onDisk)
			dest := env.dests[0]
			env.importAll()
			env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true, HasFailed: true})
			var first sync.Once
			env.set(func() {
				env.uploadStats = func(_ string, input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse {
					ids := jobIDs(input.ImportingList)
					meta := asynccommon.EventStatMeta{SucceededKeys: ids}
					first.Do(func() { // the first import fails one job and aborts another
						meta = asynccommon.EventStatMeta{
							SucceededKeys: ids[2:],
							FailedKeys:    ids[:1], FailedReasons: map[int64]string{ids[0]: "rejected"},
							AbortedKeys: ids[1:2], AbortedReasons: map[int64]string{ids[1]: "invalid"},
						}
					})
					return asynccommon.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: meta}
				}
			})
			env.storeJobs(dest, 5)
			env.start()

			env.requireJobsInState(dest, jobsdb.Succeeded.State, 4)
			require.Len(t, env.jobsInState(dest, jobsdb.Aborted.State), 1)
			env.requireSamples(jobsdb.Succeeded.State, jobsdb.Failed.State, jobsdb.Aborted.State)
			require.Eventually(t, func() bool {
				files, err := asyncFiles()
				return err == nil && len(files) == 0
			}, 10*time.Second, 10*time.Millisecond)
		})
	}

	t.Run("with payloads on disk, an upload that leaves nothing importing leaves no files", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("RUDDER_TMPDIR", t.TempDir())
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.payloadsOnDisk", true)
		dest := env.dests[0]
		env.storeJobs(dest, 3)
		env.start()

		env.requireJobsInState(dest, jobsdb.Succeeded.State, 3)
		require.Eventually(t, func() bool {
			files, err := asyncFiles()
			return err == nil && len(files) == 0
		}, 10*time.Second, 10*time.Millisecond)
	})

	for _, refs := range []bool{false, true} {
		for _, startedBefore := range []bool{false, true} {
			for _, onDisk := range []bool{false, true} {
				t.Run(fmt.Sprintf("the outcome of an import is read with the per-job importing parameters of its upload (statuses written before start: %t, import ID references: %t, payloads on disk: %t)", startedBefore, refs, onDisk), func(t *testing.T) {
					env := newAsyncWorkerTestEnv(t, pg, 1)
					config.Set("BatchRouter.writeImportIdRefs", refs)
					config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.payloadsOnDisk", onDisk)
					dest := env.dests[0]
					tables := map[int64]string{}      // job ID -> table returned by the upload
					statsTables := map[int64]string{} // job ID -> table in the importing status that GetUploadStats receives
					var statsWithRef, statsWithPayload []bool
					env.set(func() {
						env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
							jobParameters := map[int64]stdjson.RawMessage{}
							env.set(func() {
								for _, id := range jobIDs {
									tables[id] = fmt.Sprintf("TABLE_%d", id%3)
									jobParameters[id] = fmt.Appendf(nil, `{"table":%q}`, tables[id])
								}
							})
							return asynccommon.AsyncUploadOutput{
								DestinationID:          destinationID,
								ImportingJobIDs:        jobIDs,
								ImportingParameters:    fmt.Appendf(nil, `{"importId":"import-1","importCount":%d}`, len(jobIDs)),
								JobImportingParameters: jobParameters,
							}
						}
						env.poll = func(context.Context, string, asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
							return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true, HasFailed: true}
						}
						env.uploadStats = func(_ string, input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse {
							env.set(func() {
								for _, job := range input.ImportingList {
									statsTables[job.JobID] = gjson.GetBytes(job.LastJobStatus.Parameters, "metadata.table").String()
									statsWithRef = append(statsWithRef, gjson.GetBytes(job.LastJobStatus.Parameters, importIDRefKey).Exists())
									statsWithPayload = append(statsWithPayload, job.EventPayload != nil)
								}
							})
							return asynccommon.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: asynccommon.EventStatMeta{
								SucceededKeys: lo.Map(input.ImportingList, func(j *jobsdb.JobT, _ int) int64 { return j.JobID }),
							}}
						}
					})
					env.storeJobs(dest, 10)
					if !startedBefore {
						env.start()
					} else {
						brt, _ := env.setup()
						res, err := env.db.GetUnprocessed(t.Context(), jobsdb.GetQueryParams{CustomValFilters: []string{asyncWorkerTestDestType}, JobsLimit: 10})
						require.NoError(t, err)
						brt.setMultipleJobStatus(setMultipleJobStatusParams{
							asyncJobMetadata: newAsyncJobMetadata(res.Jobs),
							AsyncOutput:      env.upload(t.Context(), dest, jobIDs(res.Jobs)),
							Attempted:        true,
						})
						brt.Start()
					}

					env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
					env.set(func() {
						require.Len(t, tables, 10)
						require.Equal(t, tables, statsTables)
						require.Equal(t, slices.Repeat([]bool{refs}, 10), statsWithRef)
						require.Equal(t, slices.Repeat([]bool{startedBefore || !onDisk}, 10), statsWithPayload, "with payloads on disk, only the jobs of an import found at start hold their payloads")
					})
				})
			}
		}
	}

	for _, refs := range []bool{false, true} {
		t.Run(fmt.Sprintf("an import in progress is finished after a restart, without uploading its jobs again (import ID references: %t)", refs), func(t *testing.T) {
			env := newAsyncWorkerTestEnv(t, pg, 1)
			config.Set("BatchRouter.writeImportIdRefs", refs)
			config.Set("RUDDER_TMPDIR", t.TempDir())
			config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.payloadsOnDisk", true)
			dest := env.dests[0]
			env.importAll()
			var importIDs []string
			complete := false
			env.set(func() {
				env.poll = func(_ context.Context, _ string, input asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
					env.mu.Lock()
					defer env.mu.Unlock()
					importIDs = append(importIDs, input.ImportId)
					return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, InProgress: !complete, Complete: complete}
				}
			})
			env.storeJobs(dest, 10)
			stop := env.start()
			require.Eventually(t, func() bool { return env.pollsOf(dest) > 0 }, 30*time.Second, 10*time.Millisecond)
			stop()
			require.Len(t, env.jobsInState(dest, jobsdb.Importing.State), 10)
			var withRef int
			require.NoError(t, pg.DB.QueryRow(fmt.Sprintf(`SELECT count(*) FROM %q WHERE parameters ? 'importIdRef'`, env.prefix+"_job_status_1")).Scan(&withRef))
			require.Equal(t, lo.Ternary(refs, 10, 0), withRef)

			env.set(func() { complete = true })
			env.start()
			env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
			require.Len(t, env.uploadsOf(dest), 1)
			env.set(func() { require.Equal(t, []string{"import-1"}, lo.Uniq(importIDs)) })
			env.requireSamples(jobsdb.Succeeded.State) // the jobs of an import found at start hold their payloads
		})
	}

	t.Run("an import whose ID is lost is uploaded again", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("BatchRouter.writeImportIdRefs", true)
		dest := env.dests[0]
		env.importAll()
		env.pollWith(asynccommon.PollStatusResponse{InProgress: true})
		env.storeJobs(dest, 10)
		stop := env.start()
		env.requireJobsInState(dest, jobsdb.Importing.State, 10)
		stop()

		_, err := pg.DB.Exec(`DELETE FROM async_import_ids`)
		require.NoError(t, err)
		env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true})
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
		require.Len(t, env.uploadsOf(dest), 2)
	})

	t.Run("an import stays in progress while its ID cannot be looked up", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("BatchRouter.writeImportIdRefs", true)
		dest := env.dests[0]
		env.importAll()
		env.pollWith(asynccommon.PollStatusResponse{InProgress: true})
		env.storeJobs(dest, 10)
		stop := env.start()
		env.requireJobsInState(dest, jobsdb.Importing.State, 10)
		stop()

		_, err := pg.DB.Exec(`ALTER TABLE async_import_ids RENAME TO async_import_ids_hidden`)
		require.NoError(t, err)
		polls := env.pollsOf(dest)
		env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true})
		env.start()
		require.Never(t, func() bool {
			return env.pollsOf(dest) > polls || len(env.jobsInState(dest, jobsdb.Importing.State)) != 10
		}, 500*time.Millisecond, 50*time.Millisecond)
		_, err = pg.DB.Exec(`ALTER TABLE async_import_ids_hidden RENAME TO async_import_ids`)
		require.NoError(t, err)
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
		require.Len(t, env.uploadsOf(dest), 1)
	})

	t.Run("all jobs of an import are found at start, even if it is larger than a batch", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		env.importAll()
		env.pollWith(asynccommon.PollStatusResponse{InProgress: true})
		env.storeJobs(dest, 10)
		stop := env.start()
		env.requireJobsInState(dest, jobsdb.Importing.State, 10)
		stop()

		config.Set("BatchRouter.maxEventsInABatch", 2)
		var found []int
		env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true, HasFailed: true})
		env.set(func() {
			env.uploadStats = func(_ string, input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse {
				env.set(func() { found = append(found, len(input.ImportingList)) })
				return asynccommon.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: asynccommon.EventStatMeta{
					SucceededKeys: lo.Map(input.ImportingList, func(j *jobsdb.JobT, _ int) int64 { return j.JobID }),
				}}
			}
		})
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
		env.set(func() { require.Equal(t, []int{10}, found) })
	})

	t.Run("an import without importing parameters is polled", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		env.set(func() {
			env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
				return asynccommon.AsyncUploadOutput{DestinationID: destinationID, ImportingJobIDs: jobIDs}
			}
		})
		env.storeJobs(dest, 25)
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 25)
		require.Len(t, env.uploadsOf(dest), 3)
		require.Equal(t, 3, env.pollsOf(dest))
	})

	t.Run("imports found at start are polled oldest first, before anything else is uploaded", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		env.storeJobs(dest, 15)
		res, err := env.db.GetUnprocessed(context.Background(), jobsdb.GetQueryParams{CustomValFilters: []string{asyncWorkerTestDestType}, JobsLimit: 15})
		require.NoError(t, err)
		require.NoError(t, env.db.UpdateJobStatus(context.Background(), lo.Map(res.Jobs[:10], func(job *jobsdb.JobT, i int) *jobsdb.JobStatusT {
			return &jobsdb.JobStatusT{
				JobID: job.JobID, JobState: jobsdb.Importing.State, AttemptNum: 1, ExecTime: time.Now(), RetryTime: time.Now(), ErrorCode: "200",
				ErrorResponse: []byte(`{}`), Parameters: fmt.Appendf(nil, `{"importId":"import-%d"}`, i/5), JobParameters: job.Parameters, WorkspaceId: job.WorkspaceId, PartitionID: job.PartitionID, CustomVal: job.CustomVal,
			}
		})))
		var importIDs []string
		env.set(func() {
			env.poll = func(_ context.Context, _ string, input asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
				env.set(func() {
					assert.Empty(t, env.uploads[dest])
					importIDs = append(importIDs, input.ImportId)
				})
				return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true}
			}
		})
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 15)
		env.set(func() { require.Equal(t, []string{"import-0", "import-1"}, importIDs) })
		require.Len(t, env.uploadsOf(dest), 1)
	})

	t.Run("a destination's state survives the worker pool stopping its idle worker", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("BatchRouter.asyncUploadTimeout", "1h")
		dest := env.dests[0]
		brt, _ := env.setup()
		ctx, cancel := context.WithCancel(context.Background())
		pool := workerpool.New(ctx, brt.asyncWorkerSupplier(ctx), logger.NOP, workerpool.WithCleanupPeriod(time.Millisecond), workerpool.WithIdleTimeout(time.Millisecond))
		defer pool.Shutdown()
		defer cancel()
		pingUntil := func(condition func() bool) {
			require.Eventually(t, func() bool {
				pool.PingWorker(dest)
				return condition()
			}, 30*time.Second, 10*time.Millisecond)
		}
		waitUntilStopped := func() {
			pool.PingWorker(dest) // a worker becomes idle once a ping finds nothing to do
			require.Eventually(t, func() bool { return pool.Size() == 0 }, 30*time.Second, time.Millisecond)
		}

		for n := range 2 {
			env.storeJobs(dest, 10)
			pingUntil(func() bool { return len(env.jobsInState(dest, jobsdb.Succeeded.State)) == 10*(n+1) })
			waitUntilStopped()
		}
		env.set(func() { require.Equal(t, []int{1, 2}, env.partNumbers) })

		env.storeJobs(dest, 5)
		pingUntil(func() bool { return len(env.jobsInState(dest, jobsdb.Executing.State)) == 5 })
		waitUntilStopped()
		env.storeJobs(dest, 5)
		pingUntil(func() bool { return len(env.jobsInState(dest, jobsdb.Succeeded.State)) == 30 })
		require.Len(t, env.uploadsOf(dest), 3, "the batch that was filling kept its jobs")
	})

	t.Run("a poll uses the manager that is current when it gets its slot", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 2)
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.pollLimit", 1)
		holder, waiter := env.dests[0], env.dests[1]
		env.importAll()
		polling, release := make(chan struct{}), make(chan struct{})
		var first sync.Once
		env.set(func() {
			env.poll = func(_ context.Context, destinationID string, _ asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
				if destinationID == holder {
					first.Do(func() { close(polling) })
					<-release
				}
				return asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true}
			}
		})
		env.storeJobs(holder, 10)
		brt, _ := env.setup()
		brt.Start()
		unblock := env.releaser(release)
		<-polling
		env.storeJobs(waiter, 10)
		env.requireJobsInState(waiter, jobsdb.Importing.State, 10)
		time.Sleep(200 * time.Millisecond) // let the waiter's poll come due and wait for the slot

		env.replaceManager(brt, waiter, "updated")
		unblock()
		env.requireJobsInState(waiter, jobsdb.Succeeded.State, 10)
		require.Zero(t, env.pollsOf(waiter))
		require.Equal(t, 1, env.pollsOf("updated"))
	})

	t.Run("an upload uses the manager that is current when it gets its slot", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 2)
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.uploadLimit", 1)
		holder, waiter := env.dests[0], env.dests[1]
		uploading, release := make(chan struct{}), make(chan struct{})
		env.set(func() {
			env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
				if destinationID == holder {
					close(uploading)
					<-release
				}
				return asynccommon.AsyncUploadOutput{DestinationID: destinationID, SucceededJobIDs: jobIDs}
			}
		})
		env.storeJobs(holder, 10)
		brt, _ := env.setup()
		brt.Start()
		unblock := env.releaser(release)
		<-uploading
		env.storeJobs(waiter, 10)
		env.requireJobsInState(waiter, jobsdb.Executing.State, 10)
		time.Sleep(200 * time.Millisecond) // let the waiter's upload wait for the slot

		env.replaceManager(brt, waiter, "updated")
		unblock()
		env.requireJobsInState(waiter, jobsdb.Succeeded.State, 10)
		require.Empty(t, env.uploadsOf(waiter))
		require.Len(t, env.uploadsOf("updated"), 1)
	})

	t.Run("a job that cannot be transformed is aborted", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		var first sync.Once
		env.set(func() {
			env.transform = func(*jobsdb.JobT) (err error) {
				first.Do(func() { err = errors.New("invalid job") })
				return err
			}
		})
		env.storeJobs(dest, 10)
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 9)
		aborted := env.jobsInState(dest, jobsdb.Aborted.State)
		require.Len(t, aborted, 1)
		var attempt int
		var response string
		require.NoError(t, pg.DB.QueryRow(fmt.Sprintf(`SELECT attempt, error_response::text FROM %q WHERE job_id = $1 AND job_state = 'aborted'`, env.prefix+"_job_status_1"), aborted[0]).Scan(&attempt, &response))
		require.Equal(t, 1, attempt)
		require.Contains(t, response, "invalid job")
	})

	t.Run("with egress disabled, jobs succeed without being uploaded, unless they must be drained", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("disableEgress", true)
		dest := env.dests[0]
		env.storeJobs(dest, 5)
		env.storeSourceJobs("disconnected", dest, 3)
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 5)
		env.requireJobsInState(dest, jobsdb.Aborted.State, 3)
		require.Empty(t, env.uploadsOf(dest))
	})

	t.Run("a destination whose uploads keep failing is paused", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("BatchRouter.maxConsecutiveFailures", 2)
		config.Set("BatchRouter.timeout", "1h")
		dest := env.dests[0]
		env.set(func() {
			env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
				return asynccommon.AsyncUploadOutput{DestinationID: destinationID, FailedJobIDs: jobIDs, FailedReason: "unavailable"}
			}
		})
		env.storeJobs(dest, 10)
		env.start()
		require.Eventually(t, func() bool { return len(env.uploadsOf(dest)) >= 2 }, 30*time.Second, 10*time.Millisecond)
		time.Sleep(200 * time.Millisecond)
		uploads := len(env.uploadsOf(dest))
		require.Never(t, func() bool { return len(env.uploadsOf(dest)) > uploads }, 500*time.Millisecond, 50*time.Millisecond)
	})

	t.Run("a paused worker continues to poll its import", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		config.Set("BatchRouter.maxConsecutiveFailures", 1)
		config.Set("BatchRouter.timeout", "1h")
		dest := env.dests[0]
		env.importAll()
		env.storeJobs(dest, 25)
		w := env.newWorker()
		require.True(t, w.Work())
		require.Len(t, env.jobsInState(dest, jobsdb.Importing.State), 10)
		w.cb.Failure()
		require.True(t, w.cb.IsOpen())
		require.Eventually(t, w.Work, 30*time.Second, 10*time.Millisecond)
		require.Len(t, env.jobsInState(dest, jobsdb.Succeeded.State), 10)
		require.Len(t, env.uploadsOf(dest), 1)
	})

	for _, tc := range []struct {
		name       string
		statusCode int
		pauses     bool
	}{
		{name: "an import whose jobs all failed counts as a failure", statusCode: http.StatusServiceUnavailable, pauses: true},
		{name: "an import that the destination rejected doesn't count as a failure", statusCode: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newAsyncWorkerTestEnv(t, pg, 1)
			config.Set("BatchRouter.maxConsecutiveFailures", 1)
			config.Set("BatchRouter.timeout", "1h")
			env.importAll()
			env.pollWith(asynccommon.PollStatusResponse{StatusCode: tc.statusCode, Error: "error"})
			env.storeJobs(env.dests[0], 10)
			w := env.newWorker()
			require.True(t, w.Work())
			require.Len(t, w.imports, 1)
			require.Eventually(t, w.Work, 30*time.Second, 10*time.Millisecond)
			require.Empty(t, w.imports)
			require.Equal(t, tc.pauses, w.cb.IsOpen())
		})
	}

	t.Run("a finished import whose outcome can't be read is polled again", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		env.importAll()
		env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true, HasFailed: true})
		var first sync.Once
		env.set(func() {
			env.uploadStats = func(_ string, input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse {
				resp := asynccommon.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: asynccommon.EventStatMeta{
					SucceededKeys: lo.Map(input.ImportingList, func(j *jobsdb.JobT, _ int) int64 { return j.JobID }),
				}}
				first.Do(func() {
					resp = asynccommon.GetUploadStatsResponse{StatusCode: http.StatusInternalServerError, Error: "error"}
				})
				return resp
			}
		})
		env.storeJobs(dest, 10)
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
		require.Equal(t, 2, env.pollsOf(dest))
		require.Len(t, env.uploadsOf(dest), 1)
	})

	t.Run("a poll that returns a client error aborts the import", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		env.importAll()
		env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusBadRequest, Error: "bad request"})
		env.storeJobs(dest, 10)
		env.start()
		env.requireJobsInState(dest, jobsdb.Aborted.State, 10)
		require.Len(t, env.uploadsOf(dest), 1)
	})

	t.Run("a poll that returns a server error retries the import", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		env.importAll()
		var first sync.Once
		env.set(func() {
			env.poll = func(context.Context, string, asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
				resp := asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true}
				first.Do(func() {
					resp = asynccommon.PollStatusResponse{StatusCode: http.StatusServiceUnavailable, Error: "unavailable"}
				})
				return resp
			}
		})
		env.storeJobs(dest, 10)
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
		require.Len(t, env.uploadsOf(dest), 2)
	})

	t.Run("shutdown waits for a running upload and writes its statuses", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		uploading, release := make(chan struct{}), make(chan struct{})
		env.set(func() {
			env.upload = func(ctx context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
				close(uploading)
				<-release
				assert.NoError(t, ctx.Err(), "shutdown doesn't cancel an upload")
				return asynccommon.AsyncUploadOutput{DestinationID: destinationID, ImportingJobIDs: jobIDs, ImportingParameters: []byte(`{"importId":"import-1"}`)}
			}
		})
		env.storeJobs(dest, 10)
		stop := env.start()
		unblock := env.releaser(release)
		<-uploading
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			stop()
		}()
		require.Never(t, func() bool {
			select {
			case <-stopped:
				return true
			default:
				return false
			}
		}, 200*time.Millisecond, 20*time.Millisecond)
		unblock()
		<-stopped
		require.Len(t, env.jobsInState(dest, jobsdb.Importing.State), 10)

		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
		require.Len(t, env.uploadsOf(dest), 1)
	})

	t.Run("a poll that shutdown interrupts writes no statuses", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		env.importAll()
		polling := make(chan struct{})
		env.set(func() {
			env.poll = func(ctx context.Context, _ string, _ asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
				close(polling)
				<-ctx.Done()
				return asynccommon.PollStatusResponse{StatusCode: http.StatusInternalServerError, Error: ctx.Err().Error()}
			}
		})
		env.storeJobs(dest, 10)
		stop := env.start()
		<-polling
		stop()
		require.Len(t, env.jobsInState(dest, jobsdb.Importing.State), 10)

		env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true})
		env.start()
		env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
		require.Len(t, env.uploadsOf(dest), 1)
	})

	t.Run("jobs that the manager leaves out of the outcome of an upload are retried", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		var first sync.Once
		env.set(func() {
			env.upload = func(_ context.Context, destinationID string, jobIDs []int64) asynccommon.AsyncUploadOutput {
				out := asynccommon.AsyncUploadOutput{DestinationID: destinationID, SucceededJobIDs: jobIDs}
				first.Do(func() { out.SucceededJobIDs = jobIDs[:5] })
				return out
			}
		})
		env.storeJobs(dest, 10)
		env.start()
		require.Eventually(t, func() bool { return len(env.jobsInState(dest, jobsdb.Succeeded.State)) == 10 }, 30*time.Second, 50*time.Millisecond)
		uploads := env.uploadsOf(dest)
		require.Len(t, uploads, 2)
		require.Equal(t, uploads[0][5:], uploads[1])
	})

	for _, limitReached := range []bool{false, true} {
		t.Run(fmt.Sprintf("jobs that the manager leaves out of the outcome of an import are retried until the retry limit (reached: %t)", limitReached), func(t *testing.T) {
			env := newAsyncWorkerTestEnv(t, pg, 1)
			if limitReached {
				config.Set("BatchRouter.maxFailedCountForJob", 1)
				config.Set("BatchRouter.retryTimeWindow", "0s")
			}
			dest := env.dests[0]
			env.importAll()
			env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true, HasFailed: true})
			var first sync.Once
			env.set(func() {
				env.uploadStats = func(_ string, input asynccommon.GetUploadStatsInput) asynccommon.GetUploadStatsResponse {
					ids := lo.Map(input.ImportingList, func(j *jobsdb.JobT, _ int) int64 { return j.JobID })
					first.Do(func() { ids = ids[:5] })
					return asynccommon.GetUploadStatsResponse{StatusCode: http.StatusOK, Metadata: asynccommon.EventStatMeta{SucceededKeys: ids}}
				}
			})
			env.storeJobs(dest, 10)
			env.start()
			if limitReached {
				env.requireJobsInState(dest, jobsdb.Aborted.State, 5)
				require.Len(t, env.uploadsOf(dest), 1)
				return
			}
			env.requireJobsInState(dest, jobsdb.Succeeded.State, 10)
			uploads := env.uploadsOf(dest)
			require.Len(t, uploads, 2)
			require.Equal(t, uploads[0][5:], uploads[1])
		})
	}
}

func TestAsyncWorkerBatchLimits(t *testing.T) {
	for destType, limits := range map[string]asyncBatchLimits{
		"ELOQUA": {jobs: 10, bytes: 100},
		"SFTP":   {bytes: 100},
	} {
		w := &asyncWorker{brt: &Handle{destType: destType, maxEventsInABatch: config.SingleValueLoader(10), maxPayloadSizeInBytes: config.SingleValueLoader(100), asyncPayloadsOnDisk: config.SingleValueLoader(false)}}
		require.Equal(t, limits, w.newBatch().limits, destType)
	}
}

// outcomeTiming is when the outcome of the batch in flight lands, relative to the fill of the next batch. Above zero,
// the fill waits before the read with that number until the statuses of the outcome are written.
type outcomeTiming int

const (
	outcomeAfterFill  outcomeTiming = iota // the manager returns the outcome once the fill has ended
	outcomeBeforeFill                      // the fill reads only once the statuses of the outcome are written
	outcomeDuringFill                      // the fill reads once, then waits for the statuses of the outcome
)

// prefetchRun is what a run of runPrefetch leaves
type prefetchRun struct {
	uploads  [][]int64
	statuses map[int64]lastStatus
	failures map[int64]int
	reported map[string]int64 // job count by reported status
	fills    int
}

// runPrefetch prepares a fresh environment with setup, then runs a worker until all jobs are succeeded or aborted, with
// reads smaller than a batch that stop at a dataset limit. A batch that the worker stops filling goes out at
// once. With prefetch, the outcome of the batch in flight lands at the given time relative to the fill.
func runPrefetch(t *testing.T, pg *postgres.Resource, prefetch bool, timing outcomeTiming, uploadInterval time.Duration, setup func(env *asyncWorkerTestEnv)) prefetchRun {
	env := newAsyncWorkerTestEnv(t, pg, 1)
	dest := env.dests[0]
	config.Set("RUDDER_TMPDIR", t.TempDir())
	config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.payloadsOnDisk", true)
	config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.prefetch", prefetch)
	config.Set("BatchRouter."+asyncWorkerTestDestType+".pollStatusLoopSleep", "1ms")
	config.Set("BatchRouter.asyncUploadTimeout", cmp.Or(uploadInterval, time.Hour).String())
	config.Set("BatchRouter.jobQueryBatchSize", 4)
	config.Set("JobsDB.dsLimit", 1)
	setup(env)
	w := env.newWorker()

	var run prefetchRun
	inFlight := func() []int64 { return env.jobsInState(dest, jobsdb.Executing.State, jobsdb.Importing.State) }
	var fill context.Context // of the fill that the hook last saw
	var reads int
	var batch []int64 // the jobs in flight when the fill started
	holding := make(chan struct{}, 1)
	w.beforeFillRead = func(ctx context.Context) {
		if ctx != fill {
			fill, reads, batch = ctx, 0, inFlight()
			run.fills++
		}
		if reads++; reads == int(timing) {
			holding <- struct{}{}
			for ctx.Err() == nil && len(lo.Intersect(batch, inFlight())) > 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}
	var seen *asyncNext // the next batch whose fill an outcome waited for
	env.set(func() {
		env.beforeOutcome = func() {
			next := w.next
			if next == nil || next == seen {
				return
			}
			seen = next
			assert.True(t, w.cb.IsClosed(), "a next batch fills only while the breaker is closed")
			if timing == outcomeAfterFill {
				<-next.done
				return
			}
			select { // until the fill holds, unless it ends first
			case <-holding:
			case <-next.done:
			}
		}
	})

	require.Eventually(t, func() bool {
		if !w.Work() {
			w.batch.createdAt = time.Time{}
		}
		return lo.EveryBy(lo.Values(env.lastStatuses(dest)), func(s lastStatus) bool {
			return s.state == jobsdb.Succeeded.State || s.state == jobsdb.Aborted.State
		})
	}, time.Minute, time.Millisecond)
	w.Stop()
	files, err := asyncFiles()
	require.NoError(t, err)
	require.Empty(t, files, "the files of each batch are removed")

	run.uploads, run.statuses, run.failures = env.uploadsOf(dest), env.lastStatuses(dest), env.failures(dest)
	run.reported = map[string]int64{}
	env.set(func() {
		for _, m := range env.reports {
			run.reported[m.StatusDetail.Status] += m.StatusDetail.Count
		}
	})
	return run
}

// requireSameRuns requires that two runs uploaded the same batches, in the same order, and left the same statuses and
// reports
func requireSameRuns(t *testing.T, want, got prefetchRun) {
	t.Helper()
	require.Equal(t, want.uploads, got.uploads, "batches")
	require.Equal(t, want.statuses, got.statuses, "last statuses")
	require.Equal(t, want.reported, got.reported, "reported job counts")
}

// weighted is an outcome and its chance in percent
type weighted struct {
	outcome string
	percent int
}

// randomOutcomes returns outcomes picked at random with their chances, the same for the same source, job and earlier
// uploads, and the final outcome once a job was uploaded twice
func randomOutcomes(source uint64, outcomes []weighted, final string) func(jobID int64, earlier int) string {
	return func(jobID int64, earlier int) string {
		if earlier >= 2 {
			return final
		}
		n := rand.New(rand.NewPCG(source, uint64(jobID)<<2|uint64(earlier))).IntN(100)
		for _, o := range outcomes {
			if n < o.percent {
				return o.outcome
			}
			n -= o.percent
		}
		return final
	}
}

func TestAsyncWorkerPrefetch(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	pg, err := postgres.Setup(pool, t)
	require.NoError(t, err)
	require.NoError(t, (&migrator.Migrator{Handle: pg.DB, MigrationsTable: "node_migrations"}).Migrate("node"))

	succeeded, failed, aborted, importing := jobsdb.Succeeded.State, jobsdb.Failed.State, jobsdb.Aborted.State, jobsdb.Importing.State
	always := func(outcome string) func(int64, int) string { return func(int64, int) string { return outcome } }
	// once gives outcome to the jobs that match on their first upload, and otherwise to the rest
	once := func(match func(jobID int64) bool, outcome, otherwise string) func(int64, int) string {
		return func(jobID int64, earlier int) string {
			if earlier == 0 && match(jobID) {
				return outcome
			}
			return otherwise
		}
	}
	every := func(n int64) func(int64) bool { return func(jobID int64) bool { return jobID%n == 0 } }
	is := func(id int64) func(int64) bool { return func(jobID int64) bool { return jobID == id } }
	scenarios := []struct {
		name               string
		store              func(env *asyncWorkerTestEnv) // the jobs, if not a backlog of 45 jobs in 3 datasets
		atUpload, atImport func(jobID int64, earlier int) string
		setup              func(env *asyncWorkerTestEnv) // run after the jobs are stored and the outcomes are set
		noBacklog          bool
		check              func(t *testing.T, timing outcomeTiming, on prefetchRun)
	}{
		{
			name:      "without a backlog, nothing is prefetched",
			store:     func(env *asyncWorkerTestEnv) { env.storeJobs(env.dests[0], 5) },
			atUpload:  always(importing),
			atImport:  always(succeeded),
			noBacklog: true,
		},
		{
			name:     "all jobs succeed",
			atUpload: always(succeeded),
		},
		{
			name:     "some jobs fail at upload, and the rest go to an import",
			atUpload: once(every(7), failed, importing),
			atImport: always(succeeded),
		},
		{
			name:     "some jobs fail in the import",
			atUpload: always(importing),
			atImport: once(every(6), failed, succeeded),
		},
		{
			name:     "the manager leaves jobs out of the outcome",
			atUpload: once(every(9), leftOut, importing),
			atImport: once(every(8), leftOut, succeeded),
		},
		{
			name:     "the ID of an import can't be found",
			atUpload: once(is(15), importLost, importing),
			atImport: always(succeeded),
		},
		{
			name: "all jobs fail, so the breaker opens, and nothing is prefetched until it closes",
			atUpload: func(jobID int64, earlier int) string {
				if jobID <= 10 && earlier < 2 {
					return failed
				}
				return importing
			},
			atImport: always(succeeded),
			setup:    func(*asyncWorkerTestEnv) { config.Set("BatchRouter.maxConsecutiveFailures", 2) },
		},
		{
			name:     "jobs that the destination aborts don't throw the next batch away",
			atUpload: once(every(5), aborted, importing),
			atImport: always(succeeded),
			check: func(t *testing.T, _ outcomeTiming, on prefetchRun) {
				require.Empty(t, on.failures, "no next batch was thrown away")
			},
		},
		{
			name: "jobs that a fetch aborts sit in the middle of the backlog",
			store: func(env *asyncWorkerTestEnv) {
				dest := env.dests[0]
				env.storeJobs(dest, 15)
				env.storeSourceJobs("disconnected", dest, 3)
				env.rotate()
				env.storeJobs(dest, 27)
			},
			atUpload: once(is(12), failed, importing),
			atImport: always(succeeded),
			setup: func(env *asyncWorkerTestEnv) {
				env.set(func() {
					env.transform = func(job *jobsdb.JobT) error {
						if job.JobID == 25 {
							return errors.New("invalid job")
						}
						return nil
					}
				})
			},
			check: func(t *testing.T, _ outcomeTiming, on prefetchRun) {
				ids := lo.Keys(lo.PickBy(on.statuses, func(_ int64, s lastStatus) bool { return s.state == aborted }))
				slices.Sort(ids)
				require.Equal(t, []int64{16, 17, 18, 25}, ids)
			},
		},
		{
			name:     "new jobs arrive while a batch is in flight",
			atUpload: once(is(3), failed, importing),
			atImport: always(succeeded),
			setup: func(env *asyncWorkerTestEnv) {
				env.set(func() {
					upload, stored := env.upload, false
					env.upload = func(ctx context.Context, destinationID string, ids []int64) asynccommon.AsyncUploadOutput {
						if !stored {
							stored = true
							env.storeJobs(destinationID, 10)
						}
						return upload(ctx, destinationID, ids)
					}
				})
			},
		},
		{
			name:     "a thrown-away batch holds a job on its last retry, a job past its retry window, and a job never tried",
			atUpload: once(is(5), failed, importing),
			atImport: always(succeeded),
			setup: func(env *asyncWorkerTestEnv) {
				config.Set("BatchRouter.maxFailedCountForJob", 3)
				config.Set("BatchRouter.retryTimeWindow", "1h")
				env.setStatuses([]int64{12, 13}, func(job *jobsdb.JobT, i int) *jobsdb.JobStatusT {
					status := executingStatus(job)
					status.JobState, status.AttemptNum, status.ErrorCode = failed, 2+i, "500"
					status.ErrorResponse = routerutils.EnhanceJsonWithTime(time.Now().Add(-2*time.Hour), "firstAttemptedAt", []byte(`{}`))
					return status
				})
			},
			check: func(t *testing.T, timing outcomeTiming, on prefetchRun) {
				for id, want := range map[int64]lastStatus{12: {succeeded, 3}, 13: {succeeded, 4}, 14: {succeeded, 1}} {
					require.Equal(t, want, on.statuses[id], "job %d is retried with its attempts, not aborted", id)
				}
				if timing != outcomeBeforeFill {
					require.Equal(t, 1, on.failures[14], "the next batch held job 14 when it was thrown away")
				}
			},
		},
		{
			name:     "the pod is short of memory",
			atUpload: once(is(7), failed, importing),
			atImport: always(succeeded),
			setup: func(env *asyncWorkerTestEnv) {
				var reads atomic.Int64
				env.adaptiveLimit = func(limit int64) int64 {
					if reads.Add(1)%2 == 0 {
						return limit / 2
					}
					return limit
				}
			},
		},
		{
			name:     "after a restart, the imports in progress finish before anything is read",
			atUpload: once(is(13), failed, importing),
			atImport: always(succeeded),
			setup: func(env *asyncWorkerTestEnv) {
				dest := env.dests[0]
				env.setStatuses(lo.RangeFrom(int64(1), 10), func(job *jobsdb.JobT, i int) *jobsdb.JobStatusT {
					status := executingStatus(job)
					status.JobState, status.ErrorCode, status.Parameters = importing, "200", fmt.Appendf(nil, `{"importId":"found-%d"}`, i/5)
					return status
				})
				env.set(func() {
					poll := env.poll
					env.poll = func(ctx context.Context, destinationID string, input asynccommon.AsyncPoll) asynccommon.PollStatusResponse {
						if strings.HasPrefix(input.ImportId, "found") {
							assert.Empty(env.t, env.jobsInState(dest, jobsdb.Executing.State), "nothing is read while an import found at start is in progress")
						}
						return poll(ctx, destinationID, input)
					}
				})
			},
		},
	}
	for _, sc := range scenarios {
		setup := func(env *asyncWorkerTestEnv) {
			if sc.store != nil {
				sc.store(env)
			} else {
				env.storeInDatasets(env.dests[0], 15, 15, 15)
			}
			env.destination(sc.atUpload, sc.atImport)
			if sc.setup != nil {
				sc.setup(env)
			}
		}
		t.Run(sc.name, func(t *testing.T) {
			off := runPrefetch(t, pg, false, outcomeAfterFill, 0, setup)
			require.Zero(t, off.fills, "no next batch fills with prefetch off")
			for _, timing := range []outcomeTiming{outcomeAfterFill, outcomeBeforeFill, outcomeDuringFill} {
				on := runPrefetch(t, pg, true, timing, 0, setup)
				requireSameRuns(t, off, on)
				require.Equal(t, !sc.noBacklog, on.fills > 0, "whether a next batch was filled")
				if sc.check != nil {
					sc.check(t, timing, on)
				}
			}
		})
	}

	uploadOutcomes := []weighted{{importing, 60}, {succeeded, 15}, {failed, 12}, {aborted, 6}, {leftOut, 5}, {importLost, 2}}
	importOutcomes := []weighted{{succeeded, 75}, {failed, 13}, {aborted, 6}, {leftOut, 6}}
	randomly := func(seed uint64) func(env *asyncWorkerTestEnv) {
		return func(env *asyncWorkerTestEnv) {
			env.storeInDatasets(env.dests[0], 20, 20, 20)
			env.destination(randomOutcomes(2*seed, uploadOutcomes, importing), randomOutcomes(2*seed+1, importOutcomes, succeeded))
		}
	}
	t.Run("with random outcomes, batches are the same with prefetch on or off", func(t *testing.T) {
		for seed := range uint64(12) {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				off := runPrefetch(t, pg, false, outcomeAfterFill, 0, randomly(seed))
				require.Zero(t, off.fills, "no next batch fills with prefetch off")
				requireSameRuns(t, off, runPrefetch(t, pg, true, outcomeTiming(seed%3), 0, randomly(seed)))
			})
		}
	})
	t.Run("with random outcomes and upload intervals, no job goes out before an older one that waits to be retried", func(t *testing.T) {
		for seed := uint64(100); seed < 106; seed++ {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				runPrefetch(t, pg, true, outcomeTiming(seed%3), time.Duration(1+seed%5)*time.Millisecond, randomly(seed))
			})
		}
	})

	t.Run("a thrown-away batch writes back the status that each job had before the fill, as failed", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		config.Set("RUDDER_TMPDIR", t.TempDir())
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.payloadsOnDisk", true)
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.prefetch", true)
		env.storeJobs(dest, 3)
		failedBefore := fmt.Sprintf(`{"error":"rejected","firstAttemptedAt":%q}`, time.Now().Add(-2*time.Hour).Format(misc.RFC3339Milli))
		env.setStatuses([]int64{2}, func(job *jobsdb.JobT, _ int) *jobsdb.JobStatusT {
			status := executingStatus(job)
			status.JobState, status.AttemptNum, status.ErrorCode, status.ErrorResponse = failed, 2, "500", []byte(failedBefore)
			return status
		})
		w := env.newWorker()
		w.backlog = true
		w.startFill(time.Hour)
		<-w.next.done
		require.Len(t, env.jobsInState(dest, jobsdb.Executing.State), 3)
		w.discardNext()

		type status struct {
			state, code, response string
			attempt               int
		}
		lastStatus := func(jobID int64) (s status) {
			require.NoError(t, pg.DB.QueryRow(fmt.Sprintf(`SELECT job_state, error_code, error_response::text, attempt FROM %s s
				WHERE job_id = $1 ORDER BY id DESC LIMIT 1`, env.datasets("job_status")), jobID).Scan(&s.state, &s.code, &s.response, &s.attempt))
			return s
		}
		got := lastStatus(2)
		require.JSONEq(t, failedBefore, got.response)
		require.Equal(t, status{state: failed, code: "500", response: got.response, attempt: 2}, got, "a job that failed before")
		require.Equal(t, status{state: failed, response: "{}"}, lastStatus(3), "a job never tried")
		env.set(func() { require.Empty(t, env.reports) })
		files, err := asyncFiles()
		require.NoError(t, err)
		require.Empty(t, files)
	})

	t.Run("short of memory, a fill stops after its read, and the next upload starts no fill", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.prefetch", true)
		config.Set("BatchRouter.asyncUploadTimeout", "1h")
		config.Set("BatchRouter.jobQueryBatchSize", 4)
		var short atomic.Bool
		env.adaptiveLimit = func(limit int64) int64 {
			if short.Load() {
				return limit / 2
			}
			return limit
		}
		env.storeJobs(dest, 30)
		w := env.newWorker()
		var reads atomic.Int64
		w.beforeFillRead = func(context.Context) {
			reads.Add(1)
			short.Store(true)
		}

		w.Work()
		require.EqualValues(t, 1, reads.Load())
		require.Len(t, w.batch.jobs, 4, "the worker took the next batch, with the jobs of one read")
		require.Eventually(t, func() bool {
			w.Work()
			return len(env.uploadsOf(dest)) == 2
		}, 30*time.Second, time.Millisecond)
		require.EqualValues(t, 1, reads.Load())
	})

	t.Run("shutdown waits for a fill, whose jobs stay executing until the next start", func(t *testing.T) {
		env := newAsyncWorkerTestEnv(t, pg, 1)
		dest := env.dests[0]
		config.Set("RUDDER_TMPDIR", t.TempDir())
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.payloadsOnDisk", true)
		config.Set("BatchRouter."+asyncWorkerTestDestType+".asyncWorker.prefetch", true)
		config.Set("BatchRouter.asyncUploadTimeout", "1h")
		config.Set("BatchRouter.jobQueryBatchSize", 4)
		env.importAll()
		env.pollWith(asynccommon.PollStatusResponse{InProgress: true})
		env.storeJobs(dest, 25)
		brt, stop := env.setup()
		ctx, cancel := context.WithCancel(t.Context())
		w := brt.asyncWorkerSupplier(ctx)(dest).(*asyncWorker)
		held, release := make(chan struct{}), make(chan struct{})
		unblock := env.releaser(release)
		var reads int
		w.beforeFillRead = func(context.Context) {
			if reads++; reads == 2 {
				close(held)
				<-release
			}
		}

		w.Work()
		<-held
		cancel()
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			w.Stop()
		}()
		require.Never(t, func() bool {
			select {
			case <-stopped:
				return true
			default:
				return false
			}
		}, 200*time.Millisecond, 20*time.Millisecond)
		unblock()
		<-stopped
		stop()
		require.Len(t, env.jobsInState(dest, importing), 10)
		require.Len(t, env.jobsInState(dest, jobsdb.Executing.State), 4, "a migration waits for the jobs of the next batch")
		files, err := asyncFiles()
		require.NoError(t, err)
		require.Len(t, files, 3, "the payloads of the import, and the files of the next batch")

		env.db.FailExecuting() // as the next start does
		config.Set("BatchRouter.asyncUploadTimeout", "200ms")
		env.pollWith(asynccommon.PollStatusResponse{StatusCode: http.StatusOK, Complete: true})
		env.start()
		env.requireJobsInState(dest, succeeded, 25)
		require.Equal(t, [][]int64{lo.RangeFrom(int64(1), 10), lo.RangeFrom(int64(11), 10), lo.RangeFrom(int64(21), 5)}, env.uploadsOf(dest))
	})
}
