package snowpipestreaming

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/testhelper"
	"github.com/rudderlabs/rudder-server/testhelper/backendconfigtest"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
	"github.com/rudderlabs/rudder-server/warehouse/validations"
)

// faultyAPI wraps the real REST client to inject failures around real Snowflake calls.
type faultyAPI struct {
	hpAPI
	mu      sync.Mutex
	appends int
	opens   int
	// failAppend, if set, decides the outcome of the n-th append (from 1): an error to return instead of the
	// response, and whether the append still goes through to Snowflake first (a lost response).
	failAppend func(n int) (err error, goesThrough bool)
}

func (f *faultyAPI) OpenChannel(ctx context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	f.mu.Lock()
	f.opens++
	f.mu.Unlock()
	return f.hpAPI.OpenChannel(ctx, ref)
}

func (f *faultyAPI) AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	f.mu.Lock()
	f.appends++
	n, fail := f.appends, f.failAppend
	f.mu.Unlock()
	if fail != nil {
		if err, goesThrough := fail(n); err != nil {
			if goesThrough {
				_, _ = f.hpAPI.AppendRows(ctx, ref, req)
			}
			return nil, err
		}
	}
	return f.hpAPI.AppendRows(ctx, ref, req)
}

func (f *faultyAPI) setFailAppend(fail func(n int) (error, bool)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.appends, f.failAppend = 0, fail
}

func (f *faultyAPI) openCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opens
}

// TestManagerV2IntegrationEdgeCases runs the recovery and concurrency paths of the high-performance REST path against
// a real Snowflake account, injecting faults around real calls where a failure can't be provoked from outside.
func TestManagerV2IntegrationEdgeCases(t *testing.T) {
	if _, exists := os.LookupEnv(testhelper.TestKeyPairUnencrypted); !exists {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatalf("%s environment variable not set", testhelper.TestKeyPairUnencrypted)
		}
		t.Skipf("Skipping %s as %s is not set", t.Name(), testhelper.TestKeyPairUnencrypted)
	}
	validations.Init()
	creds, err := testhelper.GetSnowpipeTestCredentials(testhelper.TestKeyPairUnencrypted)
	require.NoError(t, err)
	ctx := context.Background()
	namespace := testhelper.RandSchema()

	newDestination := func(role string) backendconfig.DestinationT {
		return backendconfigtest.NewDestinationBuilder("SNOWPIPE_STREAMING").
			WithID("hp-edge-"+hex.EncodeToString(randomBytes(4))).
			WithConfigOption("account", creds.Account).
			WithConfigOption("warehouse", creds.Warehouse).
			WithConfigOption("database", creds.Database).
			WithConfigOption("role", role).
			WithConfigOption("user", creds.User).
			WithConfigOption("useKeyPairAuth", true).
			WithConfigOption("privateKey", creds.PrivateKey).
			WithConfigOption("namespace", namespace).
			Build()
	}
	destination := newDestination(creds.Role)

	sm := snowflake.New(config.New(), logger.NOP, stats.NOP)
	require.NoError(t, sm.Setup(ctx, whutils.ModelWarehouse{Namespace: namespace, Destination: destination}, whutils.NewNoOpUploader()))
	t.Cleanup(func() { sm.Cleanup(ctx) })
	t.Cleanup(func() {
		_, err := sm.DB.DB.ExecContext(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, namespace))
		require.NoError(t, err)
	})

	newConf := func(instanceID string) *config.Config {
		conf := config.New()
		conf.Set("INSTANCE_ID", instanceID)
		conf.Set("SnowpipeStreaming.maxBufferCapacity", 64*1024*1024)
		conf.Set("SnowpipeStreaming.stuckPipelineThresholdInMinutes", 1)
		return conf
	}
	live := &hpLive{t: t, ctx: ctx, conf: newConf("hp-edge-0"), destination: &destination, namespace: namespace, db: sm.DB.DB}

	// realAPI builds the real REST client, as the manager does, with optional client options.
	realAPI := func(t *testing.T, opts ...restapi.Opt) hpAPI {
		key, err := restapi.ParsePrivateKey(whutils.FormatPemContent(creds.PrivateKey), "")
		require.NoError(t, err)
		client, err := restapi.New(restapi.Config{Account: creds.Account, User: creds.User, Role: creds.Role, PrivateKey: key}, opts...)
		require.NoError(t, err)
		return client
	}
	// newManager builds a manager on the given API, as its own process unless a state is passed in opts.
	newManager := func(conf *config.Config, dest *backendconfig.DestinationT, api hpAPI, opts ...hpOpt) *ManagerV2 {
		base := New(conf, logger.NOP, stats.NOP, dest)
		all := append([]hpOpt{withState(newHPStates().get(dest.ID))}, opts...)
		if api != nil {
			all = append(all, withAPIFactory(func(hpCredentials) (hpAPI, error) { return api, nil }))
		}
		return NewV2(conf, stats.NOP, dest, base, all...)
	}
	event := func(jobID int64) testEvent {
		return testEvent{
			table:   "EDGE",
			jobID:   jobID,
			columns: map[string]string{"ID": "string", "N": "int", "RECEIVED_AT": "datetime"},
			data:    map[string]any{"ID": "edge-" + strconv.FormatInt(jobID, 10), "N": jobID, "RECEIVED_AT": "2026-11-24T10:00:00.000Z"},
		}
	}
	// requireOnce checks that each job's row is in EDGE exactly once, and stays so: nothing left in flight may
	// commit later and duplicate it.
	requireOnce := func(t *testing.T, jobIDs ...int64) {
		ids := make([]string, len(jobIDs))
		for i, id := range jobIDs {
			ids[i] = "'edge-" + strconv.FormatInt(id, 10) + "'"
		}
		query := `SELECT COUNT(*) || '/' || COUNT(DISTINCT ID) FROM %s WHERE ID IN (` + strings.Join(ids, ",") + `)`
		want := fmt.Sprintf("%d/%d", len(jobIDs), len(jobIDs))
		require.Equal(t, want, live.scalar(query, "EDGE"), "each row exactly once")
		require.Never(t, func() bool { return live.scalar(query, "EDGE") != want }, 20*time.Second, 2*time.Second)
	}
	// sendAll uploads the events and retries the failed jobs until all are committed, as batchrouter would.
	sendAll := func(t *testing.T, m *ManagerV2, events ...testEvent) {
		pending := events
		for attempt := 0; attempt < 4 && len(pending) > 0; attempt++ {
			file, jobIDs := writeBatch(t, pending...)
			out := m.Upload(ctx, live.asyncDest(file, jobIDs))
			require.Empty(t, out.AbortJobIDs, out.AbortReason)
			t.Logf("attempt %d: importing=%v failed=%v %s", attempt, out.ImportingJobIDs, out.FailedJobIDs, out.FailedReason)
			retry := map[int64]bool{}
			for _, id := range out.FailedJobIDs {
				retry[id] = true
			}
			if len(out.ImportingJobIDs) > 0 {
				importID, _ := importIDOf(t, out)
				res := live.pollUntilDone(m, importID, true)
				if res.HasFailed {
					st := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
					for _, id := range st.Metadata.FailedKeys {
						retry[id] = true
					}
				}
			}
			var next []testEvent
			for _, e := range pending {
				if retry[e.jobID] {
					next = append(next, e)
				}
			}
			pending = next
		}
		require.Empty(t, pending, "every job committed within a few attempts")
	}

	t.Run("an append refused mid-batch: the rows before it commit, the rest are retried, none lost or duplicated", func(t *testing.T) {
		api := &faultyAPI{hpAPI: realAPI(t)}
		m := newManager(live.conf, live.destination, api, withMaxChunkRawBytes(1)) // one row per chunk
		api.setFailAppend(func(n int) (error, bool) {
			if n == 2 {
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable, Message: "injected"}, false
			}
			return nil, false
		})
		sendAll(t, m, event(101), event(102), event(103))
		requireOnce(t, 101, 102, 103)
	})

	t.Run("a lost response: the rows reached Snowflake but the client saw an error, and they still land once", func(t *testing.T) {
		api := &faultyAPI{hpAPI: realAPI(t)}
		m := newManager(live.conf, live.destination, api, withMaxChunkRawBytes(1))
		api.setFailAppend(func(n int) (error, bool) {
			if n == 2 {
				return &restapi.APIError{StatusCode: http.StatusGatewayTimeout, Message: "injected after sending"}, true
			}
			return nil, false
		})
		sendAll(t, m, event(201), event(202), event(203))
		requireOnce(t, 201, 202, 203)
	})

	t.Run("job IDs below the channel's committed offset, with a failed append: nothing lost (B1)", func(t *testing.T) {
		api := &faultyAPI{hpAPI: realAPI(t)}
		conf := newConf("hp-edge-b1") // its own channel
		m := newManager(conf, live.destination, api, withMaxChunkRawBytes(1))
		sendAll(t, m, event(9000)) // the channel commits offset 9000
		api.setFailAppend(func(n int) (error, bool) {
			if n == 2 {
				return &restapi.APIError{StatusCode: http.StatusServiceUnavailable, Message: "injected"}, false
			}
			return nil, false
		})
		sendAll(t, m, event(301), event(302), event(303)) // as if they became visible late
		requireOnce(t, 9000, 301, 302, 303)
	})

	t.Run("job IDs below the channel's committed offset, resolved after a restart from the import's chunk ends", func(t *testing.T) {
		conf := newConf("hp-edge-b2") // its own channel
		m := newManager(conf, live.destination, nil, withMaxChunkRawBytes(1))
		sendAll(t, m, event(9500)) // the channel commits offset 9500

		file, jobIDs := writeBatch(t, event(601), event(602), event(603)) // as if they became visible late
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
		importID, imports := importIDOf(t, out)
		require.Len(t, imports, 1)
		require.Equal(t, []int64{601, 602, 603}, imports[0].ChunkEnds, "one append per row, each ending below 9500")

		// A restart: a fresh state, so nothing records what was appended. Polled at once, the rows may not have
		// committed yet: then Poll waits for the pending commits before reopening the channel, and the reopen
		// finds 603, one of the import's chunk ends.
		restarted := newManager(conf, live.destination, nil)
		res := live.pollUntilDone(restarted, importID, true)
		require.False(t, res.HasFailed, res.Error)
		requireOnce(t, 9500, 601, 602, 603)
	})

	t.Run("two pods write the same table at once, adding the same new column", func(t *testing.T) {
		withColumn := func(e testEvent) testEvent {
			e.columns["PLAN"] = "string"
			e.data["PLAN"] = "pro"
			return e
		}
		pods := []*ManagerV2{
			newManager(newConf("hp-edge-pod-a"), live.destination, nil),
			newManager(newConf("hp-edge-pod-b"), live.destination, nil),
		}
		var wg sync.WaitGroup
		for i, m := range pods {
			wg.Go(func() {
				base := int64(400 + 10*i)
				sendAll(t, m, withColumn(event(base+1)), withColumn(event(base+2)), withColumn(event(base+3)))
			})
		}
		wg.Wait()
		requireOnce(t, 401, 402, 403, 411, 412, 413)
		require.Equal(t, "6", live.scalar(`SELECT COUNT(*) FROM %s WHERE PLAN = 'pro'`, "EDGE"))
	})

	t.Run("a manager rebuilt mid-import keeps the import, without reopening the channel", func(t *testing.T) {
		api := &faultyAPI{hpAPI: realAPI(t)}
		m := newManager(live.conf, live.destination, api)
		file, jobIDs := writeBatch(t, event(501), event(502))
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
		importID, _ := importIDOf(t, out)
		opens := api.openCount()

		rebuilt := newManager(live.conf, live.destination, api, withState(m.state))
		require.False(t, live.pollUntilDone(rebuilt, importID, true).HasFailed)
		require.Equal(t, opens, api.openCount(), "the rebuilt manager reused the open channel")
		requireOnce(t, 501, 502)
	})

	t.Run("a column whose type changed outside RudderStack is read again once the cache expires", func(t *testing.T) {
		var clockOffset atomic.Int64
		m := newManager(live.conf, live.destination, nil,
			withClock(func() time.Time { return time.Now().Add(time.Duration(clockOffset.Load())) }))
		sendAll(t, m, event(701)) // N is a NUMBER column
		_, err := live.db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %q.%q DROP COLUMN N`, namespace, "EDGE"))
		require.NoError(t, err)
		_, err = live.db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %q.%q ADD COLUMN N VARCHAR`, namespace, "EDGE"))
		require.NoError(t, err)

		clockOffset.Store(int64(13 * time.Hour)) // the cached schema expires
		sendAll(t, m, event(702))
		requireOnce(t, 701, 702)
		require.Equal(t, "702", live.scalar(`SELECT N FROM %s WHERE ID = 'edge-702'`, "EDGE"), "the int is sent as text to the new VARCHAR column")
	})

	t.Run("a role that doesn't exist aborts the batch rather than retrying it forever", func(t *testing.T) {
		dest := newDestination("HP_EDGE_NO_SUCH_ROLE")
		m := newManager(live.conf, &dest, nil)
		file, jobIDs := writeBatch(t, event(801))
		out := m.Upload(ctx, &common.AsyncUploadInput{ImportingJobIDs: jobIDs, FileName: file, Destination: &dest})
		t.Logf("aborted=%v (%s) failed=%v (%s)", out.AbortJobIDs, out.AbortReason, out.FailedJobIDs, out.FailedReason)
		require.Equal(t, jobIDs, out.AbortJobIDs)
	})

	t.Run("throughput smoke test: two tables of 16 MB in one batch", func(t *testing.T) {
		m := newManager(live.conf, live.destination, nil)
		var events []testEvent
		for i := range int64(64) {
			for _, table := range []string{"BULK_A", "BULK_B"} {
				events = append(events, testEvent{
					table:   table,
					jobID:   1000 + i*2 + map[string]int64{"BULK_A": 0, "BULK_B": 1}[table],
					columns: map[string]string{"ID": "string", "PAYLOAD": "string"},
					data:    map[string]any{"ID": fmt.Sprintf("%s-%d", table, i), "PAYLOAD": hex.EncodeToString(randomBytes(128 * 1024))},
				})
			}
		}
		file, jobIDs := writeBatch(t, events...)
		start := time.Now()
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		uploaded := time.Since(start)
		require.Len(t, out.ImportingJobIDs, len(jobIDs), out.FailedReason+out.AbortReason)
		importID, _ := importIDOf(t, out)
		live.pollUntilDone(m, importID, false)
		committed := time.Since(start)
		t.Logf("SMOKE 2 x 16 MB: upload %s (%.1f MB/s from this machine), committed after %s", uploaded.Round(time.Millisecond), 32/uploaded.Seconds(), committed.Round(time.Second))
		require.Equal(t, "64", live.scalar(`SELECT COUNT(*) FROM %s`, "BULK_A"))
		require.Equal(t, "64", live.scalar(`SELECT COUNT(*) FROM %s`, "BULK_B"))
	})
}
