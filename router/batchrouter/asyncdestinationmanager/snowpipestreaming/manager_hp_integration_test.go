package snowpipestreaming

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"database/sql"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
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
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/compose"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/compose/testcompose"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/testhelper"
	"github.com/rudderlabs/rudder-server/testhelper/backendconfigtest"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
	"github.com/rudderlabs/rudder-server/warehouse/validations"
)

func TestManagerV2Integration(t *testing.T) {
	testhelper.SkipWithoutCredentials(t, testhelper.TestKeyPairUnencrypted, testhelper.TestKeyPairEncrypted)
	validations.Init()

	t.Run("unencrypted key", func(t *testing.T) { runHPIntegration(t, testhelper.TestKeyPairUnencrypted, true) })
	t.Run("encrypted key", func(t *testing.T) { runHPIntegration(t, testhelper.TestKeyPairEncrypted, false) })
}

type hpLive struct {
	t           *testing.T
	clockOffset atomic.Int64 // added to the managers' clock, e.g. to expire cached schemas
	ctx         context.Context
	conf        *config.Config
	creds       *testhelper.TestCredentials
	destination *backendconfig.DestinationT
	namespace   string
	sm          *snowflake.Snowflake
	db          *sql.DB
}

func liveConf(instanceID string) *config.Config {
	conf := config.New()
	conf.Set("INSTANCE_ID", instanceID)
	conf.Set("SnowpipeStreaming.maxBufferCapacity", 64*1024*1024)
	// Short, so imports Snowflake never commits are recovered within a test.
	conf.Set("SnowpipeStreaming.stuckPipelineThresholdInMinutes", 1)
	return conf
}

func liveDestination(creds *testhelper.TestCredentials, idPrefix, namespace string, extra map[string]any) backendconfig.DestinationT {
	b := backendconfigtest.NewDestinationBuilder("SNOWPIPE_STREAMING").
		WithID(idPrefix+hex.EncodeToString(randomBytes(4))).
		WithConfigOption("account", creds.Account).
		WithConfigOption("warehouse", creds.Warehouse).
		WithConfigOption("database", creds.Database).
		WithConfigOption("role", creds.Role).
		WithConfigOption("user", creds.User).
		WithConfigOption("useKeyPairAuth", true).
		WithConfigOption("privateKey", creds.PrivateKey).
		WithConfigOption("namespace", namespace)
	for key, value := range extra {
		b = b.WithConfigOption(key, value)
	}
	return b.Build()
}

func newHPLive(t *testing.T, credsKey, idPrefix, instanceID string, extra func(*testhelper.TestCredentials) map[string]any) *hpLive {
	creds, err := testhelper.GetSnowpipeTestCredentials(credsKey)
	require.NoError(t, err)
	ctx := context.Background()
	namespace := testhelper.RandSchema()
	destination := liveDestination(creds, idPrefix, namespace, extra(creds))

	sm := snowflake.New(config.New(), logger.NOP, stats.NOP)
	require.NoError(t, sm.Setup(ctx, whutils.ModelWarehouse{Namespace: namespace, Destination: destination}, whutils.NewNoOpUploader()))
	t.Cleanup(func() { sm.Cleanup(ctx) })
	t.Cleanup(func() {
		_, err := sm.DB.DB.ExecContext(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, namespace))
		require.NoError(t, err)
	})
	return &hpLive{t: t, ctx: ctx, conf: liveConf(instanceID), creds: creds, destination: &destination, namespace: namespace, sm: sm, db: sm.DB.DB}
}

func (l *hpLive) upload(m *ManagerV2, events ...testEvent) (string, []*importInfo) {
	l.t.Helper()
	file, jobIDs := writeBatch(l.t, events...)
	out := m.Upload(l.ctx, l.asyncDest(file, jobIDs))
	require.Equal(l.t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
	return importIDOf(l.t, out)
}

func (l *hpLive) load(m *ManagerV2, events ...testEvent) {
	l.t.Helper()
	importID, _ := l.upload(m, events...)
	l.pollUntilDone(m, importID, false)
}

func runHPIntegration(t *testing.T, credsKey string, full bool) {
	live := newHPLive(t, credsKey, "hp-", "hp-it-0", func(creds *testhelper.TestCredentials) map[string]any {
		return map[string]any{"privateKeyPassphrase": creds.PrivateKeyPassphrase}
	})
	ctx, conf, namespace, sm := live.ctx, live.conf, live.namespace, live.sm

	t.Run("dispatcher sends the batch on the high-performance path: schema and tables created, rows committed, JSON native", func(t *testing.T) {
		conf.Set("SnowpipeStreaming.highPerformance.enabled", true)
		d := NewManager(conf, logger.NOP, stats.NOP, live.destination)

		file, jobIDs := writeBatch(t, liveTrack(1, "a"), liveTrack(2, "b"), livePage(3), liveTrack(4, "c"))
		out := d.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Empty(t, out.FailedJobIDs, out.FailedReason)
		require.Empty(t, out.AbortJobIDs, out.AbortReason)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)

		importID, infos := importIDOf(t, out)
		for _, info := range infos {
			require.Equal(t, versionHP, info.Version)
		}
		live.pollUntilDone(d, importID, false)

		require.Equal(t, 3, live.count("TRACKS"))
		require.Equal(t, 1, live.count("PAGES"))
		require.Equal(t, "OBJECT", live.scalar(`SELECT TYPEOF(CONTEXT) FROM %s WHERE ID = 'id-1'`, "TRACKS"), "VARIANT values are stored as objects, not text")
		require.Equal(t, `["x","y"]`, live.scalar(`SELECT TAGS FROM %s WHERE ID = 'id-1'`, "TRACKS"))
		require.Equal(t, "a", live.scalar(`SELECT CONTEXT:name::string FROM %s WHERE ID = 'id-1'`, "TRACKS"))
		require.Equal(t, "1795514400123", live.scalar(`SELECT DATE_PART(EPOCH_MILLISECOND, RECEIVED_AT) FROM %s WHERE ID = 'id-1'`, "TRACKS"), "2026-11-24T10:00:00.123Z, in UTC")
	})

	t.Run("the namespace's columns are read in one SHOW COLUMNS, and a table's on its own", func(t *testing.T) {
		session := &snowflakeSession{namespace: namespace, connect: func(context.Context) (*snowflake.Snowflake, error) { return sm, nil }}
		tables, truncated, err := session.NamespaceColumns(ctx)
		require.NoError(t, err)
		require.False(t, truncated)
		require.Contains(t, tables, "TRACKS")
		require.Contains(t, tables, "PAGES")
		require.Equal(t, "string", tables["TRACKS"]["ID"])
		require.Equal(t, "datetime", tables["TRACKS"]["RECEIVED_AT"])

		columns, err := session.Columns(ctx, "TRACKS")
		require.NoError(t, err)
		require.Equal(t, tables["TRACKS"], columns)
		_, err = session.Columns(ctx, "MISSING")
		require.ErrorIs(t, err, errTableNotFound)
	})

	if !full {
		return // for the encrypted key, proving that it authenticates and loads is enough
	}

	t.Run("pre-flight opens a channel on a valid destination, and says what is refused otherwise", func(t *testing.T) {
		require.NoError(t, Preflight(ctx, conf, logger.NOP, live.destination, "tracks"))

		missing := Preflight(ctx, conf, logger.NOP, live.destination, "no_such_table")
		pfErr, ok := errors.AsType[*PreflightError](missing)
		require.True(t, ok, "%v", missing)
		require.Equal(t, PreflightTable, pfErr.Check, "%v", missing)

		wrongRole := *live.destination
		wrongRole.Config = maps.Clone(live.destination.Config)
		wrongRole.Config["role"] = "RUDDER_PREFLIGHT_NO_SUCH_ROLE"
		refused := Preflight(ctx, conf, logger.NOP, &wrongRole, "tracks")
		pfErr, ok = errors.AsType[*PreflightError](refused)
		require.True(t, ok, "%v", refused)
		require.Contains(t, []PreflightCheck{PreflightAuth, PreflightGrants}, pfErr.Check, "%v", refused)
		t.Logf("wrong role: %v", refused) // identifiers only
	})

	statsStore, err := memstats.New()
	require.NoError(t, err)
	m := live.newManager(statsStore)

	t.Run("a new column is added before sending and lands on the open channel", func(t *testing.T) {
		live.load(m, liveTrack(10, "d").with("PLAN", "string", "pro"))
		require.Equal(t, "pro", live.scalar(`SELECT PLAN FROM %s WHERE ID = 'id-10'`, "TRACKS"))
	})

	t.Run("JSON strings in a json column land as JSON, scalars included, as on classic", func(t *testing.T) {
		live.load(m,
			liveTrack(13, "n").with("PROPS", "json", `5`),
			liveTrack(14, "s").with("PROPS", "json", `"abc"`),
			liveTrack(15, "t").with("PROPS", "json", `not json`),
		)
		for _, c := range []struct{ id, want string }{{"id-13", "INTEGER 5"}, {"id-14", "VARCHAR abc"}, {"id-15", "VARCHAR not json"}} {
			require.Equal(t, c.want, live.scalar(`SELECT TYPEOF(PROPS) || ' ' || PROPS::string FROM %s WHERE ID = '`+c.id+`'`, "TRACKS"), c.id)
		}
	})

	t.Run("a value of the wrong type goes to the discards table", func(t *testing.T) {
		live.load(m, liveTrack(11, "e").with("AMOUNT", "int", 5))

		importID, infos := live.upload(m, liveTrack(12, "f").with("AMOUNT", "string", "lots"))
		require.Len(t, infos, 2)
		live.pollUntilDone(m, importID, false)

		require.Equal(t, "lots", live.scalar(`SELECT COLUMN_VALUE FROM %s WHERE ROW_ID = 'id-12' AND COLUMN_NAME = 'AMOUNT'`, "RUDDER_DISCARDS"))
		require.Equal(t, "", live.scalar(`SELECT COALESCE(TO_VARCHAR(AMOUNT), '') FROM %s WHERE ID = 'id-12'`, "TRACKS"))
	})

	t.Run("a batch larger than a request is split in ordered chunks, and a row too large for any request is aborted alone", func(t *testing.T) {
		var events []testEvent
		for i := int64(20); i < 24; i++ {
			e := liveTrack(i, "big")
			e.data["EVENT"] = hex.EncodeToString(randomBytes(1200 * 1024)) // 2.4 MB, compresses to ~1.3 MB
			events = append(events, e)
		}
		huge := liveTrack(24, "huge")
		huge.data["EVENT"] = hex.EncodeToString(randomBytes(5 * 1024 * 1024)) // ~5.4 MB compressed: no request can hold it
		events = append(events, huge, liveTrack(25, "after"))

		file, jobIDs := writeBatch(t, events...)
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Equal(t, []int64{24}, out.AbortJobIDs)
		require.Equal(t, []int64{20, 21, 22, 23, 25}, out.ImportingJobIDs, out.FailedReason)
		importID, infos := importIDOf(t, out)
		require.Equal(t, "25", infos[0].Offset)
		live.pollUntilDone(m, importID, false)
		require.Equal(t, 5, live.int(`SELECT COUNT(*) FROM %s WHERE ID IN ('id-20','id-21','id-22','id-23','id-25')`, "TRACKS"))
	})

	t.Run("rows Snowflake rejects abort the import's jobs, while the other rows still land", func(t *testing.T) {
		// The same declared type as the column, so no discard: Snowflake skips the row.
		file, jobIDs := writeBatch(t, liveTrack(30, "g").with("AMOUNT", "int", "not-a-number"), liveTrack(31, "h"))
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		importID, _ := importIDOf(t, out)
		res := live.pollUntilDone(m, importID, true)
		require.True(t, res.HasFailed, "reported, so that the batch router asks for the jobs' outcome")
		outcome := uploadStats(t, m, file, jobIDs, res.FailedJobParameters)
		require.ElementsMatch(t, jobIDs, outcome.Metadata.AbortedKeys, "aborted, not retried: a retry would duplicate id-31")
		require.Contains(t, outcome.Metadata.AbortedReasons[30], "Snowflake rejected 1 rows")
		require.Equal(t, 0, live.int(`SELECT COUNT(*) FROM %s WHERE ID = 'id-30'`, "TRACKS"))
		require.Equal(t, 1, live.int(`SELECT COUNT(*) FROM %s WHERE ID = 'id-31'`, "TRACKS"))
		require.Eventually(t, func() bool {
			return statsStore.Get("snowpipe_streaming_row_errors", live.hpTags()).LastValue() >= 1
		}, time.Minute, time.Second)
	})

	t.Run("after a restart mid-import, the retry neither loses nor duplicates rows", func(t *testing.T) {
		events := []testEvent{liveTrack(40, "i"), liveTrack(41, "j"), liveTrack(42, "k")}
		file, jobIDs := writeBatch(t, events...)
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		importID, _ := importIDOf(t, out)

		// A new process polls without channel state: uncommitted imports fail and their channels reopen.
		restarted := live.newManager(stats.NOP)
		res := live.pollUntilDone(restarted, importID, true)
		var retry []int64
		if res.HasFailed {
			st := uploadStats(t, restarted, file, jobIDs, res.FailedJobParameters)
			retry = st.Metadata.FailedKeys
			t.Logf("failed after restart: %v, succeeded: %v", st.Metadata.FailedKeys, st.Metadata.SucceededKeys)
		} else {
			t.Log("committed before the restarted poll")
		}
		if len(retry) > 0 {
			var retryEvents []testEvent
			for _, e := range events {
				for _, id := range retry {
					if e.jobID == id {
						retryEvents = append(retryEvents, e)
					}
				}
			}
			file, jobIDs := writeBatch(t, retryEvents...)
			out := restarted.Upload(ctx, live.asyncDest(file, jobIDs))
			importID, _ := importIDOf(t, out)
			live.pollUntilDone(restarted, importID, false)
		}
		countRows := func() int {
			return live.int(`SELECT COUNT(*) FROM %s WHERE ID IN ('id-40','id-41','id-42')`, "TRACKS")
		}
		require.Equal(t, 3, countRows())
		require.Equal(t, 3, live.int(`SELECT COUNT(DISTINCT ID) FROM %s WHERE ID IN ('id-40','id-41','id-42')`, "TRACKS"))
		// Nothing wrongly left in flight may commit later and duplicate a row.
		require.Never(t, func() bool { return countRows() != 3 }, 20*time.Second, 2*time.Second)
		m = restarted
	})

	// Every job reported as committed must be in the table exactly once.
	for i, tc := range []struct {
		name string
		ddl  string
	}{
		{name: "a table dropped while its channel is open is recreated", ddl: `DROP TABLE %s`},
		{name: "a table replaced while its channel is open keeps loading", ddl: `CREATE OR REPLACE TABLE %s (ID VARCHAR, URL VARCHAR, RECEIVED_AT TIMESTAMP_TZ)`},
		{name: "a column dropped while its channel is open is added back once the schema cache expires", ddl: `ALTER TABLE %s DROP COLUMN URL`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := int64(100 * (i + 1))
			require.NotEmpty(t, live.sendUntilCommitted(m, base, base+10), "warm-up") // cache warm, channel open

			_, err := live.db.ExecContext(ctx, fmt.Sprintf(tc.ddl, fmt.Sprintf("%q.%q", namespace, "PAGES")))
			require.NoError(t, err)
			if strings.Contains(tc.ddl, "DROP COLUMN") {
				live.clockOffset.Store(int64(13 * time.Hour)) // the schema cache expires
				defer live.clockOffset.Store(0)
			}

			committed := live.sendUntilCommitted(m, base+20, base+30)
			require.NotEmpty(t, committed, "loading resumes within a few batches")
			for _, id := range committed {
				require.Equal(t, 1, live.int(fmt.Sprintf(`SELECT COUNT(*) FROM %%s WHERE ID = 'page-%d'`, id), "PAGES"))
			}
			require.Equal(t, "https://example.com", live.scalar(fmt.Sprintf(`SELECT URL FROM %%s WHERE ID = 'page-%d'`, committed[0]), "PAGES"))
		})
	}
}

func (l *hpLive) sendUntilCommitted(m *ManagerV2, first, last int64) []int64 {
	l.t.Helper()
	for jobID := first; jobID <= last; jobID++ {
		file, jobIDs := writeBatch(l.t, livePage(jobID))
		out := m.Upload(l.ctx, l.asyncDest(file, jobIDs))
		l.t.Logf("job %d: importing=%v failed=%v aborted=%v %s%s", jobID, out.ImportingJobIDs, out.FailedJobIDs, out.AbortJobIDs, out.FailedReason, out.AbortReason)
		if len(out.ImportingJobIDs) == 0 {
			continue
		}
		importID, _ := importIDOf(l.t, out)
		res := l.pollUntilDone(m, importID, true)
		l.t.Logf("job %d: poll failed=%v %s", jobID, res.HasFailed, res.FailedJobParameters)
		if !res.HasFailed {
			return out.ImportingJobIDs
		}
	}
	return nil
}

func (l *hpLive) newManager(statsFactory stats.Stats) *ManagerV2 {
	clock := withClock(func() time.Time { return time.Now().Add(time.Duration(l.clockOffset.Load())) })
	return NewV2(l.conf, statsFactory, l.destination, New(l.conf, logger.NOP, statsFactory, l.destination), clock)
}

func (l *hpLive) hpTags() stats.Tags {
	return stats.Tags{"module": "batch_router", "workspaceId": l.destination.WorkspaceID, "destType": "SNOWPIPE_STREAMING", "destinationId": l.destination.ID, "version": "2"}
}

func (l *hpLive) asyncDest(file string, jobIDs []int64) *common.AsyncUploadInput {
	return &common.AsyncUploadInput{ImportingJobIDs: jobIDs, FileName: file, Destination: l.destination}
}

func (l *hpLive) pollUntilDone(m asyncManager, importID string, allowFailure bool) common.PollStatusResponse {
	l.t.Helper()
	var res common.PollStatusResponse
	require.Eventually(l.t, func() bool {
		res = m.Poll(l.ctx, common.AsyncPoll{ImportId: importID})
		return !res.InProgress
	}, 3*time.Minute, 2*time.Second, "import still in progress after 3 minutes")
	if !allowFailure {
		require.False(l.t, res.HasFailed, "import failed: %s %s", res.Error, res.FailedJobParameters)
	}
	return res
}

func (l *hpLive) count(table string) int {
	return l.int(`SELECT COUNT(*) FROM %s`, table)
}

func (l *hpLive) int(query, table string) int {
	l.t.Helper()
	n, err := strconv.Atoi(l.scalar(query, table))
	require.NoError(l.t, err)
	return n
}

func (l *hpLive) scalar(query, table string) string {
	l.t.Helper()
	var v sql.NullString
	q := fmt.Sprintf(query, fmt.Sprintf("%q.%q", l.namespace, table))
	require.NoError(l.t, l.db.QueryRowContext(l.ctx, q).Scan(&v), q)
	return v.String
}

func liveTrack(jobID int64, name string) testEvent {
	id := "id-" + strconv.FormatInt(jobID, 10)
	return testEvent{
		table: "TRACKS",
		jobID: jobID,
		columns: map[string]string{
			"ID": "string", "EVENT": "string", "CONTEXT": "json", "TAGS": "string", "RECEIVED_AT": "datetime", "UUID_TS": "datetime",
		},
		data: map[string]any{
			"ID":          id,
			"EVENT":       "clicked",
			"CONTEXT":     map[string]any{"name": name, "nested": map[string]any{"list": []any{1, 2}}},
			"TAGS":        []any{"x", "y"},
			"RECEIVED_AT": "2026-11-24T10:00:00.123Z",
		},
	}
}

func livePage(jobID int64) testEvent {
	return testEvent{
		table:   "PAGES",
		jobID:   jobID,
		columns: map[string]string{"ID": "string", "URL": "string", "RECEIVED_AT": "datetime"},
		data:    map[string]any{"ID": "page-" + strconv.FormatInt(jobID, 10), "URL": "https://example.com", "RECEIVED_AT": "2026-11-24T10:00:00.000Z"},
	}
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

type faultyAPI struct {
	hpAPI
	mu      sync.Mutex
	appends int
	// failAppend decides the n-th append's error, and whether it still reaches Snowflake (a lost response).
	failAppend func(n int) (err error, goesThrough bool)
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

func TestManagerV2IntegrationEdgeCases(t *testing.T) {
	testhelper.SkipWithoutCredentials(t, testhelper.TestKeyPairUnencrypted)
	validations.Init()
	live := newHPLive(t, testhelper.TestKeyPairUnencrypted, "hp-edge-", "hp-edge-0", func(*testhelper.TestCredentials) map[string]any { return nil })
	ctx, creds, namespace := live.ctx, live.creds, live.namespace

	realAPI := func(t *testing.T, opts ...restapi.Opt) hpAPI {
		key, err := restapi.ParsePrivateKey(whutils.FormatPemContent(creds.PrivateKey), "")
		require.NoError(t, err)
		client, err := restapi.New(restapi.Config{Account: creds.Account, User: creds.User, Role: creds.Role, PrivateKey: key}, opts...)
		require.NoError(t, err)
		return client
	}
	newManager := func(conf *config.Config, opts ...hpOpt) *ManagerV2 {
		return NewV2(conf, stats.NOP, live.destination, New(conf, logger.NOP, stats.NOP, live.destination), opts...)
	}
	withAPI := func(api hpAPI) hpOpt { return withAPIFactory(func(hpCredentials) (hpAPI, error) { return api, nil }) }
	event := func(jobID int64) testEvent {
		return testEvent{
			table:   "EDGE",
			jobID:   jobID,
			columns: map[string]string{"ID": "string", "N": "int", "RECEIVED_AT": "datetime"},
			data:    map[string]any{"ID": "edge-" + strconv.FormatInt(jobID, 10), "N": jobID, "RECEIVED_AT": "2026-11-24T10:00:00.000Z"},
		}
	}
	// Nothing left in flight may commit later and duplicate a row.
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
	// Retries failed jobs until all commit, as batchrouter would.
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

	for _, tc := range []struct {
		name      string
		status    int
		delivered bool // the rows reached Snowflake before the error
		base      int64
	}{
		{name: "an append refused mid-batch: the rows before it commit, the rest are retried, none lost or duplicated", status: http.StatusServiceUnavailable, base: 100},
		{name: "a lost response: the rows reached Snowflake but the client saw an error, and they still land once", status: http.StatusGatewayTimeout, delivered: true, base: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &faultyAPI{hpAPI: realAPI(t)}
			m := newManager(live.conf, withAPI(api), withOneRowPerChunk())
			api.setFailAppend(func(n int) (error, bool) {
				if n == 2 {
					return &restapi.APIError{StatusCode: tc.status}, tc.delivered
				}
				return nil, false
			})
			sendAll(t, m, event(tc.base+1), event(tc.base+2), event(tc.base+3))
			requireOnce(t, tc.base+1, tc.base+2, tc.base+3)
		})
	}

	t.Run("two pods write the same table at once, adding the same new column", func(t *testing.T) {
		withColumn := func(e testEvent) testEvent { return e.with("PLAN", "string", "pro") }
		pods := []*ManagerV2{
			newManager(liveConf("hp-edge-pod-a")),
			newManager(liveConf("hp-edge-pod-b")),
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

	t.Run("a column whose type changed outside RudderStack is read again once the cache expires", func(t *testing.T) {
		m := live.newManager(stats.NOP)
		sendAll(t, m, event(701)) // N is a NUMBER column
		_, err := live.db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %q.%q DROP COLUMN N`, namespace, "EDGE"))
		require.NoError(t, err)
		_, err = live.db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %q.%q ADD COLUMN N VARCHAR`, namespace, "EDGE"))
		require.NoError(t, err)

		live.clockOffset.Store(int64(13 * time.Hour)) // the cached schema expires
		defer live.clockOffset.Store(0)
		sendAll(t, m, event(702))
		requireOnce(t, 701, 702)
		require.Equal(t, "702", live.scalar(`SELECT N FROM %s WHERE ID = 'edge-702'`, "EDGE"), "the int is sent as text to the new VARCHAR column")
	})

	t.Run("a key the user doesn't have aborts the batch rather than retrying it forever", func(t *testing.T) {
		dest := liveDestination(creds, "hp-edge-", namespace, nil)
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		der, err := x509.MarshalPKCS8PrivateKey(key)
		require.NoError(t, err)
		dest.Config["privateKey"] = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})) // valid, but not the user's
		m := NewV2(live.conf, stats.NOP, &dest, New(live.conf, logger.NOP, stats.NOP, &dest))
		file, jobIDs := writeBatch(t, event(802))
		out := m.Upload(ctx, &common.AsyncUploadInput{ImportingJobIDs: jobIDs, FileName: file, Destination: &dest})
		require.Equal(t, jobIDs, out.AbortJobIDs)
	})
}

const icebergExternalVolumeEnv = "SNOWPIPE_STREAMING_ICEBERG_EXTERNAL_VOLUME"

// The flag moves new batches only: an import is polled on the path that wrote it, and both paths share the table.
func TestManagerV2MigrationIntegration(t *testing.T) {
	testhelper.SkipWithoutCredentials(t, testhelper.TestKeyPairUnencrypted)
	validations.Init()
	c := testcompose.New(t, compose.FilePaths([]string{"testdata/docker-compose.rudder-snowpipe-clients.yml"}))
	c.Start(context.Background())

	live := newHPLive(t, testhelper.TestKeyPairUnencrypted, "hp_mig_", "hp-it-mig", func(*testhelper.TestCredentials) map[string]any { return nil })
	live.conf.Set("SnowpipeStreaming.Client.URL", fmt.Sprintf("http://localhost:%d", c.Port("rudder-snowpipe-clients", 9078)))
	const flag = "SnowpipeStreaming.highPerformance.enabled"
	d := NewManager(live.conf, logger.NOP, stats.NOP, live.destination)
	send := func(wantVersion int, events ...testEvent) string {
		t.Helper()
		file, jobIDs := writeBatch(t, events...)
		out := d.Upload(live.ctx, live.asyncDest(file, jobIDs))
		require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
		importID, infos := importIDOf(t, out)
		for _, info := range infos {
			require.Equal(t, wantVersion, info.Version)
		}
		return importID
	}

	classic := send(0, liveTrack(1, "a"), liveTrack(2, "b"))
	live.conf.Set(flag, true) // with the classic import in flight
	hp := send(versionHP, liveTrack(3, "c"), liveTrack(4, "d"))
	live.pollUntilDone(d, classic, false)
	live.pollUntilDone(d, hp, false)

	hp = send(versionHP, liveTrack(5, "e"))
	live.conf.Set(flag, false) // with the HP import in flight
	classic = send(0, liveTrack(6, "f"))
	live.pollUntilDone(d, hp, false)
	live.pollUntilDone(d, classic, false)

	require.Equal(t, 6, live.count("TRACKS"))
	require.Equal(t, 6, live.int(`SELECT COUNT(DISTINCT ID) FROM %s`, "TRACKS"), "every row once")
	require.Equal(t, 6, live.int(`SELECT COUNT(*) FROM %s WHERE TYPEOF(CONTEXT) = 'OBJECT'`, "TRACKS"), "JSON stored the same on both paths")
}

// Iceberg tables store json in varchar columns, so JSON lands as text.
func TestManagerV2IcebergIntegration(t *testing.T) {
	t.Run("v2", func(t *testing.T) { testIcebergTables(t, 2) })
	// Tables are created without ICEBERG_VERSION, so they follow the schema's ICEBERG_VERSION_DEFAULT.
	t.Run("v3", func(t *testing.T) { testIcebergTables(t, 3) })
}

func testIcebergTables(t *testing.T, icebergVersion int) {
	testhelper.SkipWithoutCredentials(t, testhelper.TestKeyPairUnencrypted)
	// Optional even when integration tests are forced: CI's test account has no external volume.
	externalVolume, ok := os.LookupEnv(icebergExternalVolumeEnv)
	if !ok {
		t.Skipf("Skipping %s as %s is not set", t.Name(), icebergExternalVolumeEnv)
	}
	validations.Init()

	live := newHPLive(t, testhelper.TestKeyPairUnencrypted, "hp-ice-", "hp-ice-0", func(*testhelper.TestCredentials) map[string]any {
		return map[string]any{"enableIceberg": true, "externalVolume": externalVolume}
	})
	ctx, namespace, sm := live.ctx, live.namespace, live.sm
	if icebergVersion != 2 {
		_, err := sm.DB.DB.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %q`, namespace))
		require.NoError(t, err)
		_, err = sm.DB.DB.ExecContext(ctx, fmt.Sprintf(`ALTER SCHEMA %q SET ICEBERG_VERSION_DEFAULT = %d`, namespace, icebergVersion))
		require.NoError(t, err)
	}
	m := live.newManager(stats.NOP)

	isIceberg := func(table string) string {
		var v string
		require.NoError(t, live.db.QueryRowContext(ctx,
			`SELECT IS_ICEBERG FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`, namespace, table,
		).Scan(&v))
		return v
	}

	t.Run("tables are created as Iceberg tables and rows are committed, JSON as text", func(t *testing.T) {
		file, jobIDs := writeBatch(t, liveTrack(1, "a"), livePage(2), liveTrack(3, "b"))
		out := m.Upload(ctx, live.asyncDest(file, jobIDs))
		require.Empty(t, out.FailedJobIDs, out.FailedReason)
		require.Empty(t, out.AbortJobIDs, out.AbortReason)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		importID, _ := importIDOf(t, out)
		live.pollUntilDone(m, importID, false)

		require.Equal(t, "YES", isIceberg("TRACKS"))
		require.Equal(t, "YES", isIceberg("PAGES"))
		ddl := live.scalar(`SELECT GET_DDL('TABLE', '%s')`, "TRACKS")
		t.Logf("TRACKS DDL: %s", ddl)
		if icebergVersion == 2 {
			require.NotContains(t, ddl, "ICEBERG_VERSION = 3")
		} else {
			require.Contains(t, ddl, fmt.Sprintf("ICEBERG_VERSION = %d", icebergVersion), "the table is created at the schema's Iceberg version")
		}
		require.Equal(t, 2, live.count("TRACKS"))
		require.Equal(t, 1, live.count("PAGES"))
		require.Equal(t, "a", live.scalar(`SELECT PARSE_JSON(CONTEXT):name::string FROM %s WHERE ID = 'id-1'`, "TRACKS"), "JSON is stored as text in a varchar column")
		require.Equal(t, `["x","y"]`, live.scalar(`SELECT TAGS FROM %s WHERE ID = 'id-1'`, "TRACKS"))
		require.Equal(t, "1795514400123", live.scalar(`SELECT DATE_PART(EPOCH_MILLISECOND, RECEIVED_AT) FROM %s WHERE ID = 'id-1'`, "TRACKS"), "microsecond timestamps keep milliseconds, in UTC")
	})

	t.Run("a new column is added to the Iceberg table and lands on the open channel", func(t *testing.T) {
		live.load(m, liveTrack(10, "c").with("PLAN", "string", "pro").with("SEATS", "int", 7))
		require.Equal(t, "pro", live.scalar(`SELECT PLAN FROM %s WHERE ID = 'id-10'`, "TRACKS"))
		require.Equal(t, "7", live.scalar(`SELECT SEATS FROM %s WHERE ID = 'id-10'`, "TRACKS"))
	})

	t.Run("every type the Iceberg table manager creates round-trips, and nulls land as nulls", func(t *testing.T) {
		live.load(m, liveTrack(20, "e").
			with("SCORE", "float", 1.5). // double precision
			with("ACTIVE", "boolean", true).
			with("BIG", "int", int64(1795514400123)). // beyond 32 bits: number(19,0) on Iceberg tables, events are never typed bigint
			with("NOTE", "string", nil),
			liveTrack(21, "f")) // a row without the new columns

		var precision int
		require.NoError(t, live.db.QueryRowContext(ctx,
			`SELECT NUMERIC_PRECISION FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'TRACKS' AND COLUMN_NAME = 'BIG'`, namespace,
		).Scan(&precision))
		require.Equal(t, 19, precision)
		for _, c := range []struct{ query, want string }{
			{`SELECT SCORE FROM %s WHERE ID = 'id-20'`, "1.5"},
			{`SELECT LOWER(TO_VARCHAR(ACTIVE)) FROM %s WHERE ID = 'id-20'`, "true"},
			{`SELECT BIG FROM %s WHERE ID = 'id-20'`, "1795514400123"},
			{`SELECT IFF(NOTE IS NULL, 'null', NOTE) FROM %s WHERE ID = 'id-20'`, "null"},
			{`SELECT COUNT(*) FROM %s WHERE ID = 'id-21'`, "1"},
		} {
			require.Equal(t, c.want, live.scalar(c.query, "TRACKS"), c.query)
		}
	})

	t.Run("a value of the wrong type goes to the Iceberg discards table", func(t *testing.T) {
		importID, infos := live.upload(m, liveTrack(11, "d").with("SEATS", "string", "many"))
		require.Len(t, infos, 2, "the table's import and the discards' import")
		live.pollUntilDone(m, importID, false)

		require.Equal(t, "YES", isIceberg("RUDDER_DISCARDS"))
		require.Equal(t, "many", live.scalar(`SELECT COLUMN_VALUE FROM %s WHERE ROW_ID = 'id-11' AND COLUMN_NAME = 'SEATS'`, "RUDDER_DISCARDS"))
		require.Equal(t, "", live.scalar(`SELECT COALESCE(TO_VARCHAR(SEATS), '') FROM %s WHERE ID = 'id-11'`, "TRACKS"))
	})
}
