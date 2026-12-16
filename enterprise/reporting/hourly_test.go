package reporting

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"

	"github.com/rudderlabs/rudder-server/enterprise/reporting/client"
	migrator "github.com/rudderlabs/rudder-server/services/sql-migrator"
	utilsTx "github.com/rudderlabs/rudder-server/utils/tx"
	"github.com/rudderlabs/rudder-server/utils/types"
)

func hourlyTestDatabase(t *testing.T) *sql.DB {
	t.Helper()
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	var options []func(*postgres.Config)
	if tag := os.Getenv("HOURLY_TEST_POSTGRES_TAG"); tag != "" {
		options = append(options, postgres.WithTag(tag))
	}
	container, err := postgres.Setup(pool, t, options...)
	require.NoError(t, err)
	db, err := sql.Open("postgres", container.DBDsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	migration := migrator.Migrator{Handle: db, MigrationsTable: "reports_migrations"}
	require.NoError(t, migration.Migrate("reports"))
	_, err = db.ExecContext(t.Context(), `CREATE TABLE gw_journal (operation TEXT, done BOOLEAN, operation_payload JSONB);
		CREATE TABLE gw_jobs_1 (job_id BIGINT PRIMARY KEY, workspace_id TEXT);
		CREATE TABLE gw_job_status_1 (job_id BIGINT, job_state TEXT)`)
	require.NoError(t, err)
	return db
}

func hourlyTestEnrollment(t *testing.T, db *sql.DB, workspace string, start, hours int64) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), `INSERT INTO reporting_hourly_source (emitter_id, region)
		VALUES ('emitter-a', 'us') ON CONFLICT DO NOTHING`)
	require.NoError(t, err)
	var guardInstalled bool
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT reporting_hourly_gateway_guard_valid()`).Scan(&guardInstalled))
	if !guardInstalled {
		_, err := db.ExecContext(t.Context(), `SELECT reporting_hourly_install_gateway_guard();
			UPDATE reporting_hourly_source SET coverage_from=0`)
		require.NoError(t, err)
	}
	// Backdate the synthetic grant to exercise completed hours without
	// waiting for wall-clock rollover. Production grants use the row guard.
	txn, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer func() { _ = txn.Rollback() }()
	_, err = txn.ExecContext(t.Context(), `ALTER TABLE reporting_hourly_enrollment
		DISABLE TRIGGER reporting_hourly_validate_enrollment`)
	require.NoError(t, err)
	_, err = txn.ExecContext(t.Context(), `INSERT INTO reporting_hourly_enrollment
		(workspace_id, start_minute, end_minute, next_minute, contributors, created_at)
		VALUES ($1,$2,$3,$2,ARRAY['region-a/instance-a'],to_timestamp($2::bigint*60))`, workspace, start, start+hours*60)
	require.NoError(t, err)
	_, err = txn.ExecContext(t.Context(), `ALTER TABLE reporting_hourly_enrollment
		ENABLE TRIGGER reporting_hourly_validate_enrollment`)
	require.NoError(t, err)
	require.NoError(t, txn.Commit())
}

type reportExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func insertHourlyTestMetric(t *testing.T, db reportExecer, workspace string, minute, count int64, source, category string) {
	t.Helper()
	definition := ""
	if category != "" {
		definition = "definition-" + source
	}
	_, err := db.ExecContext(t.Context(), `INSERT INTO reports (
		workspace_id, namespace, instance_id, source_definition_id, source_category,
		source_id, destination_id, source_task_run_id, source_job_id, source_job_run_id,
		reported_at, in_pu, pu, status_code, status, count, terminal_state, initial_state
	) VALUES ($1, 'region-a', 'instance-a', $2, $3, $4, '', '', '', '', $5, '', 'gateway',
		200, 'succeeded', $6, false, true)`, workspace, definition, category, source, minute, count)
	require.NoError(t, err)
}

func hourlyTestReporter(t *testing.T, endpoint, token, user, password string) *DefaultReporter {
	t.Helper()
	conf := config.New()
	conf.Set(types.HourlyReportingEnabledKey, true)
	conf.Set("Reporting.hourlyCompleteness.emitterId", "emitter-a")
	conf.Set("Reporting.hourlyCompleteness.region", "us")
	conf.Set("Reporting.hourlyCompleteness.bearerToken", token)
	conf.Set("REPORTING_URL", endpoint)
	conf.Set("REPORTING_USERNAME", user)
	conf.Set("REPORTING_PASSWORD", password)
	conf.Set("Reporting.httpClient.backoff.maxRetries", 0)
	log := logger.NOP
	sub := newConfigSubscriber(log)
	sub.onceInit.Do(func() { close(sub.init) })
	reporter := NewDefaultReporter(t.Context(), conf, log, sub, stats.NOP)
	require.NotNil(t, reporter.hourly)
	reporter.namespace = "region-a"
	reporter.instanceID = "instance-a"
	t.Cleanup(reporter.Stop)
	return reporter
}

func flushTestHourlyMetrics(t *testing.T, r *DefaultReporter, db *sql.DB) {
	t.Helper()
	require.NoError(t, r.hourly.prepare(t.Context(), db, true))
	require.NoError(t, r.deliverHourlyMetrics(t.Context(), db))
}

func countHourlyTestRows(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(t.Context(), query, args...).Scan(&count))
	return count
}

func getHourlyTestSeal(t *testing.T, db *sql.DB, workspace string, minute int64) hourlySeal {
	t.Helper()
	var raw []byte
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT payload FROM reporting_hourly_outbox
		WHERE workspace_id = $1 AND start_minute = $2 ORDER BY revision DESC LIMIT 1`, workspace, minute).Scan(&raw))
	var seal hourlySeal
	require.NoError(t, jsonrs.Unmarshal(raw, &seal))
	return seal
}

func TestHourlyReporting(t *testing.T) {
	db := hourlyTestDatabase(t)
	ctx := t.Context()
	start := time.Now().UTC().Truncate(time.Hour).Add(-4*time.Hour).Unix() / 60
	hourlyTestEnrollment(t, db, "workspace-a", start, 3)
	hourlyTestEnrollment(t, db, "workspace-b", start, 1)

	// A valid receiver deduplicates byte-identical ordinary retries. Simulate
	// both a lost ordinary response and transient/rejected certificate updates.
	var mu sync.Mutex
	metrics := map[string]int{}
	windows := map[string]int{}
	var lateMetricAckLost, windowAckLost bool
	rejected := 0
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		payload, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch req.URL.Path {
		case "/metrics":
			metrics[string(payload)]++
			if !lateMetricAckLost {
				lateMetricAckLost = true
				closeTestResponse(t, w)
				return
			}
		case "/v2/contract-usage/emitter-windows":
			if req.Header.Get("Authorization") != "Bearer local-test-token" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			windows[string(payload)]++
			var window hourlyWindow
			if err := jsonrs.Unmarshal(payload, &window); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if window.WorkspaceID == "workspace-a" && window.StartInclusive == reportMinute(start) && window.SourceRevision == "1" {
				if !windowAckLost {
					windowAckLost = true
					closeTestResponse(t, w)
					return
				}
				if rejected < 4 {
					rejected++
					switch rejected {
					case 1:
						w.WriteHeader(http.StatusBadRequest)
					case 2:
						w.WriteHeader(http.StatusForbidden)
					case 3:
						w.WriteHeader(http.StatusConflict)
					case 4:
						_, _ = io.WriteString(w, `{"revision":"region:a:2","reason":"reconciliation_mismatch"}`)
					}
					return
				}
			}
			if window.Kind == "gap" {
				_, _ = fmt.Fprintf(w, `{"revision":"region:a:3","reason":%q}`, window.Reason)
			} else {
				_, _ = io.WriteString(w, `{"revision":"region:a:1","reason":null}`)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(svc.Close)
	r := hourlyTestReporter(t, svc.URL, "local-test-token", "", "")

	writer, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Rollback() })
	insertHourlyTestMetric(t, writer, "workspace-a", start+14, 5, "source-a", "")

	aborted, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = aborted.Rollback() })
	insertHourlyTestMetric(t, aborted, "workspace-a", start+15, 9, "source-a", "")
	require.NoError(t, aborted.Rollback())

	// The independent connection cannot acquire the DB fence while a writer
	// is still open. Neither workspace gets a premature seal.
	blocked, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	require.Error(t, r.hourly.prepare(blocked, db, true))
	cancel()
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox`))
	require.NoError(t, writer.Commit())

	// An unsupported meter input marks the hour unavailable. An outside
	// workspace has no authority and cannot create a window.
	insertHourlyTestMetric(t, db, "workspace-b", start+19, 9, "unknown-source", "unknown")
	insertHourlyTestMetric(t, db, "outside-coverage", start+20, 2, "source-x", "")
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	insertHourlyTestMetric(t, db, "outside-coverage", start+14, 2, "source-x", "")
	require.Error(t, r.deliverHourlyMetrics(ctx, db))
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reports WHERE workspace_id='workspace-a'`))
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE workspace_id='workspace-a'`))

	// A fresh reporting process resumes exactly the frozen ordinary batch.
	r.Stop()
	r = hourlyTestReporter(t, svc.URL, "local-test-token", "", "")
	require.NoError(t, r.deliverHourlyMetrics(ctx, db))
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reports WHERE workspace_id='workspace-a'`))
	require.Equal(t, 2, countHourlyTestRows(t, db, `SELECT count(*) FROM reports WHERE workspace_id='outside-coverage'`))
	mu.Lock()
	require.Len(t, metrics, 1)
	for _, n := range metrics {
		require.Equal(t, 2, n)
	}
	mu.Unlock()

	flushTestHourlyMetrics(t, r, db)
	flushTestHourlyMetrics(t, r, db)
	flushTestHourlyMetrics(t, r, db)
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	require.NoError(t, r.hourly.prepare(ctx, db, true))

	first := getHourlyTestSeal(t, db, "workspace-a", start)
	require.Equal(t, "seal", first.Kind)
	require.Equal(t, "1", first.SourceRevision)
	require.Equal(t, reportMinute(start+60), first.IngestedThrough)
	require.Equal(t, hourlyCounts{"5", "0", "0"}, first.ByCategory)
	require.Equal(t, []hourlyPoint{{reportMinute(start + 14), hourlyCounts{"5", "0", "0"}}}, first.Points)
	for _, offset := range []int64{60, 120} {
		quiet := getHourlyTestSeal(t, db, "workspace-a", start+offset)
		require.Equal(t, "seal", quiet.Kind)
		require.Equal(t, reportMinute(start+offset), quiet.StartInclusive)
		require.Equal(t, reportMinute(start+offset+60), quiet.EndExclusive)
		require.Equal(t, hourlyCounts{"0", "0", "0"}, quiet.ByCategory)
		require.Equal(t, []hourlyPoint{}, quiet.Points)
	}
	gap := getHourlyTestSeal(t, db, "workspace-b", start)
	require.Equal(t, "gap", gap.Kind)
	require.Equal(t, "incident", gap.Reason)
	require.NoError(t, r.hourly.sendNext(ctx, db)) // gap first
	for _, reason := range []string{"sending hourly reporting request", "status 400", "status 403", "status 409", "reconciliation_mismatch"} {
		err := r.hourly.sendNext(ctx, db)
		require.ErrorContains(t, err, reason)
		var lastError string
		require.NoError(t, db.QueryRowContext(ctx, `SELECT last_error FROM reporting_hourly_outbox
			WHERE workspace_id='workspace-a' AND start_minute=$1 AND ack_revision IS NULL`, start).Scan(&lastError))
		require.Contains(t, lastError, reason)
		_, err = db.ExecContext(ctx, `UPDATE reporting_hourly_outbox SET retry_at = 'epoch'
			WHERE workspace_id='workspace-a' AND start_minute=$1`, start)
		require.NoError(t, err)
	}
	require.NoError(t, r.hourly.sendNext(ctx, db))
	mu.Lock()
	for payload, n := range windows {
		var window hourlyWindow
		require.NoError(t, jsonrs.Unmarshal([]byte(payload), &window))
		if window.WorkspaceID == "workspace-a" && window.StartInclusive == reportMinute(start) {
			require.Equal(t, 6, n)
		}
	}
	mu.Unlock()

	insertHourlyTestMetric(t, db, "workspace-a", start+14, 2, "source-a", "")
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	gap = getHourlyTestSeal(t, db, "workspace-a", start)
	require.Equal(t, "gap", gap.Kind)
	require.Equal(t, "2", gap.SourceRevision)
	require.Equal(t, "backfill_pending", gap.Reason)
	require.Empty(t, gap.IngestedThrough)
	require.NoError(t, r.hourly.sendNext(ctx, db))
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox
		WHERE workspace_id='workspace-a' AND start_minute=$1 AND revision=2 AND ack_revision IS NOT NULL`, start))
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE workspace_id='outside-coverage'`))
}

func closeTestResponse(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		t.Error("HTTP fixture cannot drop an acknowledgment")
		return
	}
	conn, _, err := hijacker.Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	_ = conn.Close()
}

func TestHourlyReportingStalledSealDoesNotBlockOrdinaryDelivery(t *testing.T) {
	db := hourlyTestDatabase(t)
	db.SetMaxOpenConns(1)
	ctx := t.Context()
	start := time.Now().UTC().Truncate(time.Hour).Add(-2*time.Hour).Unix() / 60
	hourlyTestEnrollment(t, db, "workspace-a", start, 1)

	var sealStarted, sealFinished, metricsDelivered atomic.Bool
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if _, err := io.Copy(io.Discard, req.Body); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch req.URL.Path {
		case string(client.RouteHourlyCompleteness):
			sealStarted.Store(true)
			<-req.Context().Done()
			sealFinished.Store(true)
		case "/metrics":
			w.WriteHeader(http.StatusOK)
			metricsDelivered.Store(true)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(svc.Close)
	r := hourlyTestReporter(t, svc.URL, "local-test-token", "", "")
	r.hourly.requestTimeout = 4 * time.Second
	r.mainLoopSleepInterval = config.SingleValueLoader(10 * time.Millisecond)
	require.NoError(t, r.hourly.prepare(ctx, db, true))

	loopCtx, stop := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		r.hourlyLoop(loopCtx, db)
	}()
	t.Cleanup(func() {
		stop()
		<-stopped
	})

	require.Eventually(t, sealStarted.Load, 5*time.Second, 10*time.Millisecond)
	var attempt int
	var retryInFuture bool
	require.NoError(t, db.QueryRowContext(ctx, `SELECT attempt, retry_at > clock_timestamp()
		FROM reporting_hourly_outbox WHERE workspace_id='workspace-a' AND start_minute=$1`, start).
		Scan(&attempt, &retryInFuture))
	require.Equal(t, 1, attempt)
	require.True(t, retryInFuture, "the retry schedule must be durable before HTTP finishes")

	insertHourlyTestMetric(t, db, "outside-coverage", start+65, 5, "source-a", "")
	require.Eventually(t, metricsDelivered.Load, 3*time.Second, 10*time.Millisecond)
	require.False(t, sealFinished.Load(), "ordinary metrics should arrive while the seal request is blocked")
	require.Eventually(t, func() bool {
		var retryAt time.Time
		var lastError sql.NullString
		var ack sql.NullString
		err := db.QueryRowContext(ctx, `SELECT retry_at, last_error, ack_revision
			FROM reporting_hourly_outbox WHERE workspace_id='workspace-a' AND start_minute=$1`, start).
			Scan(&retryAt, &lastError, &ack)
		return err == nil && !ack.Valid && lastError.String == "sending hourly reporting request" && retryAt.After(time.Now())
	}, 6*time.Second, 20*time.Millisecond)
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reports WHERE workspace_id='outside-coverage'`))
}

func TestHourlyReportingDefaultOffAndGatewayTransaction(t *testing.T) {
	db := hourlyTestDatabase(t)
	ctx := t.Context()
	nowMinute := time.Now().UTC().Unix() / 60
	start := nowMinute - nowMinute%60
	conf := config.New()
	conf.Set("Reporting.hourlyCompleteness.emitterId", "emitter-a")
	conf.Set("Reporting.hourlyCompleteness.region", "us")
	conf.Set("Reporting.hourlyCompleteness.bearerToken", "local-test-token")
	require.Nil(t, configuredHourlyReporting(conf, logger.NOP))
	require.NoError(t, (&DefaultReporter{}).Report(ctx, nil, nil))
	copyWithConstrainedTempStorage(t, db, start-60)
	insertHourlyTestMetric(t, db, "workspace-a", start, 300, "initial-history", "")
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_points`))
	_, err := db.ExecContext(ctx, `INSERT INTO reporting_hourly_enrollment
		(workspace_id, start_minute, end_minute, next_minute, contributors)
		VALUES ('previous-hour', $1, $2, $1, ARRAY['region-a/instance-a'])`, start-60, start)
	require.Error(t, err, "a new enrollment cannot attest the previous hour")
	hourlyTestEnrollment(t, db, "workspace-a", start, 2)
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_points`))
	r := hourlyTestReporter(t, "http://127.0.0.1", "local-test-token", "", "")

	report := func(source, definition, category string, count int64) *types.PUReportedMetric {
		return &types.PUReportedMetric{
			ConnectionDetails: types.ConnectionDetails{SourceID: source, SourceDefinitionID: definition, SourceCategory: category},
			PUDetails:         types.PUDetails{PU: types.GATEWAY, InitialPU: true},
			StatusDetail:      &types.StatusDetail{Status: "succeeded", Count: count},
			// The source may no longer exist in the config subscriber when
			// processing an already-created metric.
			ReportingWorkspaceID: "workspace-a",
		}
	}
	write, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	txn := &utilsTx.Tx{Tx: write}
	t.Cleanup(func() { _ = txn.Rollback() })
	_, err = txn.ExecContext(ctx, `INSERT INTO gw_jobs_1 VALUES (1,'workspace-a');
		INSERT INTO gw_job_status_1 VALUES (1,'succeeded')`)
	require.NoError(t, err)
	var witnesses int
	require.NoError(t, txn.QueryRowContext(ctx, `SELECT count(*) FROM reporting_hourly_gateway_pending`).Scan(&witnesses))
	require.Equal(t, 1, witnesses)
	require.NoError(t, r.Report(ctx, []*types.PUReportedMetric{
		report("sdk", "", "", 5),
		report("webhook", "def-webhook", "webhook", 3),
		report("retl", "def-warehouse", "WAREHOUSE", 4),
		report("etl1", "def-cloud", "cloud", 6),
		report("etl2", "def-singer", "singer-protocol", 7),
		{ReportingWorkspaceID: "workspace-a", ReportingInputMissing: true},
	}, txn))
	require.NoError(t, txn.QueryRowContext(ctx, `SELECT count(*) FROM reporting_hourly_gateway_pending`).Scan(&witnesses))
	require.Zero(t, witnesses)
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_points`))
	require.NoError(t, txn.Commit())
	var eventStream, reverseETL, etl string
	require.NoError(t, db.QueryRowContext(ctx, `SELECT sum(event_stream)::text, sum(reverse_etl)::text, sum(etl)::text
		FROM reporting_hourly_points WHERE workspace_id='workspace-a'`).Scan(&eventStream, &reverseETL, &etl))
	require.Equal(t, hourlyCounts{"8", "4", "13"}, hourlyCounts{eventStream, reverseETL, etl})
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_windows WHERE reason='incident'`))
}

func copyWithConstrainedTempStorage(t *testing.T, db *sql.DB, minute int64) {
	t.Helper()
	txn, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer func() { _ = txn.Rollback() }()
	_, err = txn.ExecContext(t.Context(), `SET LOCAL work_mem = '64kB'; SET LOCAL temp_file_limit = '128kB'`)
	require.NoError(t, err)
	stmt, err := txn.PrepareContext(t.Context(), `COPY reports (workspace_id, namespace, instance_id,
		destination_id, reported_at, status, sample_event) FROM STDIN`)
	require.NoError(t, err)
	defer func() { _ = stmt.Close() }()
	sample := strings.Repeat("x", 768)
	for range 2000 {
		_, err := stmt.ExecContext(t.Context(), "outside-coverage", "region-a", "instance-a", "", minute, "succeeded", sample)
		require.NoError(t, err)
	}
	_, err = stmt.ExecContext(t.Context())
	require.NoError(t, err)
	require.NoError(t, stmt.Close())
	require.NoError(t, txn.Commit())
}

func TestHourlyReportingGatewayWitnessCoversMixedWritersAndRotation(t *testing.T) {
	db := hourlyTestDatabase(t)
	ctx := t.Context()
	nowMinute := time.Now().UTC().Unix() / 60
	start := nowMinute - nowMinute%60
	hourlyTestEnrollment(t, db, "workspace-a", start, 2)
	hourlyTestEnrollment(t, db, "workspace-b", start, 2)
	r := hourlyTestReporter(t, "http://127.0.0.1", "local-test-token", "", "")
	_, err := db.ExecContext(ctx, `INSERT INTO gw_jobs_1 VALUES (1,'workspace-a'),(2,'workspace-b')`)
	require.NoError(t, err)

	covered, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = covered.Rollback() })
	_, err = covered.ExecContext(ctx, `INSERT INTO gw_job_status_1 VALUES (1,'succeeded')`)
	require.NoError(t, err)
	uncovered, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = uncovered.Rollback() })
	_, err = uncovered.ExecContext(ctx, `INSERT INTO gw_job_status_1 VALUES (2,'succeeded')`)
	require.NoError(t, err)

	// A correctly configured processor may legitimately produce no initial
	// gateway metrics after filtering. The other writer commits without the
	// reporter, so its workspace alone must be unavailable.
	require.NoError(t, r.Report(ctx, nil, &utilsTx.Tx{Tx: covered}))
	require.NoError(t, covered.Commit())
	blocked, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	require.Error(t, r.hourly.prepare(blocked, db, true))
	cancel()
	require.NoError(t, uncovered.Commit())
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_windows WHERE workspace_id='workspace-a'`))
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_windows WHERE workspace_id='workspace-b' AND reason='missing_batch'`))

	// The journal attaches the guard in the dataset's creation transaction,
	// after historical status copies and before any other writer can use it.
	_, err = db.ExecContext(ctx, `
		INSERT INTO gw_journal VALUES ('MIGRATE_COPY',false,'{"to":{"job":"gw_jobs_2","status":"gw_job_status_2"}}');
		CREATE TABLE gw_jobs_2 (job_id BIGINT PRIMARY KEY, workspace_id TEXT);
		CREATE TABLE gw_job_status_2 (job_id BIGINT, job_state TEXT);
		INSERT INTO gw_jobs_2 VALUES (3,'workspace-a');
		INSERT INTO gw_job_status_2 VALUES (3,'succeeded');
		UPDATE gw_journal SET done=true`)
	require.NoError(t, err)
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_windows WHERE workspace_id='workspace-a'`))
	_, err = db.ExecContext(ctx, `INSERT INTO gw_job_status_2 VALUES (3,'succeeded')`)
	require.NoError(t, err)
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_windows WHERE workspace_id='workspace-a' AND reason='missing_batch'`))

	// A compatible reporter cannot clear a witness when the job row does
	// not identify its workspace.
	hourlyTestEnrollment(t, db, "workspace-c", start, 2)
	unknown, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = unknown.Rollback() })
	_, err = unknown.ExecContext(ctx, `INSERT INTO gw_job_status_2 VALUES (4,'succeeded')`)
	require.NoError(t, err)
	require.NoError(t, r.Report(ctx, nil, &utilsTx.Tx{Tx: unknown}))
	require.NoError(t, unknown.Commit())
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_windows WHERE workspace_id='workspace-c' AND reason='missing_batch'`))
}

func TestHourlyReportingWithholdsNewAndQueuedSealsWhenGuardIsMissing(t *testing.T) {
	db := hourlyTestDatabase(t)
	ctx := t.Context()
	start := time.Now().UTC().Truncate(time.Hour).Add(-3*time.Hour).Unix() / 60
	hourlyTestEnrollment(t, db, "workspace-a", start, 2)
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		t.Errorf("unexpected request after losing the gateway guard: %s", req.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(svc.Close)
	r := hourlyTestReporter(t, svc.URL, "local-test-token", "", "")
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	require.Equal(t, "seal", getHourlyTestSeal(t, db, "workspace-a", start).Kind)

	_, err := db.ExecContext(ctx, `ALTER TABLE gw_job_status_1 DISABLE TRIGGER reporting_hourly_gateway_guard`)
	require.NoError(t, err)
	require.NoError(t, r.hourly.sendNext(ctx, db))
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	_, err = db.ExecContext(ctx, `ALTER TABLE gw_job_status_1 ENABLE TRIGGER reporting_hourly_gateway_guard`)
	require.NoError(t, err)
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	require.NoError(t, r.hourly.sendNext(ctx, db))
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE attempt=0`))
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE start_minute=$1`, start+60))
}

func TestHourlyReportingWithholdsSealsAfterPartitionMigration(t *testing.T) {
	db := hourlyTestDatabase(t)
	ctx := t.Context()
	_, err := db.ExecContext(ctx, `INSERT INTO reporting_hourly_source (emitter_id,region) VALUES ('emitter-a','us');
		CREATE TABLE gw_buffered_partitions (partition_id TEXT);
		CREATE TABLE gw_buf_journal (done BOOLEAN)`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `SELECT reporting_hourly_install_gateway_guard()`)
	require.ErrorContains(t, err, "partition migration")
	_, err = db.ExecContext(ctx, `DROP TABLE gw_buf_journal;
		INSERT INTO gw_job_status_1 VALUES (1,'migrated')`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `SELECT reporting_hourly_install_gateway_guard()`)
	require.ErrorContains(t, err, "partition migration")
	_, err = db.ExecContext(ctx, `DELETE FROM gw_job_status_1`)
	require.NoError(t, err)

	start := time.Now().UTC().Truncate(time.Hour).Add(-4*time.Hour).Unix() / 60
	hourlyTestEnrollment(t, db, "workspace-a", start, 3)
	r := hourlyTestReporter(t, "http://127.0.0.1", "local-test-token", "", "")
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	require.Equal(t, "seal", getHourlyTestSeal(t, db, "workspace-a", start+60).Kind)

	aborted, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = aborted.Rollback() }()
	_, err = aborted.ExecContext(ctx, `INSERT INTO gw_job_status_1 VALUES (2,'migrated')`)
	require.NoError(t, err)
	require.NoError(t, aborted.Rollback())
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_source WHERE partition_migration_detected`))

	// Older writers append a migrated status without calling the reporter.
	// Its committed witness stays authoritative after JobsDB drops those rows.
	_, err = db.ExecContext(ctx, `INSERT INTO gw_job_status_1 VALUES (3,'migrated');
		DELETE FROM gw_job_status_1`)
	require.NoError(t, err)
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_source WHERE partition_migration_detected`))
	require.NoError(t, r.hourly.sendNext(ctx, db))
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE attempt > 0`))

	// An independently detected late correction can still revise an
	// existing assertion to a gap. Ordinary metrics also keep moving.
	svc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/metrics" {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = io.WriteString(w, `{"revision":"region:a:2","reason":"backfill_pending"}`)
	}))
	t.Cleanup(svc.Close)
	r = hourlyTestReporter(t, svc.URL, "local-test-token", "", "")
	insertHourlyTestMetric(t, db, "workspace-a", start+14, 2, "source-a", "")
	flushTestHourlyMetrics(t, r, db)
	require.NoError(t, r.hourly.sendNext(ctx, db))
	gap := getHourlyTestSeal(t, db, "workspace-a", start)
	require.Equal(t, "gap", gap.Kind)
	require.Equal(t, "2", gap.SourceRevision)
	require.Equal(t, "backfill_pending", gap.Reason)
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reports`))
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE ack_revision IS NOT NULL`))
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE reason IS NULL AND attempt > 0`))
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE start_minute=$1`, start+120))

	_, err = db.ExecContext(ctx, `DELETE FROM reporting_hourly_enrollment`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `SELECT reporting_hourly_install_gateway_guard()`)
	require.ErrorContains(t, err, "partition migration")
}

func TestHourlyReportingDisablesEnrollmentWhenPartitionMigrationConfigured(t *testing.T) {
	db := hourlyTestDatabase(t)
	ctx := t.Context()
	_, err := db.ExecContext(ctx, `INSERT INTO reporting_hourly_source (emitter_id,region) VALUES ('emitter-a','us')`)
	require.NoError(t, err)
	conf := config.New()
	conf.Set(types.HourlyReportingEnabledKey, true)
	conf.Set("Reporting.hourlyCompleteness.emitterId", "emitter-a")
	conf.Set("Reporting.hourlyCompleteness.region", "us")
	conf.Set("Reporting.hourlyCompleteness.bearerToken", "local-test-token")
	conf.Set("REPORTING_URL", "http://127.0.0.1")
	conf.Set("PartitionMigration.enabled", true)
	emitter := configuredHourlyReporting(conf, logger.NOP)
	require.NotNil(t, emitter)
	enrolled, err := emitter.enrolled(ctx, db)
	require.NoError(t, err)
	require.False(t, enrolled)
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_source WHERE partition_migration_detected`))
	_, err = db.ExecContext(ctx, `SELECT reporting_hourly_install_gateway_guard()`)
	require.ErrorContains(t, err, "partition migration")
}

func TestHourlyReportingRenewsOnlyContinuousCoverage(t *testing.T) {
	db := hourlyTestDatabase(t)
	ctx := t.Context()
	past := time.Now().UTC().Truncate(time.Hour).Add(-3*time.Hour).Unix() / 60
	hourlyTestEnrollment(t, db, "workspace-a", past, 1)
	r := hourlyTestReporter(t, "http://127.0.0.1", "local-test-token", "", "")
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	require.Equal(t, hourlyCounts{"0", "0", "0"}, getHourlyTestSeal(t, db, "workspace-a", past).ByCategory)

	// A writer with no reporter successfully commits after the grant.
	_, err := db.ExecContext(ctx, `INSERT INTO gw_jobs_1 VALUES (1,'workspace-a');
		INSERT INTO gw_job_status_1 VALUES (1,'succeeded')`)
	require.NoError(t, err)
	require.Zero(t, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_windows WHERE reason IS NOT NULL`))
	future := past + 5*60
	_, err = db.ExecContext(ctx, `UPDATE reporting_hourly_enrollment SET end_minute=$1`, future)
	require.ErrorContains(t, err, "renewed before coverage ends")
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox`))

	_, err = db.ExecContext(ctx, `DELETE FROM reporting_hourly_enrollment`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO reporting_hourly_enrollment
		(workspace_id,start_minute,end_minute,next_minute,contributors,created_at)
		VALUES ('workspace-a',$1,$2,$1,ARRAY['region-a/instance-a'],to_timestamp($1::bigint*60))`, past+60, future)
	require.Error(t, err, "a backdated created_at must not make old coverage eligible")
	_, err = db.ExecContext(ctx, `INSERT INTO reporting_hourly_enrollment
		(workspace_id,start_minute,end_minute,next_minute,contributors)
		VALUES ('workspace-a',$1::bigint,$1::bigint+60,$1::bigint,ARRAY['region-a/instance-a'])`, future)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `UPDATE reporting_hourly_enrollment SET start_minute=$1`, past)
	require.ErrorContains(t, err, "scope is immutable")
	_, err = db.ExecContext(ctx, `UPDATE reporting_hourly_enrollment SET contributors=ARRAY['region-a/another-instance']`)
	require.ErrorContains(t, err, "scope is immutable")
	_, err = db.ExecContext(ctx, `UPDATE reporting_hourly_enrollment SET end_minute=end_minute+60`)
	require.NoError(t, err)
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_enrollment
		WHERE start_minute=$1::bigint AND next_minute=$1::bigint AND end_minute=$1::bigint+120`, future))
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	require.Equal(t, 1, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox`))
}

func TestHourlyReportingFencesGatewaySuccessAcrossFirstEnrollment(t *testing.T) {
	db := hourlyTestDatabase(t)
	ctx := t.Context()
	boundary := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	start := boundary.Unix() / 60
	_, err := db.ExecContext(ctx, `CREATE FUNCTION public.clock_timestamp() RETURNS timestamptz
		LANGUAGE sql VOLATILE AS $$ SELECT current_setting('reporting_test.clock')::timestamptz $$;
		INSERT INTO reporting_hourly_source (emitter_id, region) VALUES ('emitter-a', 'us');
		INSERT INTO gw_jobs_1 VALUES (1, 'workspace-a')`)
	require.NoError(t, err)
	setClock := func(txn *sql.Tx, now time.Time) {
		t.Helper()
		_, err := txn.ExecContext(ctx, `SET LOCAL search_path = public, pg_catalog`)
		require.NoError(t, err)
		_, err = txn.ExecContext(ctx, `SELECT set_config('reporting_test.clock', $1, true)`, now.Format(time.RFC3339Nano))
		require.NoError(t, err)
	}

	installer, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = installer.Rollback() })
	setClock(installer, boundary.Add(-time.Millisecond))
	var firstMinute int64
	require.NoError(t, installer.QueryRowContext(ctx, `SELECT reporting_hourly_install_gateway_guard()`).Scan(&firstMinute))
	require.Equal(t, start, firstMinute)
	require.NoError(t, installer.Commit())

	enrollment, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = enrollment.Rollback() })
	setClock(enrollment, boundary.Add(-time.Millisecond))
	_, err = enrollment.ExecContext(ctx, `INSERT INTO reporting_hourly_enrollment
		(workspace_id, start_minute, end_minute, next_minute, contributors)
		VALUES ('workspace-a', $1, $2, $1, ARRAY['region-a/instance-a'])`, start, start+60)
	require.NoError(t, err)

	writer, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Rollback() })
	setClock(writer, boundary.Add(time.Millisecond))
	var writerPID, enrollmentPID int
	require.NoError(t, writer.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&writerPID))
	require.NoError(t, enrollment.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&enrollmentPID))
	statusCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	_, err = writer.ExecContext(statusCtx, `INSERT INTO gw_job_status_1 VALUES (1, 'executing')`)
	cancel()
	require.NoError(t, err, "nonterminal statuses should not wait for enrollment")

	done := make(chan error, 1)
	go func() {
		_, err := writer.ExecContext(ctx, `INSERT INTO gw_job_status_1 VALUES (1, 'succeeded')`)
		done <- err
	}()
	require.Eventually(t, func() bool {
		var blocked bool
		err := db.QueryRowContext(ctx, `SELECT $1::int = ANY(pg_blocking_pids($2::int))`, enrollmentPID, writerPID).Scan(&blocked)
		return err == nil && blocked
	}, 5*time.Second, 10*time.Millisecond, "success must wait for the grant to become visible")
	require.NoError(t, enrollment.Commit())
	require.NoError(t, <-done)
	// The writer has no reporter, so committing the success records a gap.
	require.NoError(t, writer.Commit())
	r := hourlyTestReporter(t, "http://127.0.0.1", "local-test-token", "", "")
	require.NoError(t, r.hourly.prepare(ctx, db, true))
	window := getHourlyTestSeal(t, db, "workspace-a", start)
	require.Equal(t, "gap", window.Kind)
	require.Equal(t, "missing_batch", window.Reason)
}

func TestHourlyReportingReceiver(t *testing.T) {
	endpoint := os.Getenv("HOURLY_RECEIVER_URL")
	if endpoint == "" {
		t.Skip("set HOURLY_RECEIVER_URL to exercise a local receiving service")
	}
	db := hourlyTestDatabase(t)
	start, err := time.Parse(time.RFC3339, os.Getenv("HOURLY_RECEIVER_START"))
	require.NoError(t, err)
	require.Equal(t, start, start.UTC().Truncate(time.Hour))
	require.WithinRange(t, start.Add(2*time.Hour), time.Now().Add(-6*24*time.Hour), time.Now())
	first := start.Unix() / 60
	hourlyTestEnrollment(t, db, "workspace-a", first, 2)
	insertHourlyTestMetric(t, db, "workspace-a", first+14, 5, "source-a", "")
	r := hourlyTestReporter(t, endpoint, os.Getenv("HOURLY_RECEIVER_TOKEN"), os.Getenv("HOURLY_RECEIVER_BASIC_USER"), os.Getenv("HOURLY_RECEIVER_BASIC_PASSWORD"))
	flushTestHourlyMetrics(t, r, db)

	for range 2 {
		require.NoError(t, r.hourly.prepare(t.Context(), db, true))
		require.NoError(t, r.hourly.sendNext(t.Context(), db))
	}
	require.Equal(t, 2, countHourlyTestRows(t, db, `SELECT count(*) FROM reporting_hourly_outbox WHERE ack_revision IS NOT NULL`))
	outsideGrant, err := jsonrs.Marshal(hourlyWindow{
		Version: 1, Kind: "gap", EmitterID: "emitter-a", Region: "us", WorkspaceID: "outside-coverage",
		StartInclusive: reportMinute(first), EndExclusive: reportMinute(first + 60), SourceRevision: "1", Reason: "incident",
	})
	require.NoError(t, err)
	_, err = r.hourly.client.Send(t.Context(), outsideGrant, "incident")
	require.ErrorContains(t, err, "status 403")
}
