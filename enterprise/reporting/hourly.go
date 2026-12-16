package reporting

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"time"

	"github.com/lib/pq"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/enterprise/reporting/client"
	"github.com/rudderlabs/rudder-server/utils/types"
)

type hourlyReporting struct {
	emitterID string
	region    string
	client    *client.HourlyClient
}

func configuredHourlyReporting(conf *config.Config, log logger.Logger) *hourlyReporting {
	if !conf.GetBoolVar(false, types.HourlyReportingEnabledKey) {
		return nil
	}
	emitterID := conf.GetStringVar("", "Reporting.hourlyCompleteness.emitterId")
	region := conf.GetStringVar("", "Reporting.hourlyCompleteness.region")
	if emitterID == "" || region == "" {
		log.Errorn("hourly reporting requires a configured emitter ID and region")
		return nil
	}
	windowClient, err := client.NewHourlyClient(
		conf.GetStringVar("", "REPORTING_URL"),
		conf.GetStringVar("", "Reporting.hourlyCompleteness.bearerToken"),
		conf.GetDurationVar(60, time.Second, "Reporting.httpClient.timeout", "HttpClient.reporting.timeout"),
	)
	if err != nil {
		log.Errorn("configuring hourly reporting", obskit.Error(err))
		return nil
	}
	return &hourlyReporting{emitterID: emitterID, region: region, client: windowClient}
}

func (h *hourlyReporting) enrolled(ctx context.Context, db *sql.DB) (bool, error) {
	var enrolled bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT FROM reporting_hourly_source
		WHERE emitter_id = $1 AND region = $2 AND EXISTS (SELECT FROM reporting_hourly_enrollment)
	)`, h.emitterID, h.region).Scan(&enrolled)
	return enrolled, err
}

// runHourlySyncer returns false only after the database has definitively
// reported no matching enrollment. A transient query error cannot activate
// the legacy sender on an enrolled database.
func (r *DefaultReporter) runHourlySyncer(ctx context.Context, db *sql.DB) bool {
	for ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, r.dbQueryTimeout.Load())
		enrolled, err := r.hourly.enrolled(check, db)
		cancel()
		if err == nil {
			if enrolled {
				r.hourlyLoop(ctx, db)
			}
			return enrolled
		}

		r.logHourlyError("checking hourly reporting enrollment", err)
		select {
		case <-ctx.Done():
		case <-time.After(r.mainLoopSleepInterval.Load()):
		}
	}
	return true
}

func (r *DefaultReporter) hourlyLoop(ctx context.Context, db *sql.DB) {
	r.configSubscriber.Wait()

	aggregation := config.GetReloadableDurationVar(1, time.Minute, "Reporting.aggregationIntervalMinutes")
	for ctx.Err() == nil {
		cycle, cancel := context.WithTimeout(ctx, r.dbQueryTimeout.Load())
		oneMinute := aggregation.Load() == time.Minute
		if err := r.hourly.prepare(cycle, db, oneMinute); err != nil {
			r.logHourlyError("preparing hourly reporting", err)
		}
		if oneMinute {
			if err := r.hourly.sendNext(cycle, db); err != nil {
				r.logHourlyError("delivering hourly reporting window", err)
			}
		} else {
			r.log.Errorn("hourly reporting requires one-minute aggregation")
		}
		if err := r.deliverHourlyMetrics(cycle, db); err != nil {
			r.logHourlyError("delivering reporting batch", err)
		}
		cancel()

		timer := time.NewTimer(r.mainLoopSleepInterval.Load())
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (r *DefaultReporter) logHourlyError(message string, err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		r.log.Errorn(message, obskit.Error(err))
	}
}

// prepare takes a database-wide fence against every reports COPY/INSERT/UPDATE/
// DELETE, across all writers. Once acquired, the clock and row snapshots are
// fresh. The fence is released before any HTTP call.
func (h *hourlyReporting) prepare(ctx context.Context, db *sql.DB, stageWindows bool) error {
	txn, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = txn.Rollback() }()
	if _, err := txn.ExecContext(ctx, `SET LOCAL lock_timeout = '250ms';
		LOCK TABLE reports IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return fmt.Errorf("fencing reporting rows: %w", err)
	}

	var currentMinute int64
	err = txn.QueryRowContext(ctx, `UPDATE reporting_hourly_source
		SET closed_before = greatest(closed_before, floor(extract(epoch FROM clock_timestamp()) / 60)::bigint)
		WHERE emitter_id = $1 AND region = $2
		RETURNING closed_before`, h.emitterID, h.region).Scan(&currentMinute)
	if err != nil {
		return fmt.Errorf("advancing the reporting fence: %w", err)
	}

	if stageWindows {
		if err := h.stageWindow(ctx, txn, currentMinute); err != nil {
			return fmt.Errorf("staging hourly reporting window: %w", err)
		}
	}
	if _, err := txn.ExecContext(ctx, `WITH next AS (
		INSERT INTO reporting_hourly_delivery (minute)
		SELECT reported_at FROM reports
		WHERE reported_at < $1 AND NOT EXISTS (SELECT FROM reporting_hourly_delivery)
		ORDER BY reported_at LIMIT 1
		ON CONFLICT (singleton) DO NOTHING
		RETURNING minute
	)
	INSERT INTO reporting_hourly_delivery_rows (report_id)
	SELECT r.id FROM reports r JOIN next n ON n.minute = r.reported_at`, currentMinute); err != nil {
		return fmt.Errorf("freezing ordinary reporting batch: %w", err)
	}
	return txn.Commit()
}

// deliverHourlyMetrics serializes delivery of the frozen row set across sender
// processes. Writers append independently. A lost acknowledgment leaves both
// the row set and its aggregation minute available for an identical retry.
func (r *DefaultReporter) deliverHourlyMetrics(ctx context.Context, db *sql.DB) error {
	txn, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = txn.Rollback() }()

	var minute int64
	err = txn.QueryRowContext(ctx, `SELECT minute FROM reporting_hourly_delivery FOR UPDATE SKIP LOCKED`).Scan(&minute)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	rows, err := txn.QueryContext(ctx, reportBucketQuery(true), minute, minute+1)
	if err != nil {
		return err
	}
	reports, err := scanReports(rows)
	_ = rows.Close()
	if err != nil {
		return err
	}
	if len(reports) > 0 {
		if err := r.sendMetrics(ctx, r.aggregateReports(reports, true), false); err != nil {
			return err
		}
	}
	if _, err := txn.ExecContext(ctx, `SET LOCAL rudder.reporting_hourly_ack = 'on';
		DELETE FROM reports r USING reporting_hourly_delivery_rows d WHERE r.id = d.report_id;
		DELETE FROM reporting_hourly_delivery_rows;
		DELETE FROM reporting_hourly_delivery`); err != nil {
		return fmt.Errorf("acknowledging ordinary reporting batch: %w", err)
	}
	return txn.Commit()
}

const hourlyTimeLayout = "2006-01-02T15:04:05.000Z"

type hourlyCounts struct {
	EventStream string `json:"eventStream"`
	ReverseETL  string `json:"reverseEtl"`
	ETL         string `json:"etl"`
}

type hourlyPoint struct {
	ReportedAt string       `json:"reportedAt"`
	ByCategory hourlyCounts `json:"byCategory"`
}

type hourlyWindow struct {
	Version        int    `json:"version"`
	Kind           string `json:"kind"`
	EmitterID      string `json:"emitterId"`
	Region         string `json:"region"`
	WorkspaceID    string `json:"workspaceId"`
	StartInclusive string `json:"startInclusive"`
	EndExclusive   string `json:"endExclusive"`
	SourceRevision string `json:"sourceRevision"`
	Reason         string `json:"reason,omitempty"`
}

type hourlySeal struct {
	hourlyWindow
	IngestedThrough string        `json:"ingestedThrough"`
	ByCategory      hourlyCounts  `json:"byCategory"`
	Points          []hourlyPoint `json:"points"`
}

func reportMinute(minute int64) string {
	return time.Unix(minute*60, 0).UTC().Format(hourlyTimeLayout)
}

func (h *hourlyReporting) stageWindow(ctx context.Context, txn *sql.Tx, currentMinute int64) error {
	var workspaceID, reason string
	var startMinute, revision int64
	err := txn.QueryRowContext(ctx, `SELECT e.workspace_id, c.start_minute, coalesce(w.reason, ''), coalesce(w.revision, 0)
		FROM reporting_hourly_enrollment e
		CROSS JOIN LATERAL (
			SELECT e.next_minute AS start_minute WHERE e.next_minute < e.end_minute
			UNION ALL
			SELECT start_minute FROM reporting_hourly_windows
			WHERE workspace_id = e.workspace_id AND start_minute >= e.start_minute AND start_minute < e.end_minute
			  AND revision > 0 AND reason IS DISTINCT FROM last_reason
		) c
		LEFT JOIN reporting_hourly_windows w ON w.workspace_id = e.workspace_id AND w.start_minute = c.start_minute
		WHERE c.start_minute + 60 <= $1 AND (
			w.reason IS NOT NULL OR NOT EXISTS (
				SELECT FROM reports r WHERE r.reported_at >= c.start_minute AND r.reported_at < c.start_minute + 60
				AND (r.workspace_id = e.workspace_id OR (r.workspace_id = '' AND r.pu = 'gateway' AND r.initial_state AND r.status = 'succeeded'))
			)
		)
		ORDER BY (w.reason IS NOT NULL) DESC, c.start_minute, e.workspace_id
		LIMIT 1`, currentMinute).Scan(&workspaceID, &startMinute, &reason, &revision)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	revision++
	window := hourlyWindow{
		Version: 1, Kind: "gap", EmitterID: h.emitterID, Region: h.region, WorkspaceID: workspaceID,
		StartInclusive: reportMinute(startMinute), EndExclusive: reportMinute(startMinute + 60),
		SourceRevision: strconv.FormatInt(revision, 10), Reason: reason,
	}
	var payload []byte
	if reason != "" {
		payload, err = jsonrs.Marshal(window)
	} else {
		window.Kind = "seal"
		payload, err = hourlySealPayload(ctx, txn, window, startMinute)
	}
	if err != nil {
		return err
	}
	_, err = txn.ExecContext(ctx, `WITH saved AS (
		INSERT INTO reporting_hourly_windows (workspace_id, start_minute, revision, last_reason)
		VALUES ($1, $2, $3, nullif($4, ''))
		ON CONFLICT (workspace_id, start_minute) DO UPDATE
		SET revision = excluded.revision, last_reason = excluded.last_reason
		RETURNING workspace_id, start_minute, revision
	), queued AS (
		INSERT INTO reporting_hourly_outbox (workspace_id, start_minute, revision, reason, payload)
		SELECT workspace_id, start_minute, revision, nullif($4, ''), $5 FROM saved
	)
	UPDATE reporting_hourly_enrollment SET next_minute = next_minute + 60
	WHERE workspace_id = $1 AND next_minute = $2`, workspaceID, startMinute, revision, reason, payload)
	return err
}

func hourlySealPayload(ctx context.Context, txn *sql.Tx, window hourlyWindow, startMinute int64) ([]byte, error) {
	seal := hourlySeal{hourlyWindow: window, IngestedThrough: window.EndExclusive, Points: []hourlyPoint{}}
	rows, err := txn.QueryContext(ctx, `SELECT minute, event_stream::text, reverse_etl::text, etl::text
		FROM reporting_hourly_points
		WHERE workspace_id = $1 AND minute >= $2 AND minute < $2 + 60
		ORDER BY minute`, window.WorkspaceID, startMinute)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var eventStream, reverseETL, etl big.Int
	for rows.Next() {
		var minute int64
		var point hourlyPoint
		if err := rows.Scan(&minute, &point.ByCategory.EventStream, &point.ByCategory.ReverseETL, &point.ByCategory.ETL); err != nil {
			return nil, err
		}
		if err := addHourlyCount(&eventStream, point.ByCategory.EventStream); err != nil {
			return nil, err
		}
		if err := addHourlyCount(&reverseETL, point.ByCategory.ReverseETL); err != nil {
			return nil, err
		}
		if err := addHourlyCount(&etl, point.ByCategory.ETL); err != nil {
			return nil, err
		}
		point.ReportedAt = reportMinute(minute)
		seal.Points = append(seal.Points, point)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	seal.ByCategory = hourlyCounts{EventStream: eventStream.String(), ReverseETL: reverseETL.String(), ETL: etl.String()}
	return jsonrs.Marshal(seal)
}

func addHourlyCount(total *big.Int, count string) error {
	var parsed big.Int
	if _, ok := parsed.SetString(count, 10); !ok || parsed.Sign() < 0 {
		return errors.New("invalid hourly reporting count")
	}
	total.Add(total, &parsed)
	if len(total.String()) > 38 {
		return errors.New("hourly reporting count exceeds wire limit")
	}
	return nil
}

func (h *hourlyReporting) sendNext(ctx context.Context, db *sql.DB) error {
	txn, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = txn.Rollback() }()
	var workspaceID, reason string
	var startMinute, revision int64
	var payload []byte
	err = txn.QueryRowContext(ctx, `SELECT o.workspace_id, o.start_minute, o.revision, coalesce(o.reason, ''), o.payload
		FROM reporting_hourly_outbox o
		JOIN reporting_hourly_windows w USING (workspace_id, start_minute, revision)
		JOIN reporting_hourly_enrollment e USING (workspace_id)
		JOIN reporting_hourly_source s ON s.emitter_id = $1 AND s.region = $2
		WHERE o.ack_revision IS NULL AND o.retry_at <= clock_timestamp()
		  AND o.start_minute >= e.start_minute AND o.start_minute < e.end_minute
		  AND w.reason IS NOT DISTINCT FROM w.last_reason
		ORDER BY (o.reason IS NOT NULL) DESC, o.retry_at, o.start_minute, o.workspace_id
		LIMIT 1 FOR UPDATE OF o SKIP LOCKED`, h.emitterID, h.region).Scan(&workspaceID, &startMinute, &revision, &reason, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}

	ack, sendErr := h.client.Send(ctx, payload, reason)
	var retryMessage any
	if sendErr != nil {
		retryMessage = sendErr.Error()
	}
	_, err = txn.ExecContext(ctx, `UPDATE reporting_hourly_outbox
		SET ack_revision = nullif($4, ''), last_error = $5, retry_at = clock_timestamp() + interval '30 seconds'
		WHERE workspace_id = $1 AND start_minute = $2 AND revision = $3`, workspaceID, startMinute, revision, ack, retryMessage)
	if err != nil {
		return errors.Join(sendErr, err)
	}
	return errors.Join(sendErr, txn.Commit())
}

// reportWriteMinute uses the database clock after taking the writer lock.
// A new write starting after a fence cannot accidentally target the minute
// just closed because it waited for a database connection or uses a pod clock.
func reportWriteMinute(ctx context.Context, txn *sql.Tx) (int64, error) {
	if _, err := txn.ExecContext(ctx, `LOCK TABLE reports IN ROW EXCLUSIVE MODE`); err != nil {
		return 0, fmt.Errorf("locking reporting writer: %w", err)
	}
	var minute int64
	if err := txn.QueryRowContext(ctx, `SELECT floor(extract(epoch FROM clock_timestamp()) / 60)::bigint`).Scan(&minute); err != nil {
		return 0, fmt.Errorf("reading reporting database clock: %w", err)
	}
	return minute, nil
}

func markHourlyInputGaps(ctx context.Context, txn *sql.Tx, minute int64, metrics []*types.PUReportedMetric) error {
	var workspaces []string
	for _, metric := range metrics {
		if metric.ReportingInputMissing {
			workspaces = append(workspaces, metric.ReportingWorkspaceID)
		}
	}
	if len(workspaces) == 0 {
		return nil
	}
	_, err := txn.ExecContext(ctx, `INSERT INTO reporting_hourly_windows (workspace_id, start_minute, reason)
		SELECT workspace_id, $1::bigint - $1::bigint % 60, 'incident'
		FROM reporting_hourly_enrollment
		WHERE (workspace_id = ANY($2) OR '' = ANY($2))
		  AND $1 >= start_minute AND $1 < end_minute
		ORDER BY workspace_id
		ON CONFLICT (workspace_id, start_minute) DO UPDATE SET reason = excluded.reason`, minute, pq.Array(workspaces))
	if err != nil {
		return fmt.Errorf("recording missing reporting inputs: %w", err)
	}
	return nil
}
