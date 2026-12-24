package rsources

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/segmentio/ksuid"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"
)

const (
	defaultRetentionPeriodInHours             = 3 * 24
	defaultSharedRetentionBufferPeriodInHours = 24
	sharedCleanupLockID                       = 100020002
)

// ErrOperationNotSupported sentinel error indicating an unsupported operation
var ErrOperationNotSupported = errors.New("rsources: operation not supported")

// ErrInvalidPaginationToken sentinel error indicating an invalid pagination token
var ErrInvalidPaginationToken = errors.New("rsources: invalid pagination token")

// In postgres, the replication slot name can contain lower-case letters, underscore characters, and numbers.
var replSlotDisallowedChars *regexp.Regexp = regexp.MustCompile(`[^a-z0-9_]`)

// maxIdentifierLength is the maximum length of a postgres identifier (NAMEDATALEN-1). Longer
// identifiers are silently truncated to this many bytes by the server.
const maxIdentifierLength = 63

// truncateIdentifier truncates an ASCII identifier to the length postgres would store it as.
func truncateIdentifier(name string) string {
	if len(name) > maxIdentifierLength {
		return name[:maxIdentifierLength]
	}
	return name
}

type sourcesHandler struct {
	log                  logger.Logger
	config               JobServiceConfig
	localDB              *sql.DB
	sharedDB             *sql.DB
	cleanupTrigger       func() <-chan time.Time
	sharedCleanupTrigger func() <-chan time.Time
}

func (sh *sourcesHandler) GetStatus(ctx context.Context, jobRunId string, filter JobFilter) (JobStatus, error) {
	return sh.getStatusInternal(ctx, sh.readDB(), jobRunId, filter)
}

func (sh *sourcesHandler) getStatusInternal(ctx context.Context, db *sql.DB, jobRunId string, filter JobFilter) (JobStatus, error) {
	filters, filterParams := sqlFilters(jobRunId, filter)

	sqlStatement := fmt.Sprintf(
		`SELECT
			source_id,
			destination_id,
			task_run_id,
			sum(in_count),
			sum(out_count),
			sum(failed_count) FROM "rsources_stats" %s
			GROUP BY task_run_id, source_id, destination_id
			ORDER BY task_run_id, source_id, destination_id ASC`,
		filters)

	rows, err := db.QueryContext(ctx, sqlStatement, filterParams...)
	if err != nil {
		return JobStatus{}, err
	}
	defer rows.Close()

	statMap := make(map[JobTargetKey]Stats)
	for rows.Next() {
		var statKey JobTargetKey
		var stat Stats
		err := rows.Scan(
			&statKey.SourceID, &statKey.DestinationID, &statKey.TaskRunID,
			&stat.In, &stat.Out, &stat.Failed,
		)
		if err != nil {
			return JobStatus{}, err
		}
		statMap[statKey] = stat
	}
	if err := rows.Err(); err != nil {
		return JobStatus{}, err
	}
	if len(statMap) == 0 {
		return JobStatus{}, ErrStatusNotFound
	}

	return statusFromQueryResult(jobRunId, statMap), nil
}

// IncrementStats checks for stats table and upserts the stats
func (*sourcesHandler) IncrementStats(ctx context.Context, tx *sql.Tx, jobRunId string, key JobTargetKey, stats Stats) error {
	sqlStatement := `insert into "rsources_stats" (
		job_run_id,
		task_run_id,
		source_id,
		destination_id,
		in_count,
		out_count,
		failed_count
	) values ($1, $2, $3, $4, $5, $6, $7)
	on conflict(db_name, job_run_id, task_run_id, source_id, destination_id)
	do update set
	in_count = "rsources_stats".in_count + excluded.in_count,
	out_count = "rsources_stats".out_count + excluded.out_count,
	failed_count = "rsources_stats".failed_count + excluded.failed_count,
	ts = NOW()`

	_, err := tx.ExecContext(
		ctx,
		sqlStatement,
		jobRunId, key.TaskRunID, key.SourceID, key.DestinationID,
		stats.In, stats.Out, stats.Failed)
	if err != nil {
		return fmt.Errorf("inserting into rsources_stats: %w", err)
	}
	return nil
}

func (sh *sourcesHandler) AddFailedRecords(ctx context.Context, tx *sql.Tx, jobRunId string, key JobTargetKey, records []FailedRecord) error {
	if sh.config.SkipFailedRecordsCollection {
		return nil
	}
	row := tx.QueryRow(`INSERT INTO rsources_failed_keys_v2 (id, job_run_id, task_run_id, source_id, destination_id)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (job_run_id, task_run_id, source_id, destination_id, db_name) DO UPDATE SET ts = NOW()
		RETURNING id`, ksuid.New().String(), jobRunId, key.TaskRunID, key.SourceID, key.DestinationID)
	var id string
	if err := row.Scan(&id); err != nil {
		return fmt.Errorf("scanning rsources_failed_keys_v2 id: %w", err)
	}

	batchSize := max(1, sh.config.FailedRecordsInsertBatchSize.Load())

	for start := 0; start < len(records); start += batchSize {
		end := min(start+batchSize, len(records))
		batch := records[start:end]

		ids := make([]string, 0, len(batch))
		seenRecordIDs := make(map[string]struct{}, len(batch))
		recordIDs := make([]string, 0, len(batch))
		codes := make([]int64, 0, len(batch))
		errorResponses := make([]string, 0, len(batch))
		for _, rec := range batch {
			if _, exists := seenRecordIDs[string(rec.Record)]; exists {
				continue
			}
			seenRecordIDs[string(rec.Record)] = struct{}{}
			ids = append(ids, id)
			recordIDs = append(recordIDs, string(rec.Record))
			codes = append(codes, int64(rec.Code))
			errorResponses = append(errorResponses, rec.Error)
		}

		if _, err := tx.ExecContext(ctx,
			`INSERT INTO rsources_failed_keys_v2_records (id, record_id, code, error_response)
			SELECT * FROM unnest($1::varchar(27)[], $2::text[], $3::numeric(4)[], $4::text[])
			ON CONFLICT (id, record_id) DO UPDATE SET ts = NOW()`,
			pq.Array(ids), pq.Array(recordIDs), pq.Array(codes), pq.Array(errorResponses),
		); err != nil {
			return fmt.Errorf("inserting into rsources_failed_keys_v2_records: %w", err)
		}
	}
	return nil
}

func (sh *sourcesHandler) GetFailedRecords(ctx context.Context, jobRunId string, filter JobFilter, paging PagingInfo) (JobFailedRecordsV2, error) {
	if sh.config.SkipFailedRecordsCollection {
		return JobFailedRecordsV2{ID: jobRunId}, ErrOperationNotSupported
	}
	var nextPageToken NextPageToken
	var err error
	if paging.Size > 0 {
		if nextPageToken, err = NextPageTokenFromString(paging.NextPageToken); err != nil {
			return JobFailedRecordsV2{ID: jobRunId}, ErrInvalidPaginationToken
		}
	}

	// first find the list of ids (postgres query planner uses an inefficient plan if there is one id with millions of records and a few ids with a few records)
	ids, err := func() ([]string, error) {
		var ids []string
		filters, params := sqlFilters(jobRunId, filter)
		rows, err := sh.readDB().QueryContext(ctx, `SELECT id FROM "rsources_failed_keys_v2" `+filters, params...)
		if err != nil {
			return nil, err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return nil, err
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return ids, nil
	}()
	if err != nil {
		return JobFailedRecordsV2{ID: jobRunId}, fmt.Errorf("failed to get failed record ids: %w", err)
	}

	const selectFrom = `SELECT
			k.task_run_id,
			k.source_id,
			k.destination_id,
			r.id,
			r.record_id,
			r.code,
			r.error_response
		FROM "rsources_failed_keys_v2_records" r
		JOIN "rsources_failed_keys_v2" k ON r.id = k.id`
	var sqlStatement string
	var params []any
	var limit string
	if paging.Size > 0 {
		// Everything strictly after the cursor in (id, record_id) order, split in two:
		// the rest of the cursor's id and all later ids. A single row-value comparison with
		// r.id = ANY(...) makes the index scan start at the beginning of the cursor's id,
		// so each page would read every record before the cursor.
		// $2 = ANY($1) keeps a page token from reading records outside the job run.
		var laterIDs []string
		for _, id := range ids {
			if id > nextPageToken.ID { // bytewise, matching the COLLATE "C" of id
				laterIDs = append(laterIDs, id)
			}
		}
		limit = fmt.Sprintf(`LIMIT %d`, paging.Size)
		sqlStatement = fmt.Sprintf(
			`(%[1]s
			WHERE r.id = $2 AND $2 = ANY($1) AND r.record_id > $3
			ORDER BY r.record_id %[2]s)
			UNION ALL
			(%[1]s
			WHERE r.id = ANY($4)
			ORDER BY r.id, r.record_id %[2]s)
			ORDER BY 4, 5 %[2]s`,
			selectFrom, limit)
		params = []any{pq.Array(ids), nextPageToken.ID, nextPageToken.RecordID, pq.Array(laterIDs)}
	} else {
		sqlStatement = selectFrom + ` WHERE r.id = ANY($1) ORDER BY r.id, r.record_id ASC`
		params = []any{pq.Array(ids)}
	}

	failedRecordsMap := map[JobTargetKey][]FailedRecord{}
	rows, err := sh.readDB().QueryContext(ctx, sqlStatement, params...)
	if err != nil {
		return JobFailedRecordsV2{ID: jobRunId}, err
	}
	defer func() { _ = rows.Close() }()
	var queryResultSize int
	for rows.Next() {
		var key JobTargetKey
		var code int
		var errorResponse string
		err := rows.Scan(
			&key.TaskRunID,
			&key.SourceID,
			&key.DestinationID,
			&nextPageToken.ID,
			&nextPageToken.RecordID,
			&code,
			&errorResponse,
		)
		if err != nil {
			return JobFailedRecordsV2{ID: jobRunId}, err
		}
		failedRecordsMap[key] = append(failedRecordsMap[key], FailedRecord{
			Record: json.RawMessage(nextPageToken.RecordID),
			Code:   code,
			Error:  errorResponse,
		})
		queryResultSize++
	}
	if err := rows.Err(); err != nil {
		return JobFailedRecordsV2{ID: jobRunId}, err
	}

	res := failedRecordsFromQueryResult(jobRunId, failedRecordsMap)
	if limit != "" && queryResultSize == paging.Size {
		res.Paging = &PagingInfo{
			Size:          paging.Size,
			NextPageToken: nextPageToken.String(),
		}
	}
	return JobFailedRecordsV2(res), nil
}

func (sh *sourcesHandler) DeleteFailedRecords(ctx context.Context, jobRunId string, filter JobFilter) error {
	filters, filterParams := sqlFilters(jobRunId, filter)
	tx, err := sh.localDB.Begin()
	if err != nil {
		return err
	}

	if _, err = tx.ExecContext(ctx, fmt.Sprintf(`delete from "rsources_failed_keys_v2_records" where id in (select id from "rsources_failed_keys_v2" %s) `, filters), filterParams...); err != nil {
		_ = tx.Rollback()
		return err
	}

	if _, err = tx.ExecContext(ctx, fmt.Sprintf(`delete from "rsources_failed_keys_v2" %s`, filters), filterParams...); err != nil {
		_ = tx.Rollback()
		return err
	}

	return tx.Commit()
}

func (sh *sourcesHandler) DeleteJobStatus(ctx context.Context, jobRunId string, filter JobFilter) error {
	jobStatus, err := sh.getStatusInternal(ctx, sh.localDB, jobRunId, filter)
	if err != nil {
		return err
	}
	for _, target := range jobStatus.TasksStatus {
		for _, source := range target.SourcesStatus {
			if !source.Completed {
				return ErrSourceNotCompleted
			}
		}
	}
	filters, filterParams := sqlFilters(jobRunId, filter)
	sqlStatement := fmt.Sprintf(`delete from "rsources_stats" %s`, filters)
	if _, err := sh.localDB.ExecContext(ctx, sqlStatement, filterParams...); err != nil {
		return err
	}
	return nil
}

func (sh *sourcesHandler) CleanupLoop(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := sh.doCleanupTables(ctx); err != nil {
			return err
		}
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-sh.cleanupTrigger():
				if err := sh.doCleanupTables(ctx); err != nil {
					sh.log.Errorn("Failed to cleanup rsources tables", obskit.Error(err))
					return err
				}
			}
		}
	})
	if sh.sharedDB != nil {
		g.Go(func() error {
			if err := sh.doCleanupSharedTables(ctx); err != nil {
				sh.log.Errorn("Failed to cleanup shared rsources tables", obskit.Error(err))
			}
			for {
				select {
				case <-ctx.Done():
					return nil
				case <-sh.sharedCleanupTrigger():
					if err := sh.doCleanupSharedTables(ctx); err != nil {
						sh.log.Errorn("Failed to cleanup shared rsources tables", obskit.Error(err))
					}
				}
			}
		})
	}
	return g.Wait()
}

func (sh *sourcesHandler) doCleanupTables(ctx context.Context) error {
	sh.log.Infon("Cleaning up rsources tables")
	tx, err := sh.localDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	before := time.Now().Add(-config.GetDurationVar(defaultRetentionPeriodInHours, time.Hour, "Rsources.retention"))
	if err := cleanupTablesBefore(ctx, tx, before); err != nil {
		_ = tx.Rollback()
		return err
	}
	if commitErr := tx.Commit(); commitErr != nil {
		return commitErr
	}
	sh.log.Infon("Finished cleaning up rsources tables")
	return nil
}

// doCleanupSharedTables garbage collects rows orphaned in the shared db by nodes that left the cluster; gated by an advisory lock so only one node runs at a time.
func (sh *sourcesHandler) doCleanupSharedTables(ctx context.Context) error {
	if sh.sharedDB == nil {
		return nil
	}
	tx, err := sh.sharedDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var acquired bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock($1)`, sharedCleanupLockID).Scan(&acquired); err != nil {
		return fmt.Errorf("acquiring shared cleanup advisory lock: %w", err)
	}
	if !acquired {
		sh.log.Infon("Skipping shared rsources tables cleanup, another node holds the lock")
		return nil
	}

	sh.log.Infon("Cleaning up shared rsources tables")
	retention := config.GetDurationVar(defaultRetentionPeriodInHours, time.Hour, "Rsources.retention") +
		config.GetDurationVar(defaultSharedRetentionBufferPeriodInHours, time.Hour, "Rsources.shared.retentionBuffer")
	before := time.Now().Add(-retention)
	if err := cleanupTablesBefore(ctx, tx, before); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	sh.log.Infon("Finished cleaning up shared rsources tables")
	return nil
}

func cleanupTablesBefore(ctx context.Context, tx *sql.Tx, before time.Time) error {
	if _, err := tx.ExecContext(ctx, `delete from "rsources_stats" where job_run_id in (
		select lastUpdateToJobRunId.job_run_id from
			(select job_run_id, max(ts) as mts from "rsources_stats" group by job_run_id) lastUpdateToJobRunId
		where lastUpdateToJobRunId.mts <= $1
	)`, before); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `WITH to_delete AS (
		SELECT id FROM "rsources_failed_keys_v2" WHERE job_run_id IN (
			SELECT lastUpdateToJobRunId.job_run_id FROM (
				SELECT k.job_run_id, max(r.ts) as mts from "rsources_failed_keys_v2" k
				JOIN "rsources_failed_keys_v2_records" r on r.id = k.id
				GROUP BY k.job_run_id
			) lastUpdateToJobRunId WHERE lastUpdateToJobRunId.mts <= $1
		)
	),
	deleted AS (
		DELETE FROM "rsources_failed_keys_v2" WHERE id IN (SELECT id FROM to_delete) RETURNING id
	)
	DELETE FROM "rsources_failed_keys_v2_records" WHERE id IN (SELECT id FROM to_delete) RETURNING id`, before); err != nil {
		return err
	}
	return nil
}

func (sh *sourcesHandler) readDB() *sql.DB {
	if sh.sharedDB != nil {
		return sh.sharedDB
	}
	return sh.localDB
}

func (sh *sourcesHandler) init(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, config.GetDurationVar(60, time.Second, "Rsources.setupTimeout"))
	defer cancel()
	if sh.cleanupTrigger == nil {
		sh.cleanupTrigger = func() <-chan time.Time {
			return time.After(config.GetDurationVar(1, time.Hour, "Rsources.stats.cleanup.interval"))
		}
	}
	if sh.sharedCleanupTrigger == nil {
		sh.sharedCleanupTrigger = func() <-chan time.Time {
			return time.After(config.GetDurationVar(1, time.Hour, "Rsources.shared.cleanup.interval"))
		}
	}

	const lockID = 100020001

	// The shared tables are upgraded before the local ones. Logical replication
	// streams local -> shared, so a column added locally first would have nowhere to
	// land and replication would stay broken for as long as the two schemas disagree.
	if sh.config.ShouldSetupSharedDB && sh.sharedDB != nil {
		if err := withAdvisoryLock(ctx, sh.sharedDB, lockID, func(_ *sql.Tx) error {
			sh.log.Debugn("setting up rsources tables for shared db", logger.NewStringField("sharedConn", sh.config.SharedConn))
			if err := setupTables(ctx, sh.sharedDB, "shared", sh.log); err != nil {
				return err
			}
			sh.log.Debugn("rsources tables for shared db setup successfully", logger.NewStringField("sharedConn", sh.config.SharedConn))
			return nil
		}); err != nil {
			return err
		}
	}

	if err := withAdvisoryLock(ctx, sh.localDB, lockID, func(tx *sql.Tx) error {
		sh.log.Debugn("setting up rsources tables", logger.NewStringField("hostname", sh.config.LocalHostname))
		// db_name is part of the unique keys in the shared db, which can hold rows that a node with the same hostname
		// replicated from another disk. The random suffix keeps the keys of each disk apart.
		// Only table creation uses it: existing tables keep the db_name they were created with.
		dbName := sh.config.LocalHostname + "/" + uuid.NewString()[:8]
		if err := setupTables(ctx, sh.localDB, dbName, sh.log); err != nil {
			return err
		}
		sh.log.Debugn("rsources tables setup successfully", logger.NewStringField("hostname", sh.config.LocalHostname))
		return nil
	}); err != nil {
		return err
	}

	// Replication is set up last: the publication it creates is on the local tables,
	// so it cannot run before those exist.
	if sh.config.ShouldSetupSharedDB && sh.sharedDB != nil {
		if err := withAdvisoryLock(ctx, sh.sharedDB, lockID, func(_ *sql.Tx) error {
			sh.log.Debugn("setting up rsources logical replication", logger.NewStringField("hostname", sh.config.LocalHostname))
			if err := sh.setupLogicalReplication(ctx); err != nil {
				return fmt.Errorf("logical replication in %q: %w", sh.config.LocalHostname, err)
			}
			sh.log.Debugn("rsources logical replication setup successfully", logger.NewStringField("hostname", sh.config.LocalHostname))
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func setupTables(ctx context.Context, db *sql.DB, defaultDbName string, log logger.Logger) error {
	if err := setupFailedKeysTable(ctx, db, defaultDbName, log); err != nil {
		return fmt.Errorf("failed to setup %s rsources failed keys table: %w", defaultDbName, err)
	}
	if err := setupStatsTable(ctx, db, defaultDbName, log); err != nil {
		return fmt.Errorf("failed to setup %s rsources stats table: %w", defaultDbName, err)
	}
	return nil
}

func setupFailedKeysTable(ctx context.Context, db *sql.DB, defaultDbName string, log logger.Logger) error {
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`create table "rsources_failed_keys_v2" (
		id VARCHAR(27) COLLATE "C",
		db_name text not null default '%s',
		job_run_id text not null,
		task_run_id text not null,
		source_id text not null,
		destination_id text not null,
		primary key (id),
		unique (job_run_id, task_run_id, source_id, destination_id, db_name)
	)`, defaultDbName)); err != nil {
		if pqError, ok := err.(*pq.Error); ok && pqError.Code == "42P07" {
			log.Debugn("table rsources_failed_keys_v2 already exists")
		} else {
			return err
		}
	}

	if _, err := db.ExecContext(ctx, `create table "rsources_failed_keys_v2_records" (
		id VARCHAR(27) COLLATE "C",
		record_id text not null,
    	ts timestamp not null default NOW(),
		primary key (id, record_id)
	)`); err != nil {
		if pqError, ok := err.(*pq.Error); ok && pqError.Code == "42P07" {
			log.Debugn("table rsources_failed_keys_v2_records already exists")
		} else {
			return err
		}
	}
	if err := addColumnIfMissing(ctx, db, "rsources_failed_keys_v2_records", "code", "numeric(4) not null default 0"); err != nil {
		return err
	}
	if err := addColumnIfMissing(ctx, db, "rsources_failed_keys_v2_records", "error_response", "text not null default ''"); err != nil {
		return err
	}
	if err := addColumnIfMissing(ctx, db, "rsources_failed_keys_v2", "ts", "timestamp not null default now()"); err != nil {
		return err
	}

	return nil
}

// addColumnIfMissing runs the ALTER TABLE only when the column is not in the catalog yet.
// "add column if not exists" alone is not enough: it takes an ACCESS EXCLUSIVE lock even when the
// column exists, so on every startup it waits behind any long-running query on the table and,
// while waiting, blocks every query that comes after it.
func addColumnIfMissing(ctx context.Context, db *sql.DB, table, column, definition string) error {
	var exists bool
	if err := db.QueryRowContext(ctx, `select exists (
		select 1 from information_schema.columns
		where table_schema = current_schema() and table_name = $1 and column_name = $2
	)`, table, column).Scan(&exists); err != nil {
		return fmt.Errorf("checking if column %s.%s exists: %w", table, column, err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`alter table %s add column if not exists %s %s`, pq.QuoteIdentifier(table), pq.QuoteIdentifier(column), definition)); err != nil {
		return fmt.Errorf("adding column %s.%s: %w", table, column, err)
	}
	return nil
}

func setupStatsTable(ctx context.Context, db *sql.DB, defaultDbName string, log logger.Logger) error {
	sqlStatement := fmt.Sprintf(`create table "rsources_stats" (
		db_name text not null default '%s',
		job_run_id text not null,
		task_run_id text not null,
		source_id text not null,
		destination_id text not null,
		in_count integer not null default 0,
		out_count integer not null default 0,
		failed_count integer not null default 0,
		ts timestamp not null default NOW(),
		primary key (db_name, job_run_id, task_run_id, source_id, destination_id)
	)`, defaultDbName)
	_, err := db.ExecContext(ctx, sqlStatement)
	if err != nil {
		if pqError, ok := err.(*pq.Error); ok && pqError.Code == "42P07" {
			log.Debugn("table rsources_stats already exists in db")
		} else {
			return err
		}
	}
	// "create index if not exists" takes a SHARE lock on the table before it checks the name, so it
	// waits behind any open write transaction on rsources_stats even when the index exists.
	var indexExists bool
	if err := db.QueryRowContext(ctx, `select to_regclass('rsources_stats_job_run_id_idx') is not null`).Scan(&indexExists); err != nil {
		return fmt.Errorf("checking if index rsources_stats_job_run_id_idx exists: %w", err)
	}
	if indexExists {
		return nil
	}
	if _, err := db.ExecContext(ctx, `create index if not exists rsources_stats_job_run_id_idx on "rsources_stats" (job_run_id)`); err != nil {
		return err
	}
	return nil
}

func (sh *sourcesHandler) setupLogicalReplication(ctx context.Context) error {
	if _, err := sh.localDB.ExecContext(ctx, `CREATE PUBLICATION "rsources_stats_pub" FOR TABLE rsources_stats`); err != nil {
		if pq.As(err, pqerror.DuplicateObject) == nil {
			return fmt.Errorf("failed to create publication on local database: %w", err)
		}
	}

	if _, err := sh.localDB.ExecContext(ctx, `ALTER PUBLICATION "rsources_stats_pub" ADD TABLE rsources_failed_keys_v2`); err != nil {
		if pq.As(err, pqerror.DuplicateObject) == nil {
			return fmt.Errorf("failed to alter publication on local database to add rsources_failed_keys_v2 table: %w", err)
		}
	}

	if _, err := sh.localDB.ExecContext(ctx, `ALTER PUBLICATION "rsources_stats_pub" ADD TABLE rsources_failed_keys_v2_records`); err != nil {
		if pq.As(err, pqerror.DuplicateObject) == nil {
			return fmt.Errorf("failed to alter publication on local database to add rsources_failed_keys_v2_records table: %w", err)
		}
	}

	normalizedHostname := replSlotDisallowedChars.ReplaceAllString(strings.ToLower(sh.config.LocalHostname), "_")
	// Postgres truncates identifiers to NAMEDATALEN-1 (63) bytes, so truncate the name ourselves
	// to match what is actually stored in the catalog. The name is ASCII-only after normalization,
	// so a byte slice is a safe truncation.
	subscriptionName := truncateIdentifier(fmt.Sprintf("%s_rsources_stats_sub", normalizedHostname))

	// Drop the subscription if its replication slot no longer exists on the publisher,
	// so that it can be recreated below along with a fresh slot.
	if err := sh.dropStaleSubscription(ctx, subscriptionName); err != nil {
		return err
	}

	// Create subscription for the above publication (ignore already exists error)
	subscriptionConn := sh.config.SubscriptionTargetConn
	if subscriptionConn == "" {
		subscriptionConn = sh.config.LocalConn
	}
	subscriptionQuery := fmt.Sprintf(`CREATE SUBSCRIPTION "%s" CONNECTION %s PUBLICATION "rsources_stats_pub"`, subscriptionName, pq.QuoteLiteral(subscriptionConn)) // skipcq: GO-R4002
	if _, err := sh.sharedDB.ExecContext(ctx, subscriptionQuery); err != nil {
		if pq.As(err, pqerror.DuplicateObject) == nil {
			return fmt.Errorf("failed to create subscription on shared database: %w", err)
		}
	}
	if _, err := sh.sharedDB.ExecContext(ctx, fmt.Sprintf(`ALTER SUBSCRIPTION "%s" REFRESH PUBLICATION`, subscriptionName)); err != nil {
		return fmt.Errorf("failed to refresh subscription on shared database: %w", err)
	}

	return nil
}

// dropStaleSubscription drops the named subscription from the shared (subscriber) database if
// its replication slot no longer exists on the local (publisher) database, allowing it to be
// recreated together with a fresh slot. A subscription is considered stale when it has no
// associated slot name, or the slot it references is absent on the publisher (e.g. the local
// database was recreated, or the slot was dropped or invalidated due to WAL retention limits).
//
// It is a no-op when the subscription does not exist or its slot is healthy.
func (sh *sourcesHandler) dropStaleSubscription(ctx context.Context, subscriptionName string) error {
	var slotName sql.NullString
	err := sh.sharedDB.QueryRowContext(ctx,
		`SELECT subslotname FROM pg_subscription WHERE subname = $1`, subscriptionName).Scan(&slotName)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil // no subscription yet, nothing to reconcile
	case err != nil:
		return fmt.Errorf("failed to look up subscription %q on shared database: %w", subscriptionName, err)
	}

	if slotName.Valid {
		var slotExists bool
		if err := sh.localDB.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`,
			slotName.String).Scan(&slotExists); err != nil {
			return fmt.Errorf("failed to check replication slot %q on local database: %w", slotName.String, err)
		}
		if slotExists {
			return nil // slot is healthy, nothing to do
		}
	}

	sh.log.Warnn("dropping stale rsources subscription with missing replication slot",
		logger.NewStringField("subscription", subscriptionName),
		logger.NewStringField("slot", slotName.String))
	// Detach the (missing) slot before dropping so that DROP SUBSCRIPTION doesn't attempt to
	// contact the publisher to drop it. The statements run in a single round trip; lib/pq uses
	// the simple query protocol since there are no bind parameters.
	if _, err := sh.sharedDB.ExecContext(ctx, fmt.Sprintf(`
		ALTER SUBSCRIPTION %[1]q DISABLE;
		ALTER SUBSCRIPTION %[1]q SET (slot_name = NONE);
		DROP SUBSCRIPTION %[1]q;`, subscriptionName)); err != nil {
		return fmt.Errorf("failed to drop stale subscription %q on shared database: %w", subscriptionName, err)
	}
	return nil
}

func sqlFilters(jobRunId string, filter JobFilter) (fragment string, params []any) {
	var filterParams []any
	filters := `WHERE job_run_id = $1`
	filterParams = append(filterParams, jobRunId)

	if len(filter.TaskRunID) > 0 {
		filters += fmt.Sprintf(` AND task_run_id  = ANY ($%d)`, len(filterParams)+1)
		filterParams = append(filterParams, pq.Array(filter.TaskRunID))
	}

	if len(filter.SourceID) > 0 {
		filters += fmt.Sprintf(` AND source_id = ANY ($%d)`, len(filterParams)+1)
		filterParams = append(filterParams, pq.Array(filter.SourceID))
	}
	return filters, filterParams
}

func (sh *sourcesHandler) Monitor(ctx context.Context, lagGauge, replicationSlotGauge Gauger) {
	if sh.sharedDB == nil {
		sh.log.Warnn("shared database is not configured, skipping logical replication monitoring")
		return
	}
	logicalReplicationTrigger := func() <-chan time.Time {
		return time.After(config.GetDurationVar(10, time.Second, "Rsources.stats.monitoringInterval"))
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-logicalReplicationTrigger():
			var lag sql.NullFloat64
			err := sh.localDB.QueryRowContext(
				ctx,
				`select EXTRACT(epoch from replay_lag)
					from pg_stat_replication;`).Scan(&lag)
			switch err {
			case nil:
				lagGauge.Gauge(lag.Float64)
			case sql.ErrNoRows:
				// Indicates that shared db is unavailable
				lagGauge.Gauge(-1.0)
			default:
				sh.log.Warnn("failed to get replication lag", obskit.Error(err))
			}

			var replicationSlotCount int64
			err = sh.localDB.QueryRowContext(
				ctx,
				`select count(*) from pg_replication_slots;`).
				Scan(&replicationSlotCount)
			if err != nil {
				sh.log.Warnn("failed to get replication slot count", obskit.Error(err))
			} else {
				replicationSlotGauge.Gauge(replicationSlotCount)
			}
		}
	}
}

func withAdvisoryLock(ctx context.Context, db *sql.DB, lockId int64, f func(tx *sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, lockId); err != nil {
		return fmt.Errorf("acquiring advisory lock: %w", err)
	}
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit()
}
