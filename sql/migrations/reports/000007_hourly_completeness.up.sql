-- This row names a logical reporting database. It and its enrollment intervals
-- are provisioned by an operator after the receiving service grants coverage.
CREATE TABLE IF NOT EXISTS reporting_hourly_source (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    emitter_id TEXT NOT NULL CHECK (length(emitter_id) BETWEEN 1 AND 128),
    region TEXT NOT NULL CHECK (length(region) BETWEEN 1 AND 128),
    closed_before BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS reporting_hourly_enrollment (
    workspace_id VARCHAR(64) PRIMARY KEY CHECK (workspace_id <> ''),
    start_minute BIGINT NOT NULL CHECK (start_minute > 0 AND start_minute % 60 = 0),
    end_minute BIGINT NOT NULL CHECK (end_minute > start_minute AND end_minute % 60 = 0),
    contributors TEXT[] NOT NULL CHECK (cardinality(contributors) > 0 AND array_position(contributors, NULL) IS NULL),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    next_minute BIGINT NOT NULL CHECK (next_minute BETWEEN start_minute AND end_minute AND next_minute % 60 = 0),
    CHECK (start_minute * 60 >= extract(epoch FROM created_at))
);

CREATE TABLE IF NOT EXISTS reporting_hourly_windows (
    workspace_id VARCHAR(64) NOT NULL,
    start_minute BIGINT NOT NULL,
    reason TEXT CHECK (reason IN ('missing_batch', 'backfill_pending', 'incident')),
    last_reason TEXT,
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision BETWEEN 0 AND 999999999999999999),
    PRIMARY KEY (workspace_id, start_minute)
);

CREATE TABLE IF NOT EXISTS reporting_hourly_points (
    workspace_id VARCHAR(64) NOT NULL,
    minute BIGINT NOT NULL,
    event_stream NUMERIC NOT NULL,
    reverse_etl NUMERIC NOT NULL,
    etl NUMERIC NOT NULL,
    PRIMARY KEY (workspace_id, minute)
);

CREATE TABLE IF NOT EXISTS reporting_hourly_outbox (
    workspace_id VARCHAR(64) NOT NULL,
    start_minute BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    payload BYTEA NOT NULL,
    reason TEXT,
    ack_revision TEXT,
    last_error TEXT,
    retry_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (workspace_id, start_minute, revision)
);

CREATE INDEX IF NOT EXISTS reporting_hourly_outbox_pending ON reporting_hourly_outbox (retry_at)
    WHERE ack_revision IS NULL;

-- The ordinary sender has one frozen set of rows in flight per logical DB.
-- A separate membership table keeps inserts and delivery acknowledgments
-- independent even when an out-of-band writer appends to an old minute.
CREATE TABLE IF NOT EXISTS reporting_hourly_delivery (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    minute BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS reporting_hourly_delivery_rows (
    report_id BIGINT PRIMARY KEY
);

CREATE OR REPLACE FUNCTION reporting_collect_hourly_points() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM reporting_hourly_enrollment) THEN
        RETURN NULL;
    END IF;
    WITH input AS (
        SELECT e.workspace_id, r.reported_at AS minute, r.count,
               CASE
                   WHEN r.workspace_id = '' OR r.count IS NULL OR r.count < 0
                     OR r.source_id IS NULL OR r.source_id = ''
                     OR NOT ((r.namespace || '/' || r.instance_id) = ANY(e.contributors)) THEN 'incident'
                   WHEN s.closed_before > r.reported_at THEN 'backfill_pending'
               END AS gap,
               CASE
                   -- Reporting treats a missing definition as Event Stream.
                   -- A claimed warehouse/connector type without its definition
                   -- cannot be reconciled safely.
                   WHEN lower(r.source_category) IN ('', 'webhook', 'event-stream') THEN 'eventStream'
                   WHEN r.source_definition_id <> '' AND lower(r.source_category) = 'warehouse' THEN 'reverseEtl'
                   WHEN r.source_definition_id <> '' AND lower(r.source_category) IN ('cloud', 'singer-protocol') THEN 'etl'
               END AS category,
               r.workspace_id = '' AS unattributed
        FROM reporting_new_reports r
        JOIN reporting_hourly_enrollment e
          ON (e.workspace_id = r.workspace_id OR r.workspace_id = '')
          AND r.reported_at >= e.start_minute AND r.reported_at < e.end_minute
        CROSS JOIN reporting_hourly_source s
        WHERE r.pu = 'gateway' AND r.initial_state AND r.status = 'succeeded'
          AND r.count IS DISTINCT FROM 0
    ), gaps AS (
        INSERT INTO reporting_hourly_windows AS w (workspace_id, start_minute, reason)
        SELECT workspace_id, minute - minute % 60,
               CASE WHEN bool_or(category IS NULL OR gap = 'incident') THEN 'incident'
                    ELSE 'backfill_pending' END
        FROM input
        WHERE gap IS NOT NULL OR category IS NULL
        GROUP BY workspace_id, minute - minute % 60
        ORDER BY workspace_id, minute - minute % 60
        ON CONFLICT (workspace_id, start_minute) DO UPDATE
        SET reason = CASE WHEN w.reason = 'incident' THEN w.reason ELSE excluded.reason END
    )
    INSERT INTO reporting_hourly_points AS p (workspace_id, minute, event_stream, reverse_etl, etl)
    SELECT workspace_id, minute,
           coalesce(sum(count) FILTER (WHERE category = 'eventStream'), 0),
           coalesce(sum(count) FILTER (WHERE category = 'reverseEtl'), 0),
           coalesce(sum(count) FILTER (WHERE category = 'etl'), 0)
    FROM input WHERE category IS NOT NULL AND count > 0 AND NOT unattributed
    GROUP BY workspace_id, minute ORDER BY workspace_id, minute
    ON CONFLICT (workspace_id, minute) DO UPDATE SET
        event_stream = p.event_stream + excluded.event_stream,
        reverse_etl = p.reverse_etl + excluded.reverse_etl,
        etl = p.etl + excluded.etl;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS reporting_collect_hourly_points ON reports;
CREATE TRIGGER reporting_collect_hourly_points
AFTER INSERT ON reports REFERENCING NEW TABLE AS reporting_new_reports
FOR EACH STATEMENT EXECUTE FUNCTION reporting_collect_hourly_points();

-- An ordinary or administrative deletion outside the acknowledged snapshot
-- cannot prove delivery. Updates to that input also break the proof.
CREATE OR REPLACE FUNCTION reporting_invalidate_removed_points() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('rudder.reporting_hourly_ack', TRUE) = 'on'
       OR NOT EXISTS (SELECT FROM reporting_hourly_enrollment) THEN
        RETURN NULL;
    END IF;
    INSERT INTO reporting_hourly_windows AS w (workspace_id, start_minute, reason)
    SELECT DISTINCT e.workspace_id, r.reported_at - r.reported_at % 60, 'missing_batch'
    FROM reporting_old_reports r
    JOIN reporting_hourly_enrollment e
      ON (e.workspace_id = r.workspace_id OR r.workspace_id = '')
      AND r.reported_at >= e.start_minute AND r.reported_at < e.end_minute
    WHERE r.pu = 'gateway' AND r.initial_state AND r.status = 'succeeded'
      AND r.count IS DISTINCT FROM 0
    ORDER BY e.workspace_id, r.reported_at - r.reported_at % 60
    ON CONFLICT (workspace_id, start_minute) DO UPDATE
    SET reason = coalesce(w.reason, excluded.reason);
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS reporting_invalidate_deleted_points ON reports;
CREATE TRIGGER reporting_invalidate_deleted_points
AFTER DELETE ON reports REFERENCING OLD TABLE AS reporting_old_reports
FOR EACH STATEMENT EXECUTE FUNCTION reporting_invalidate_removed_points();

CREATE OR REPLACE FUNCTION reporting_invalidate_updated_points() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM reporting_hourly_enrollment) THEN
        RETURN NULL;
    END IF;
    INSERT INTO reporting_hourly_windows (workspace_id, start_minute, reason)
    SELECT DISTINCT e.workspace_id, r.reported_at - r.reported_at % 60, 'incident'
    FROM (
        SELECT workspace_id, reported_at, pu, initial_state, status, count FROM reporting_old_reports
        UNION ALL
        SELECT workspace_id, reported_at, pu, initial_state, status, count FROM reporting_new_reports
    ) r
    JOIN reporting_hourly_enrollment e
      ON (e.workspace_id = r.workspace_id OR r.workspace_id = '')
      AND r.reported_at >= e.start_minute AND r.reported_at < e.end_minute
    WHERE r.pu = 'gateway' AND r.initial_state AND r.status = 'succeeded'
      AND r.count IS DISTINCT FROM 0
    ORDER BY e.workspace_id, r.reported_at - r.reported_at % 60
    ON CONFLICT (workspace_id, start_minute) DO UPDATE SET reason = excluded.reason;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS reporting_invalidate_updated_points ON reports;
CREATE TRIGGER reporting_invalidate_updated_points
AFTER UPDATE ON reports REFERENCING OLD TABLE AS reporting_old_reports NEW TABLE AS reporting_new_reports
FOR EACH STATEMENT EXECUTE FUNCTION reporting_invalidate_updated_points();

CREATE OR REPLACE FUNCTION reporting_guard_truncate() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM reporting_hourly_enrollment) THEN
        RAISE EXCEPTION 'cannot truncate reports while hourly reporting enrollment exists';
    END IF;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS reporting_guard_truncate ON reports;
CREATE TRIGGER reporting_guard_truncate
BEFORE TRUNCATE ON reports FOR EACH STATEMENT EXECUTE FUNCTION reporting_guard_truncate();
