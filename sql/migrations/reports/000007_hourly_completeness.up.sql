-- This row names a logical reporting database. It and its enrollment intervals
-- are provisioned by an operator after the receiving service grants coverage.
CREATE TABLE IF NOT EXISTS reporting_hourly_source (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    emitter_id TEXT NOT NULL CHECK (length(emitter_id) BETWEEN 1 AND 128),
    region TEXT NOT NULL CHECK (length(region) BETWEEN 1 AND 128),
    gateway_journal OID,
    coverage_from BIGINT,
    partition_migration_detected BOOLEAN NOT NULL DEFAULT FALSE,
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
    attempt BIGINT NOT NULL DEFAULT 0,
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

CREATE OR REPLACE FUNCTION reporting_guard_truncate() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM reporting_hourly_enrollment) THEN
        RAISE EXCEPTION 'cannot truncate reports while hourly reporting enrollment exists';
    END IF;
    RETURN NULL;
END;
$$;

-- The permanent gateway journal installs guards on every new status table
-- before a dataset becomes writable. An operator installs the journal hook
-- and all existing guards before the first opted-in enrollment.
CREATE TABLE IF NOT EXISTS reporting_hourly_gateway_pending (
    transaction_id BIGINT NOT NULL,
    workspace_id VARCHAR(64) NOT NULL,
    start_minute BIGINT NOT NULL,
    unattributed BOOLEAN NOT NULL,
    PRIMARY KEY (transaction_id, workspace_id, start_minute)
);

CREATE OR REPLACE FUNCTION reporting_hourly_mark_unreported_gateway() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    -- The compatible reporter consumes these rows in the same transaction.
    -- An older or disabled reporter leaves them for this deferred trigger.
    DELETE FROM reporting_hourly_gateway_pending
    WHERE transaction_id = NEW.transaction_id AND workspace_id = NEW.workspace_id
      AND start_minute = NEW.start_minute;
    IF FOUND THEN
        INSERT INTO reporting_hourly_windows AS w (workspace_id, start_minute, reason)
        VALUES (NEW.workspace_id, NEW.start_minute, 'missing_batch')
        ON CONFLICT (workspace_id, start_minute) DO UPDATE SET reason = coalesce(w.reason, excluded.reason);
    END IF;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS reporting_hourly_mark_unreported_gateway ON reporting_hourly_gateway_pending;
CREATE CONSTRAINT TRIGGER reporting_hourly_mark_unreported_gateway
AFTER INSERT ON reporting_hourly_gateway_pending DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE PROCEDURE reporting_hourly_mark_unreported_gateway();

CREATE OR REPLACE FUNCTION reporting_hourly_note_gateway() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
DECLARE
    reporting_minute BIGINT;
BEGIN
    IF EXISTS (SELECT FROM reporting_gateway_statuses WHERE job_state = 'migrated') THEN
        LOCK TABLE reports IN ROW EXCLUSIVE MODE;
        UPDATE reporting_hourly_source SET partition_migration_detected = TRUE
        WHERE NOT partition_migration_detected;
        RETURN NULL;
    END IF;
    IF NOT EXISTS (SELECT FROM reporting_gateway_statuses WHERE job_state = 'succeeded') THEN
        RETURN NULL;
    END IF;

    -- Read enrollment after taking the fence. A first grant may be waiting
    -- to commit at the hour boundary while this writer already sees success.
    LOCK TABLE reports IN ROW EXCLUSIVE MODE;
    IF NOT EXISTS (SELECT FROM reporting_hourly_enrollment) THEN
        RETURN NULL;
    END IF;
    reporting_minute := floor(extract(epoch FROM clock_timestamp()) / 60)::bigint;
    EXECUTE format($sql$
        INSERT INTO reporting_hourly_gateway_pending AS p (transaction_id, workspace_id, start_minute, unattributed)
        SELECT $1, e.workspace_id, $2 - $2 %% 60, bool_or(coalesce(j.workspace_id, '') = '')
        FROM reporting_gateway_statuses s
        LEFT JOIN %I.%I j USING (job_id)
        JOIN reporting_hourly_enrollment e ON (e.workspace_id = j.workspace_id OR coalesce(j.workspace_id, '') = '')
        WHERE s.job_state = 'succeeded' AND $2 >= e.start_minute AND $2 < e.end_minute
        GROUP BY e.workspace_id
        ORDER BY e.workspace_id
        ON CONFLICT (transaction_id, workspace_id, start_minute) DO UPDATE
        SET unattributed = p.unattributed OR excluded.unattributed
    $sql$, TG_TABLE_SCHEMA, TG_ARGV[0]) USING txid_current(), reporting_minute;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION reporting_hourly_attach_gateway_guard(schema_name TEXT, status_table TEXT, jobs_table TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    IF status_table !~ '^gw_job_status_[0-9]+(_[0-9]+)*$'
       OR jobs_table IS DISTINCT FROM 'gw_jobs_' || substr(status_table, 15)
       OR to_regclass(format('%I.%I', schema_name, jobs_table)) IS NULL THEN
        RAISE EXCEPTION 'unsupported gateway reporting dataset';
    END IF;
    EXECUTE format(
        'CREATE TRIGGER reporting_hourly_gateway_guard AFTER INSERT ON %I.%I
        REFERENCING NEW TABLE AS reporting_gateway_statuses FOR EACH STATEMENT
        EXECUTE PROCEDURE %I.reporting_hourly_note_gateway(%L)',
        schema_name, status_table, schema_name, jobs_table);
END;
$$;

CREATE OR REPLACE FUNCTION reporting_hourly_guard_gateway_dataset() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    -- JobsDB records the destination after creating its tables and copying
    -- historical status rows, in the same transaction as the dataset swap.
    IF NEW.done AND NOT OLD.done AND NEW.operation IN ('ADD_DS', 'MIGRATE_COPY') THEN
        BEGIN
            PERFORM reporting_hourly_attach_gateway_guard(
                TG_TABLE_SCHEMA, NEW.operation_payload->'to'->>'status', NEW.operation_payload->'to'->>'job');
        EXCEPTION WHEN OTHERS THEN
            -- An unsupported dataset is not allowed to certify coverage.
            -- Keep ordinary gateway database operations available.
            LOCK TABLE reports IN ROW EXCLUSIVE MODE;
            UPDATE reporting_hourly_source SET gateway_journal = NULL;
        END;
    END IF;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION reporting_hourly_gateway_partition_buffer_present() RETURNS BOOLEAN
LANGUAGE sql STABLE AS $$
    SELECT to_regclass(format('%I.gw_buf_journal', current_schema())) IS NOT NULL;
$$;

CREATE OR REPLACE FUNCTION reporting_hourly_install_gateway_guard() RETURNS BIGINT
LANGUAGE plpgsql AS $$
DECLARE
    dataset TEXT;
    gateway_schema TEXT := current_schema();
    first_minute BIGINT;
    installed INTEGER := 0;
    has_migrated_jobs BOOLEAN;
BEGIN
    IF NOT EXISTS (SELECT FROM reporting_hourly_source)
       OR EXISTS (SELECT FROM reporting_hourly_enrollment) THEN
        RAISE EXCEPTION 'install gateway reporting coverage before enrollment';
    END IF;
    IF reporting_hourly_gateway_partition_buffer_present()
       OR EXISTS (SELECT FROM reporting_hourly_source WHERE partition_migration_detected) THEN
        RAISE EXCEPTION 'partition migration prevents gateway reporting coverage';
    END IF;
    EXECUTE format('LOCK TABLE %I.gw_journal IN SHARE ROW EXCLUSIVE MODE', gateway_schema);
    LOCK TABLE reports IN SHARE ROW EXCLUSIVE MODE;
    DROP TRIGGER IF EXISTS reporting_collect_hourly_points ON reports;
    CREATE TRIGGER reporting_collect_hourly_points
    AFTER INSERT ON reports REFERENCING NEW TABLE AS reporting_new_reports
    FOR EACH STATEMENT EXECUTE PROCEDURE reporting_collect_hourly_points();
    DROP TRIGGER IF EXISTS reporting_invalidate_deleted_points ON reports;
    CREATE TRIGGER reporting_invalidate_deleted_points
    AFTER DELETE ON reports REFERENCING OLD TABLE AS reporting_old_reports
    FOR EACH STATEMENT EXECUTE PROCEDURE reporting_invalidate_removed_points();
    DROP TRIGGER IF EXISTS reporting_invalidate_updated_points ON reports;
    CREATE TRIGGER reporting_invalidate_updated_points
    AFTER UPDATE ON reports REFERENCING OLD TABLE AS reporting_old_reports NEW TABLE AS reporting_new_reports
    FOR EACH STATEMENT EXECUTE PROCEDURE reporting_invalidate_updated_points();
    DROP TRIGGER IF EXISTS reporting_guard_truncate ON reports;
    CREATE TRIGGER reporting_guard_truncate
    BEFORE TRUNCATE ON reports FOR EACH STATEMENT EXECUTE PROCEDURE reporting_guard_truncate();
    EXECUTE format('DROP TRIGGER IF EXISTS reporting_hourly_gateway_dataset ON %I.gw_journal', gateway_schema);
    FOR dataset IN SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = gateway_schema AND c.relkind = 'r' AND c.relname ~ '^gw_job_status_'
        ORDER BY c.relname
    LOOP
        EXECUTE format('SELECT EXISTS (SELECT FROM %I.%I WHERE job_state = ''migrated'')',
            gateway_schema, dataset) INTO has_migrated_jobs;
        IF has_migrated_jobs THEN
            RAISE EXCEPTION 'partition migration prevents gateway reporting coverage';
        END IF;
        EXECUTE format('DROP TRIGGER IF EXISTS reporting_hourly_gateway_guard ON %I.%I', gateway_schema, dataset);
        PERFORM reporting_hourly_attach_gateway_guard(gateway_schema, dataset, 'gw_jobs_' || substr(dataset, 15));
        installed := installed + 1;
    END LOOP;
    IF installed = 0 THEN
        RAISE EXCEPTION 'gateway job status tables are missing from the reporting database';
    END IF;
    EXECUTE format('CREATE TRIGGER reporting_hourly_gateway_dataset AFTER UPDATE OF done ON %I.gw_journal
        FOR EACH ROW EXECUTE PROCEDURE %I.reporting_hourly_guard_gateway_dataset()', gateway_schema, gateway_schema);
    first_minute := (floor(extract(epoch FROM clock_timestamp()) / 3600)::bigint + 1) * 60;
    UPDATE reporting_hourly_source
    SET gateway_journal = to_regclass(format('%I.gw_journal', gateway_schema)), coverage_from = first_minute;
    RETURN first_minute;
END;
$$;

CREATE OR REPLACE FUNCTION reporting_hourly_gateway_guard_valid() RETURNS BOOLEAN
LANGUAGE sql STABLE AS $$
    WITH datasets AS (
        SELECT c.oid, c.relname, n.nspname
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = current_schema() AND c.relkind = 'r' AND c.relname ~ '^gw_job_status_'
    )
    SELECT NOT reporting_hourly_gateway_partition_buffer_present() AND EXISTS (
        SELECT FROM reporting_hourly_source s
        JOIN pg_trigger t ON t.tgrelid = s.gateway_journal
        WHERE s.gateway_journal = to_regclass(format('%I.gw_journal', current_schema()))
          AND NOT s.partition_migration_detected
          AND t.tgname = 'reporting_hourly_gateway_dataset' AND t.tgenabled IN ('O', 'A')
          AND t.tgfoid = 'reporting_hourly_guard_gateway_dataset()'::regprocedure
    ) AND (
        SELECT count(*) = 4 FROM pg_trigger t
        WHERE t.tgrelid = 'reports'::regclass AND t.tgenabled IN ('O', 'A')
          AND (t.tgname, t.tgfoid) IN (
              ('reporting_collect_hourly_points', 'reporting_collect_hourly_points()'::regprocedure),
              ('reporting_invalidate_deleted_points', 'reporting_invalidate_removed_points()'::regprocedure),
              ('reporting_invalidate_updated_points', 'reporting_invalidate_updated_points()'::regprocedure),
              ('reporting_guard_truncate', 'reporting_guard_truncate()'::regprocedure)
          )
    ) AND EXISTS (
        SELECT FROM pg_trigger t WHERE t.tgrelid = 'reporting_hourly_gateway_pending'::regclass
          AND t.tgname = 'reporting_hourly_mark_unreported_gateway' AND t.tgenabled IN ('O', 'A')
          AND t.tgfoid = 'reporting_hourly_mark_unreported_gateway()'::regprocedure
    ) AND EXISTS (SELECT FROM datasets) AND NOT EXISTS (
        SELECT FROM datasets d
        WHERE to_regclass(format('%I.%I', d.nspname, 'gw_jobs_' || substr(d.relname, 15))) IS NULL
           OR NOT EXISTS (
             SELECT FROM pg_trigger t
             WHERE t.tgrelid = d.oid AND t.tgname = 'reporting_hourly_gateway_guard'
               AND t.tgenabled IN ('O', 'A') AND t.tgfoid = 'reporting_hourly_note_gateway()'::regprocedure
           )
    );
$$;

-- Take the fence before the UPDATE can lock enrollment rows. A renewal that
-- commits just after the old end cannot leave writes outside both intervals.
CREATE OR REPLACE FUNCTION reporting_hourly_fence_enrollment() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    LOCK TABLE reports IN SHARE ROW EXCLUSIVE MODE;
    RETURN NULL;
END;
$$;

CREATE TRIGGER reporting_hourly_fence_enrollment
BEFORE INSERT OR UPDATE OF end_minute ON reporting_hourly_enrollment
FOR EACH STATEMENT EXECUTE PROCEDURE reporting_hourly_fence_enrollment();

CREATE OR REPLACE FUNCTION reporting_hourly_validate_enrollment() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.created_at := clock_timestamp();
        IF NEW.next_minute IS DISTINCT FROM NEW.start_minute
           OR NOT reporting_hourly_gateway_guard_valid()
           OR NEW.start_minute < (SELECT coverage_from FROM reporting_hourly_source) THEN
            RAISE EXCEPTION 'hourly reporting enrollment must begin at an approved future boundary';
        END IF;
    ELSE
        IF (NEW.workspace_id, NEW.start_minute, NEW.contributors, NEW.created_at)
            IS DISTINCT FROM (OLD.workspace_id, OLD.start_minute, OLD.contributors, OLD.created_at) THEN
            RAISE EXCEPTION 'hourly reporting enrollment scope is immutable';
        END IF;
        IF NEW.end_minute > OLD.end_minute
           AND (OLD.end_minute * 60 <= extract(epoch FROM clock_timestamp())
                OR NOT reporting_hourly_gateway_guard_valid()) THEN
            RAISE EXCEPTION 'hourly reporting enrollment must be renewed before coverage ends';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER reporting_hourly_validate_enrollment
BEFORE INSERT OR UPDATE ON reporting_hourly_enrollment
FOR EACH ROW EXECUTE PROCEDURE reporting_hourly_validate_enrollment();
