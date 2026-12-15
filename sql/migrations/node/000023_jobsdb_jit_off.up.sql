-- JIT compilation costs more than it saves for jobsdb queries, so new connections to this
-- database start with jit off. Skipped where the setting does not exist (Postgres < 11) or
-- the user may not alter the database, so the server always starts.
DO $$
BEGIN
    IF current_setting('jit', true) IS NOT NULL THEN
        EXECUTE format('ALTER DATABASE %I SET jit = off', current_database());
    END IF;
EXCEPTION WHEN insufficient_privilege THEN
    RAISE NOTICE 'jit left on for database %: %', current_database(), SQLERRM;
END
$$;
