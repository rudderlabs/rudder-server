package repo_test

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"

	sqlmiddleware "github.com/rudderlabs/rudder-server/warehouse/integrations/middleware/sqlquerywrapper"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/internal/repo"
)

// TestWHSchemas_Concurrency covers sources sharing one destination + namespace and
// saving or reading the schema at the same time.
//
// Three uploads for different sources share one destination + namespace:
//
//	A (srcA) adds a new table T.
//	B (srcB) read the schema before A's change and saves its out-of-date copy.
//	D (srcD) reads the schema while B's save is still in progress, which runs
//	  the backfill of missing table-level rows.
//
// Without a lock, B's DELETE of "orphan" table-level rows only sees rows that existed when
// it ran, so the T rows D's backfill inserts afterwards survive B's commit. The parents end up
// without T while table-level rows have it. Before GetForNamespace used the table-level rows,
// every later read failed with "parent schema does not match".
func TestWHSchemas_Concurrency(t *testing.T) {
	const (
		destID   = "dest"
		destType = "BQ"
		ns       = "ns"
		srcA     = "srcA" // creates table T
		srcB     = "srcB" // saves an out-of-date copy
		srcD     = "srcD" // reads the schema mid-way
	)

	tableA := model.TableSchema{"id": "string", "received_at": "datetime"}
	tableT := model.TableSchema{"id": "string", "code": "string"}
	withoutT := model.Schema{"a": tableA}
	withT := model.Schema{"a": tableA, "T": tableT}

	// wh returns the schema row a source of the shared destination + namespace saves.
	wh := func(src string, s model.Schema) *model.WHSchema {
		return &model.WHSchema{
			SourceID:        src,
			Namespace:       ns,
			DestinationID:   destID,
			DestinationType: destType,
			Schema:          s,
			ExpiresAt:       time.Now().Add(24 * time.Hour),
		}
	}

	setup := func(t *testing.T) (*sqlmiddleware.DB, *repo.WHSchema) {
		t.Helper()
		conf := config.New()
		conf.Set("Warehouse.enableTableLevelSchema", true)
		db := setupDBWithConfig(t, conf)
		r := repo.NewWHSchemas(db, conf, logger.NOP)

		// All three sources are connected and hold the schema {a}, with table-level rows.
		for _, src := range []string{srcA, srcB, srcD} {
			require.NoError(t, r.Insert(context.Background(), wh(src, withoutT)))
		}
		_, err := r.GetForNamespace(context.Background(), destID, ns)
		require.NoError(t, err)
		return db, r
	}

	t.Run("read during an out-of-date save leaves the schema consistent", func(t *testing.T) {
		ctx := context.Background()
		db, r := setup(t)

		// A: creates T and saves {a, T}. Only srcA gets a table-level row for T;
		// the other sources' T rows are left for the next backfill.
		require.NoError(t, r.Insert(ctx, wh(srcA, withT)))

		// Hold a row lock that B's save needs part-way through, so B's transaction stays
		// open after it has rewritten the parents and run the orphan DELETE. This stands
		// in for the time a save of a few thousand tables takes in production.
		lockTx, err := db.BeginTx(ctx, &sql.TxOptions{})
		require.NoError(t, err)
		_, err = lockTx.ExecContext(ctx,
			`SELECT 1 FROM wh_schemas WHERE source_id = $1 AND table_name = 'a' FOR UPDATE`, srcD)
		require.NoError(t, err)

		// B: saves its out-of-date copy {a} (no T), and blocks on the held row lock.
		bDone := make(chan error, 1)
		go func() { bDone <- r.Insert(ctx, wh(srcB, withoutT)) }()
		waitForLockWaiters(t, db, 1)

		// D: reads the schema while B is open. It must wait for B's save instead of
		// backfilling T rows underneath it. Wait until D either blocks or returns.
		dDone := make(chan error, 1)
		go func() {
			_, err := r.GetForNamespace(ctx, destID, ns)
			dDone <- err
		}()
		var dErr error
		dReturned := false
		require.Eventually(t, func() bool {
			select {
			case dErr = <-dDone:
				dReturned = true
				return true
			default:
				return lockWaiters(t, db) >= 2
			}
		}, 10*time.Second, 20*time.Millisecond, "D's read neither blocked nor returned")

		require.NoError(t, lockTx.Rollback())
		require.NoError(t, <-bDone)
		if !dReturned {
			dErr = <-dDone
		}
		require.NoError(t, dErr, "D's read")

		// B's save is a whole-schema save, so it wins, and parents and table-level rows agree.
		// Without the lock, the parent and table-level rows end up disagreeing here.
		for i := range 3 {
			got, err := r.GetForNamespace(ctx, destID, ns)
			require.NoError(t, err, "attempt %d", i+1)
			require.Equal(t, withoutT, got.Schema)
		}
		require.Equal(t, map[string][]string{srcA: {"a"}, srcB: {"a"}, srcD: {"a"}}, parentTables(t, db, destID, ns))
		require.Empty(t, tableLevelSources(t, db, destID, ns, "T"))
		require.False(t, dReturned, "D's read must wait for B's save")
	})

	t.Run("InsertTable keeps tables another source added", func(t *testing.T) {
		ctx := context.Background()
		db, r := setup(t)

		// A adds T.
		require.NoError(t, r.InsertTable(ctx, wh(srcA, withT), "T", tableT))

		// B still has the out-of-date copy {a} and adds a column to a.
		tableAWithX := model.TableSchema{"id": "string", "received_at": "datetime", "x": "int"}
		require.NoError(t, r.InsertTable(ctx, wh(srcB, withoutT), "a", tableAWithX))

		got, err := r.GetForNamespace(ctx, destID, ns)
		require.NoError(t, err)
		require.Equal(t, model.Schema{"a": tableAWithX, "T": tableT}, got.Schema)
		require.Equal(t, map[string][]string{srcA: {"T", "a"}, srcB: {"T", "a"}, srcD: {"T", "a"}}, parentTables(t, db, destID, ns))
		require.Equal(t, []string{srcA, srcB, srcD}, tableLevelSources(t, db, destID, ns, "T"))
	})

	t.Run("InsertTable keeps columns another source added", func(t *testing.T) {
		ctx := context.Background()
		_, r := setup(t)

		// A adds column y to a, B adds column x to a, from the same starting copy.
		require.NoError(t, r.InsertTable(ctx, wh(srcA, withoutT), "a",
			model.TableSchema{"id": "string", "received_at": "datetime", "y": "string"}))
		require.NoError(t, r.InsertTable(ctx, wh(srcB, withoutT), "a",
			model.TableSchema{"id": "string", "received_at": "datetime", "x": "int"}))

		got, err := r.GetForNamespace(ctx, destID, ns)
		require.NoError(t, err)
		require.Equal(t, model.Schema{"a": {"id": "string", "received_at": "datetime", "x": "int", "y": "string"}}, got.Schema)
	})

	t.Run("InsertTable overrides the type of an existing column", func(t *testing.T) {
		ctx := context.Background()
		_, r := setup(t)

		require.NoError(t, r.InsertTable(ctx, wh(srcA, withoutT), "a",
			model.TableSchema{"id": "text"}))

		got, err := r.GetForNamespace(ctx, destID, ns)
		require.NoError(t, err)
		require.Equal(t, model.Schema{"a": {"id": "text", "received_at": "datetime"}}, got.Schema)
	})

	t.Run("concurrent InsertTable calls from every source all land", func(t *testing.T) {
		ctx := context.Background()
		_, r := setup(t)

		const perSource = 10
		var wg sync.WaitGroup
		errs := make(chan error, 3*perSource)
		want := model.Schema{"a": tableA}
		for _, src := range []string{srcA, srcB, srcD} {
			for i := range perSource {
				table := fmt.Sprintf("%s_t%d", src, i)
				want[table] = model.TableSchema{"id": "string"}
				wg.Go(func() {
					errs <- r.InsertTable(ctx, wh(src, withoutT), table, model.TableSchema{"id": "string"})
				})
			}
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}

		got, err := r.GetForNamespace(ctx, destID, ns)
		require.NoError(t, err)
		require.Equal(t, want, got.Schema)
	})

	t.Run("InsertTable without table-level schema", func(t *testing.T) {
		ctx := context.Background()
		db := setupDB(t)
		r := repo.NewWHSchemas(db, config.New(), logger.NOP)

		// Nothing stored yet: the caller's copy is the base.
		require.NoError(t, r.InsertTable(ctx, wh(srcA, withoutT), "T", tableT))
		got, err := r.GetForNamespace(ctx, destID, ns)
		require.NoError(t, err)
		require.Equal(t, withT, got.Schema)
		require.Empty(t, tableLevelSources(t, db, destID, ns, "T"))
	})
}

// waitForLockWaiters waits until at least n sessions are waiting on a lock (row or advisory).
func waitForLockWaiters(t *testing.T, db *sqlmiddleware.DB, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return lockWaiters(t, db) >= n
	}, 10*time.Second, 20*time.Millisecond, "expected %d sessions waiting on a lock", n)
}

// lockWaiters returns the number of sessions waiting on a lock (row or advisory), or -1 if
// the count can't be read. It's called inside require.Eventually, so it must not fail the test.
func lockWaiters(t *testing.T, db *sqlmiddleware.DB) int {
	t.Helper()
	var waiting int
	err := db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()`,
	).Scan(&waiting)
	if err != nil {
		return -1
	}
	return waiting
}

func parentTables(t *testing.T, db *sqlmiddleware.DB, destID, ns string) map[string][]string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT source_id, k FROM wh_schemas, jsonb_object_keys(schema::jsonb) k
		WHERE destination_id = $1 AND namespace = $2 AND table_name = ''`, destID, ns)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	out := map[string][]string{}
	for rows.Next() {
		var src, tbl string
		require.NoError(t, rows.Scan(&src, &tbl))
		out[src] = append(out[src], tbl)
	}
	require.NoError(t, rows.Err())
	for k := range out {
		sort.Strings(out[k])
	}
	return out
}

func tableLevelSources(t *testing.T, db *sqlmiddleware.DB, destID, ns, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT source_id FROM wh_schemas
		WHERE destination_id = $1 AND namespace = $2 AND table_name = $3 ORDER BY source_id`, destID, ns, table)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var src string
		require.NoError(t, rows.Scan(&src))
		out = append(out, src)
	}
	require.NoError(t, rows.Err())
	return out
}
