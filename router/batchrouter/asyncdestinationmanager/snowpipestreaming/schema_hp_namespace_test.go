package snowpipestreaming

import (
	"database/sql"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"

	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestNamespaceSchemaRead(t *testing.T) {
	// existing returns a warehouse that already has the batch's tables, as on a pod that restarts.
	existing := func() *fakeWarehouse {
		wh := newFakeWarehouse()
		for _, table := range []string{"TRACKS", "PAGES", "SCREENS"} {
			wh.tables[table] = maps.Clone(trackColumns)
		}
		return wh
	}
	batch := func(t *testing.T, first int64) (string, []int64) {
		return writeBatch(t, tableEvent("TRACKS", first), tableEvent("PAGES", first+1), tableEvent("SCREENS", first+2))
	}

	t.Run("a cold pod reads the whole namespace once, and no table on its own", func(t *testing.T) {
		wh := existing()
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil)
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Equal(t, 1, wh.namespaceReads)
		require.Zero(t, wh.columnReads, "every table came from the namespace read")
	})

	t.Run("SHOW COLUMNS at its row limit is replaced by reading the batch's tables, in parallel", func(t *testing.T) {
		wh := existing()
		wh.truncateNamespace = true
		statsStore, err := memstats.New()
		require.NoError(t, err)
		m := newTestManagerV2(t, newFakeHP(), wh, statsStore, nil)
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Equal(t, 4, wh.columnReads, "the batch's three tables and the discards table, each once")
		require.EqualValues(t, 1, statsStore.Get("snowpipe_streaming_schema_cache_refresh", hpTestTags(stats.Tags{"trigger": "namespace_per_table"})).LastValue())

		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 4, wh.columnReads, "cached until the TTL")
		require.Equal(t, 1, wh.namespaceReads)
	})

	t.Run("if the namespace can't be read, tables are read one at a time and the batch is still sent", func(t *testing.T) {
		wh := existing()
		wh.namespaceErr = errors.New("connection reset")
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil)
		file, jobIDs := batch(t, 1)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Equal(t, 3, wh.columnReads)

		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 1, wh.namespaceReads, "the namespace isn't read again before the TTL, even after a failure")
	})

	t.Run("the namespace is read again only once the TTL expires", func(t *testing.T) {
		wh := existing()
		now := time.Now()
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil, withClock(func() time.Time { return now }))
		file, jobIDs := batch(t, 1)
		upload(m, file, jobIDs)

		now = now.Add(11 * time.Hour)
		file, jobIDs = batch(t, 10)
		upload(m, file, jobIDs)
		require.Equal(t, 1, wh.namespaceReads)

		now = now.Add(2 * time.Hour)
		file, jobIDs = batch(t, 20)
		upload(m, file, jobIDs)
		require.Equal(t, 2, wh.namespaceReads)
		require.Zero(t, wh.columnReads)
	})

	t.Run("a table the namespace read didn't have is created and read on its own", func(t *testing.T) {
		wh := existing()
		m := newTestManagerV2(t, newFakeHP(), wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, tableEvent("TRACKS", 1), tableEvent("SIGNUPS", 2))
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		require.Contains(t, wh.tables, "SIGNUPS")
		require.Equal(t, 2, wh.columnReads, "SIGNUPS: not found, then read after creating it")
	})
}

// showRows is a SHOW COLUMNS result.
type showRows struct {
	cols []string
	rows [][]string
	i    int
}

func (r *showRows) Columns() ([]string, error) { return r.cols, nil }
func (r *showRows) Next() bool                 { r.i++; return r.i <= len(r.rows) }
func (r *showRows) Err() error                 { return nil }
func (r *showRows) Scan(dest ...any) error {
	for i, v := range r.rows[r.i-1] {
		*dest[i].(*sql.NullString) = sql.NullString{String: v, Valid: true}
	}
	return nil
}

func TestScanShowColumnsByTable(t *testing.T) {
	rows := &showRows{
		cols: []string{"table_name", "schema_name", "column_name", "data_type"},
		rows: [][]string{
			{"TRACKS", "S", "ID", `{"type":"TEXT","length":16777216}`},
			{"TRACKS", "S", "N", `{"type":"FIXED","precision":38,"scale":0}`},
			{"PAGES", "S", "URL", `{"type":"TEXT","length":16777216}`},
		},
	}
	tables, count, err := scanShowColumnsByTable(rows)
	require.NoError(t, err)
	require.Equal(t, 3, count)
	require.Equal(t, map[string]whutils.ModelTableSchema{
		"TRACKS": {"ID": "string", "N": "int"},
		"PAGES":  {"URL": "string"},
	}, tables)
}
