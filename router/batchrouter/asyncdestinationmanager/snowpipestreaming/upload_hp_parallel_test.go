package snowpipestreaming

import (
	"context"
	"encoding/hex"
	"errors"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// inflightHP counts the appends in flight. With a gate, each append waits until want appends are in flight at once,
// which only happens if tables are sent in parallel.
type inflightHP struct {
	*fakeHP
	inflight, max atomic.Int64
	want          int64
	gate          chan struct{}
	open          sync.Once
}

func (f *inflightHP) AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error) {
	n := f.inflight.Add(1)
	defer f.inflight.Add(-1)
	for m := f.max.Load(); n > m && !f.max.CompareAndSwap(m, n); m = f.max.Load() {
	}
	if f.gate != nil {
		if n >= f.want {
			f.open.Do(func() { close(f.gate) })
		}
		select {
		case <-f.gate:
		case <-time.After(5 * time.Second): // not parallel: let the test fail on max rather than hang
		}
	}
	return f.fakeHP.AppendRows(ctx, ref, req)
}

// tableEvent is a track event written to the given table.
func tableEvent(table string, jobID int64) testEvent {
	e := track(jobID)
	e.table = table
	e.columns = maps.Clone(trackColumns)
	return e
}

func newParallelManager(t *testing.T, api hpAPI, wh *fakeWarehouse, concurrency int) *ManagerV2 {
	conf := config.New()
	conf.Set("SnowpipeStreaming.HP.uploadConcurrency", concurrency)
	m := newTestManagerV2(t, nil, wh, stats.NOP, conf, withAPIFactory(func(hpCredentials) (hpAPI, error) { return api, nil }))
	return m
}

func TestUploadSendsTablesInParallel(t *testing.T) {
	tables := []string{"TRACKS", "PAGES", "SCREENS", "IDENTIFIES"}
	batch := func() []testEvent {
		var events []testEvent
		for i, table := range tables {
			events = append(events, tableEvent(table, int64(i+1)), tableEvent(table, int64(i+11)))
		}
		return events
	}

	t.Run("up to uploadConcurrency tables append at the same time, each on its own channel", func(t *testing.T) {
		api := &inflightHP{fakeHP: newFakeHP(), want: int64(len(tables)), gate: make(chan struct{})}
		m := newParallelManager(t, api, newFakeWarehouse(), len(tables))

		file, jobIDs := writeBatch(t, batch()...)
		out := upload(m, file, jobIDs)
		require.Empty(t, out.FailedJobIDs, out.FailedReason)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		require.EqualValues(t, len(tables), api.max.Load(), "every table's first append was in flight at once")

		_, infos := importIDOf(t, out)
		require.Len(t, infos, len(tables))
		for i, table := range tables {
			appends := api.appendsOf(table)
			require.Len(t, appends, 1, table)
			require.Len(t, appends[0].rows, 2, table)
			info := infos[i]
			require.Equal(t, table, info.Table, "imports keep the tables' order")
			require.Equal(t, appends[0].end, info.Offset, table)
		}
	})

	t.Run("with uploadConcurrency 1, tables are sent one at a time, as before", func(t *testing.T) {
		api := &inflightHP{fakeHP: newFakeHP()}
		m := newParallelManager(t, api, newFakeWarehouse(), 1)

		file, jobIDs := writeBatch(t, batch()...)
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
		require.EqualValues(t, 1, api.max.Load())
	})

	t.Run("a failed append fails only its table, and the reopened channel is kept for the next upload", func(t *testing.T) {
		api := newFakeHP()
		m := newParallelManager(t, api, newFakeWarehouse(), len(tables))

		file, jobIDs := writeBatch(t, batch()...)
		require.ElementsMatch(t, jobIDs, upload(m, file, jobIDs).ImportingJobIDs)
		before := m.state.channels["PAGES"]
		require.NotNil(t, before)

		api.appendErr = func(ref restapi.ChannelRef, _ int) error {
			if strings.HasPrefix(ref.Pipe, "PAGES") {
				return errors.New("append refused")
			}
			return nil
		}
		var events []testEvent
		for i, table := range tables {
			events = append(events, tableEvent(table, int64(i+21)))
		}
		file, jobIDs = writeBatch(t, events...)
		out := upload(m, file, jobIDs)
		require.Equal(t, []int64{22}, out.FailedJobIDs, "only PAGES' job failed")
		require.ElementsMatch(t, []int64{21, 23, 24}, out.ImportingJobIDs)

		after := m.state.channels["PAGES"]
		require.NotNil(t, after)
		require.NotSame(t, before, after, "the channel reopened during the parallel step is recorded afterwards")
	})
}

func TestUploadSendsWholeTables(t *testing.T) {
	// Above the classic path's 24 MB per table and batch: HP sends it all, across as many appends as it needs.
	api := newFakeHP()
	m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil) // no line limit to raise: HP reads lines of any size
	var events []testEvent
	for jobID := int64(1); jobID <= 4; jobID++ { // 40 MB: above SnowpipeStreaming.HP.maxChunkRawBytesInMB too
		e := tableEvent("TRACKS", jobID)
		e.data["EVENT"] = strings.Repeat("x", 10*1024*1024)
		events = append(events, e)
	}
	file, jobIDs := writeBatch(t, events...)
	out := upload(m, file, jobIDs)
	require.Empty(t, out.FailedJobIDs, "nothing is left for the next batch: %s", out.FailedReason)
	require.Empty(t, out.AbortJobIDs, out.AbortReason)
	require.ElementsMatch(t, jobIDs, out.ImportingJobIDs)
	require.Greater(t, len(api.appendsOf("TRACKS")), 1, "split across appends")
}

// gatedWarehouse holds each CREATE TABLE until want of them are running at once.
type gatedWarehouse struct {
	*fakeWarehouse
	inflight, max atomic.Int64
	want          int64
	gate          chan struct{}
	open          sync.Once
}

func (w *gatedWarehouse) CreateTable(ctx context.Context, table string, schema whutils.ModelTableSchema) error {
	n := w.inflight.Add(1)
	defer w.inflight.Add(-1)
	for m := w.max.Load(); n > m && !w.max.CompareAndSwap(m, n); m = w.max.Load() {
	}
	if n >= w.want {
		w.open.Do(func() { close(w.gate) })
	}
	select {
	case <-w.gate:
	case <-time.After(5 * time.Second): // not parallel: let the test fail on max rather than hang
	}
	return w.fakeWarehouse.CreateTable(ctx, table, schema)
}

func TestUploadPreparesTablesInParallel(t *testing.T) {
	tables := []string{"TRACKS", "PAGES", "SCREENS", "IDENTIFIES"}
	wh := &gatedWarehouse{fakeWarehouse: newFakeWarehouse(), want: int64(len(tables)), gate: make(chan struct{})}
	api := newFakeHP()
	m := newTestManagerV2(t, api, wh.fakeWarehouse, stats.NOP, nil, withWarehouseSession(func(*destConfig) warehouseSession { return wh }))

	var events []testEvent
	for i, table := range tables {
		events = append(events, tableEvent(table, int64(i+1)))
	}
	file, jobIDs := writeBatch(t, events...)
	out := upload(m, file, jobIDs)
	require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
	require.EqualValues(t, len(tables), wh.max.Load(), "every new table was created at the same time")
	for _, table := range tables {
		require.NotNil(t, m.state.channels[table], "channels opened in parallel are recorded")
	}
}

func TestUploadAbortsOnlyEventsTooLargeForARequest(t *testing.T) {
	api := newFakeHP()
	m := newTestManagerV2(t, api, newFakeWarehouse(), stats.NOP, nil)
	big := tableEvent("TRACKS", 2)
	big.data["EVENT"] = hex.EncodeToString(randomBytes(6 * 1024 * 1024)) // 12 MB of hex: over 4 MB even compressed
	file, jobIDs := writeBatch(t, tableEvent("TRACKS", 1), big, tableEvent("PAGES", 3))
	out := upload(m, file, jobIDs)
	require.Equal(t, []int64{2}, out.AbortJobIDs, "the oversized event alone")
	require.ElementsMatch(t, []int64{1, 3}, out.ImportingJobIDs, "the rest of the batch goes through")
}

func TestUploadSendsAllDiscardsTogether(t *testing.T) {
	misfit := func(table string, jobID int64) testEvent {
		e := tableEvent(table, jobID)
		e.columns["COUNT"] = "string"
		e.data["COUNT"] = "many"
		return e
	}
	newWarehouse := func() *fakeWarehouse {
		wh := newFakeWarehouse()
		for _, table := range []string{"TRACKS", "PAGES"} {
			wh.tables[table] = maps.Clone(trackColumns)
			wh.tables[table]["COUNT"] = "int"
		}
		wh.tables["SCREENS"] = maps.Clone(trackColumns)
		return wh
	}

	t.Run("every table's discards go in one send, before any rows", func(t *testing.T) {
		api := newFakeHP()
		m := newTestManagerV2(t, api, newWarehouse(), stats.NOP, nil)
		file, jobIDs := writeBatch(t, misfit("TRACKS", 1), misfit("PAGES", 2), tableEvent("SCREENS", 3))
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, jobIDs, out.ImportingJobIDs, out.FailedReason)
		discards := api.appendsOf("RUDDER_DISCARDS")
		require.Len(t, discards, 1, "one append for both tables' discards")
		require.True(t, strings.HasPrefix(api.order[0], "RUDDER_DISCARDS"), "discards are appended before any rows: %v", api.order)
		require.Len(t, discards[0].rows, 2)
		_, infos := importIDOf(t, out)
		require.Equal(t, "RUDDER_DISCARDS", infos[len(infos)-1].Table, "one discards import")
		require.Equal(t, 2, infos[len(infos)-1].Count)
	})

	t.Run("if the discards can't be sent, only the tables with discards fail", func(t *testing.T) {
		api := newFakeHP()
		api.appendErr = func(ref restapi.ChannelRef, _ int) error {
			if strings.HasPrefix(ref.Pipe, "RUDDER_DISCARDS") {
				return errors.New("append refused")
			}
			return nil
		}
		m := newTestManagerV2(t, api, newWarehouse(), stats.NOP, nil)
		file, jobIDs := writeBatch(t, misfit("TRACKS", 1), misfit("PAGES", 2), tableEvent("SCREENS", 3))
		out := upload(m, file, jobIDs)
		require.ElementsMatch(t, []int64{1, 2}, out.FailedJobIDs)
		require.Equal(t, []int64{3}, out.ImportingJobIDs, "SCREENS had no discards")
		require.Empty(t, api.appendsOf("TRACKS"), "no rows sent for tables whose discards failed")
	})
}
