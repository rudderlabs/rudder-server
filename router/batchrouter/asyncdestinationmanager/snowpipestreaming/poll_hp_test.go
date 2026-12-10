package snowpipestreaming

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/stats"

	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
)

// reopenRecordingAPI wraps fakeHP to record the channels opened, and to hold each open until limit of them are in
// flight at once, or until a timeout: opened one at a time, each open would wait for the timeout.
type reopenRecordingAPI struct {
	*fakeHP
	limit   int
	timeout time.Duration
	// beforeOpen, if set, runs before each open, outside of the fake's lock.
	beforeOpen func(ref restapi.ChannelRef)

	mu          sync.Mutex
	opens       map[string]int // by pipe
	inFlight    int
	maxInFlight int
	full        chan struct{} // closed once limit opens are in flight
	isFull      bool
}

func newReopenRecordingAPI(api *fakeHP, limit int) *reopenRecordingAPI {
	return &reopenRecordingAPI{fakeHP: api, limit: limit, timeout: 5 * time.Second, opens: map[string]int{}, full: make(chan struct{})}
}

func (a *reopenRecordingAPI) OpenChannel(ctx context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error) {
	a.mu.Lock()
	a.opens[ref.Pipe]++
	a.inFlight++
	a.maxInFlight = max(a.maxInFlight, a.inFlight)
	if a.inFlight == a.limit && !a.isFull {
		a.isFull = true
		close(a.full)
	}
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.inFlight--
		a.mu.Unlock()
	}()

	select {
	case <-a.full:
	case <-time.After(a.timeout):
	}
	if a.beforeOpen != nil {
		a.beforeOpen(ref)
	}
	return a.fakeHP.OpenChannel(ctx, ref)
}

func TestManagerV2_recoverFailedImports(t *testing.T) {
	const (
		tables      = 12
		concurrency = 4
	)
	api, wh := newFakeHP(), newFakeWarehouse()
	conf := config.New()
	conf.Set("SnowpipeStreaming.HP.pollConcurrency", concurrency)
	var events []testEvent
	for i := range tables {
		events = append(events, tableEvent(fmt.Sprintf("T%02d", i), int64(i+1)))
	}
	file, jobIDs := writeBatch(t, events...)
	importID, infos := importIDOf(t, upload(newTestManagerV2(t, api, wh, stats.NOP, conf), file, jobIDs))
	require.Len(t, infos, tables)
	// The same import listed twice: its channel is still reopened once.
	var raw []map[string]any
	require.NoError(t, jsonrs.Unmarshal([]byte(importID), &raw))
	dup, err := jsonrs.Marshal(append(raw, raw[len(raw)-1]))
	require.NoError(t, err)

	// After a restart, with nothing committed, every import fails and its channel is reopened. Of the 12 tables:
	// T00-T03 can't be reopened; T04-T07 commit just before their reopen; T08-T11 have nothing committed.
	table := func(ref restapi.ChannelRef) string { return strings.TrimSuffix(ref.Pipe, "-STREAMING") }
	group := func(name string) int {
		var n int
		_, _ = fmt.Sscanf(name, "T%02d", &n)
		return n / 4
	}
	rec := newReopenRecordingAPI(api, concurrency)
	rec.beforeOpen = func(ref restapi.ChannelRef) {
		if group(table(ref)) == 1 {
			api.commitTable(table(ref), 1)
		}
	}
	api.openErr = func(ref restapi.ChannelRef) error {
		if group(table(ref)) == 0 {
			return errors.New("connection reset")
		}
		return nil
	}
	restarted := newTestManagerV2(t, nil, wh, stats.NOP, conf, withAPIFactory(func(hpCredentials) (hpAPI, error) { return rec, nil }))

	res := poll(restarted, string(dup))
	require.True(t, res.HasFailed)

	t.Run("each channel is reopened once, several at a time", func(t *testing.T) {
		require.Len(t, rec.opens, tables)
		for pipe, n := range rec.opens {
			require.Equal(t, 1, n, pipe)
		}
		require.Equal(t, concurrency, rec.maxInFlight, "up to pollConcurrency reopens at a time")
	})

	t.Run("each import is settled from its own channel's reopen", func(t *testing.T) {
		var polled []*importInfo
		require.NoError(t, jsonrs.Unmarshal([]byte(res.FailedJobParameters), &polled))
		require.Len(t, polled, tables+1)
		failed := lo.Filter(polled, func(info *importInfo, _ int) bool { return info.Failed })
		failedTables := lo.Uniq(lo.Map(failed, func(info *importInfo, _ int) string { return info.Table }))
		require.ElementsMatch(t, []string{"T00", "T01", "T02", "T03", "T08", "T09", "T10", "T11"}, failedTables,
			"imports committed before their reopen succeed")
		for _, info := range failed {
			require.Nil(t, info.FailedJobIds, "%s: nothing of it committed", info.Table)
		}
	})

	t.Run("channels reopened are kept; those that couldn't be are forgotten", func(t *testing.T) {
		kept := lo.Keys(restarted.state.channels)
		require.ElementsMatch(t, []string{"T04", "T05", "T06", "T07", "T08", "T09", "T10", "T11"}, kept)
		for name, ch := range restarted.state.channels {
			require.Equal(t, name+"-STREAMING", ch.ref.Pipe)
		}
	})
}

// TestManagerV2_recoverFailedImports_inheritsRejections checks that a channel reopened in parallel with others still
// carries the rejections recorded on the channel it replaces, and aborts the import they belong to.
func TestManagerV2_recoverFailedImports_inheritsRejections(t *testing.T) {
	api, wh := newFakeHP(), newFakeWarehouse()
	m := newTestManagerV2(t, api, wh, stats.NOP, nil)
	file, jobIDs := writeBatch(t, tableEvent("A", 1), tableEvent("B", 2))
	_, infos := importIDOf(t, upload(m, file, jobIDs))
	require.Len(t, infos, 2)

	// A's rows were rejected: recorded on its channel before the reopen. Both imports failed.
	m.state.channels["A"].rejectedRows, m.state.channels["A"].lastRejectedOffset = 1, "1"
	api.commit()
	for _, info := range infos {
		info.Failed = true
	}
	m.state.mu.Lock()
	m.recoverFailedImports(context.Background(), "DB", infos)
	m.state.mu.Unlock()

	byTable := lo.KeyBy(infos, func(info *importInfo) string { return info.Table })
	require.True(t, byTable["A"].Aborted, "committed, but with rejected rows")
	require.False(t, byTable["B"].Failed, "committed before the reopen")
	require.EqualValues(t, 1, m.state.channels["A"].rejectedRows, "the reopened channel inherits the rejections")
}

// TestManagerV2_Poll_staleBatchState checks that the polling state of a batch whose poll ended early never makes an
// import of the next batch look settled.
func TestManagerV2_Poll_staleBatchState(t *testing.T) {
	setup := func(t *testing.T) *ManagerV2 {
		t.Helper()
		api, wh := newFakeHP(), newFakeWarehouse()
		m := newTestManagerV2(t, api, wh, stats.NOP, nil)
		file, jobIDs := writeBatch(t, tableEvent("A", 1), tableEvent("B", 2))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		api.commitTable("A", 1)
		require.True(t, poll(m, importID).InProgress, "A committed, B not yet")
		require.Contains(t, m.state.polled, "A", "A is settled for this batch")
		return m
	}

	t.Run("a poll that can't read the import ID forgets the batch's polling state", func(t *testing.T) {
		m := setup(t)
		res := poll(m, "not json")
		require.True(t, res.Complete)
		require.True(t, res.HasFailed)
		require.Empty(t, m.state.polled)
		require.True(t, m.state.pollingStartTime.IsZero())
	})

	t.Run("the next batch's import of the same table isn't taken as committed", func(t *testing.T) {
		m := setup(t)
		poll(m, "not json") // the batch ends there

		file, jobIDs := writeBatch(t, tableEvent("A", 3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		res := poll(m, importID)
		require.True(t, res.InProgress, "A's new rows aren't committed yet")
		require.False(t, res.Complete)
	})

	t.Run("an upload starts with no polling state, however the previous batch's polls ended", func(t *testing.T) {
		m := setup(t)
		file, jobIDs := writeBatch(t, tableEvent("A", 3))
		importID, _ := importIDOf(t, upload(m, file, jobIDs))
		require.Empty(t, m.state.polled)
		require.True(t, m.state.pollingStartTime.IsZero())
		require.True(t, poll(m, importID).InProgress, "A's new rows aren't committed yet")
	})
}
