package snowpipestreaming

import (
	"context"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
)

// countedSessions opens sessions on a fake warehouse, recording each with the config it was opened for.
type countedSessions struct {
	wh       *fakeWarehouse
	mu       sync.Mutex
	sessions []*countedSession
}

type countedSession struct {
	*fakeWarehouse
	conf   destConfig
	closed atomic.Int32
}

func (c *countedSessions) open(conf *destConfig) warehouseSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := &countedSession{fakeWarehouse: c.wh, conf: *conf}
	c.sessions = append(c.sessions, s)
	return s
}

func (s *countedSession) Close(context.Context) { s.closed.Add(1) }

func (c *countedSessions) opened() []*countedSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*countedSession(nil), c.sessions...)
}

// uploadTo uploads one track event to the destination, with a table never seen before, so that the upload uses its SQL
// session, and checks that it went through.
func uploadTo(t *testing.T, m *ManagerV2, destination *backendconfig.DestinationT, table string, jobID int64) {
	t.Helper()
	e := tableEvent(table, jobID)
	file, jobIDs := writeBatch(t, e)
	out := m.Upload(context.Background(), &common.AsyncDestinationStruct{ImportingJobIDs: jobIDs, FileName: file, Count: 1, Destination: destination})
	require.Equal(t, jobIDs, out.ImportingJobIDs, out.FailedReason+out.AbortReason)
}

func newSessionTestManager(t *testing.T, sessions *countedSessions, state *hpState, conf *config.Config) *ManagerV2 {
	t.Helper()
	return newTestManagerV2(t, newFakeHP(), sessions.wh, stats.NOP, conf, withWarehouseSession(sessions.open), withState(state))
}

func TestSharedSession(t *testing.T) {
	t.Run("is reused across uploads", func(t *testing.T) {
		sessions := &countedSessions{wh: newFakeWarehouse()}
		m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil)
		uploadTo(t, m, testHPDestination, "TRACKS", 1)
		uploadTo(t, m, testHPDestination, "PAGES", 2)
		opened := sessions.opened()
		require.Len(t, opened, 1, "one session for both uploads")
		require.Zero(t, opened[0].closed.Load())
	})

	t.Run("is closed once idle, and opened again by the next upload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const idle = 5 * time.Minute
			sessions := &countedSessions{wh: newFakeWarehouse()}
			m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil)
			uploadTo(t, m, testHPDestination, "TRACKS", 1)

			time.Sleep(idle - time.Second)
			uploadTo(t, m, testHPDestination, "PAGES", 2) // a use restarts the idle time
			time.Sleep(idle - time.Second)
			synctest.Wait()
			require.Zero(t, sessions.opened()[0].closed.Load(), "not idle for long enough since its last use")

			time.Sleep(2 * time.Second)
			synctest.Wait()
			require.EqualValues(t, 1, sessions.opened()[0].closed.Load(), "closed once idle")
			m.state.mu.Lock()
			require.Nil(t, m.state.session)
			m.state.mu.Unlock()

			uploadTo(t, m, testHPDestination, "SCREENS", 3)
			require.Len(t, sessions.opened(), 2, "a new session once the idle one is closed")
		})
	})

	t.Run("is replaced once older than its max age, however busy", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sessions := &countedSessions{wh: newFakeWarehouse()}
			m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil) // 1h by default
			uploadTo(t, m, testHPDestination, "TRACKS", 1)

			// Uploads every 4 minutes never let the session go idle for 5.
			jobID := int64(2)
			for elapsed := 4 * time.Minute; elapsed < time.Hour; elapsed += 4 * time.Minute {
				time.Sleep(4 * time.Minute)
				uploadTo(t, m, testHPDestination, "T"+strconv.FormatInt(jobID, 10), jobID)
				jobID++
			}
			require.Len(t, sessions.opened(), 1, "reused while younger than an hour")

			time.Sleep(4 * time.Minute) // an hour and 4 minutes since it was opened
			uploadTo(t, m, testHPDestination, "PAGES", jobID)
			opened := sessions.opened()
			require.Len(t, opened, 2, "replaced at the first upload past its max age")
			require.EqualValues(t, 1, opened[0].closed.Load(), "the old session is closed")
			require.Zero(t, opened[1].closed.Load())
		})
	})

	t.Run("has no max age when it is zero", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			conf := config.New()
			conf.Set("SnowpipeStreaming.HP.sessionMaxAge", "0s")
			conf.Set("SnowpipeStreaming.HP.sessionIdleTimeout", "24h")
			sessions := &countedSessions{wh: newFakeWarehouse()}
			m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), conf)
			uploadTo(t, m, testHPDestination, "TRACKS", 1)
			time.Sleep(3 * time.Hour)
			uploadTo(t, m, testHPDestination, "PAGES", 2)
			require.Len(t, sessions.opened(), 1)
		})
	})

	t.Run("is closed after every upload when the idle timeout is zero", func(t *testing.T) {
		conf := config.New()
		conf.Set("SnowpipeStreaming.HP.sessionIdleTimeout", "0s")
		sessions := &countedSessions{wh: newFakeWarehouse()}
		m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), conf)
		uploadTo(t, m, testHPDestination, "TRACKS", 1)
		uploadTo(t, m, testHPDestination, "PAGES", 2)
		opened := sessions.opened()
		require.Len(t, opened, 2)
		require.EqualValues(t, 1, opened[0].closed.Load())
		require.EqualValues(t, 1, opened[1].closed.Load())
	})

	t.Run("isn't reused once the credentials change", func(t *testing.T) {
		sessions := &countedSessions{wh: newFakeWarehouse()}
		m := newSessionTestManager(t, sessions, newHPStates().get(testHPDestination.ID), nil)
		uploadTo(t, m, testHPDestination, "TRACKS", 1)

		rotated := *testHPDestination
		rotated.Config = maps.Clone(testHPDestination.Config)
		rotated.Config["privateKey"] = "a rotated key"
		uploadTo(t, m, &rotated, "PAGES", 2)

		opened := sessions.opened()
		require.Len(t, opened, 2, "a new session for the new credentials")
		require.EqualValues(t, 1, opened[0].closed.Load(), "the session with the old credentials is closed")
		require.Equal(t, "a rotated key", opened[1].conf.PrivateKey)
		require.Zero(t, opened[1].closed.Load())
	})

	t.Run("isn't reused by the manager batchrouter builds for a new config", func(t *testing.T) {
		sessions := &countedSessions{wh: newFakeWarehouse()}
		state := newHPStates().get(testHPDestination.ID)
		old := newSessionTestManager(t, sessions, state, nil)
		uploadTo(t, old, testHPDestination, "TRACKS", 1)

		rebuilt := newSessionTestManager(t, sessions, state, nil)
		uploadTo(t, rebuilt, testHPDestination, "PAGES", 2)

		opened := sessions.opened()
		require.Len(t, opened, 2, "the new manager opens its own session")
		require.EqualValues(t, 1, opened[0].closed.Load(), "the old manager's session is closed")
		require.Zero(t, opened[1].closed.Load())
	})
}
