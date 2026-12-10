package snowpipestreaming

import (
	"context"
	"sync"
	"time"
)

// hpState is the per-destination state of the high-performance path that must survive the manager being rebuilt:
// which channels are open, their continuation tokens and the offsets appended on them. Losing it while an import is in
// flight would make poll treat rows still pending as lost, failing them and reopening their channel for nothing.
//
// The polling state of the batch is kept here too: a rebuild mid-batch must neither resolve again an import that was
// aborted for rows Snowflake rejected (its jobs would succeed) nor restart the stuck pipeline timer.
type hpState struct {
	mu       sync.Mutex
	account  string                // the account the channels belong to
	channels map[string]*hpChannel // by table
	// polled holds the batch's imports that reached a terminal state, by table, until all of them have.
	polled map[string]*importInfo
	// pollingStartTime is when the batch was first found in progress, zero until then.
	pollingStartTime time.Time
	// session is the SQL session uploads share, nil when none is open. See [ManagerV2.acquireSession].
	session *sharedSession
}

// sharedSession is a SQL session kept open across uploads, so that each upload with a schema to read or change doesn't
// log in to Snowflake again. It is closed once idle for SnowpipeStreaming.HP.sessionIdleTimeout, and replaced once older
// than SnowpipeStreaming.HP.sessionMaxAge.
//
// The age limit is there because steady traffic never lets it go idle, and the driver doesn't guarantee the login
// lasts: gosnowflake renews an expired session token (390112) with the master token, but nothing renews the master
// token itself unless client_session_keep_alive is set, which the warehouse connection doesn't set. Once it expires,
// every query fails with an error that database/sql doesn't treat as a bad connection, so the pool would keep it.
type sharedSession struct {
	warehouseSession
	// owner and conf are what the session was opened for: it connects with the owner's destination, which batchrouter
	// replaces with a new manager whenever the destination's config changes, and in conf's database and namespace.
	owner *ManagerV2
	conf  destConfig
	// openedAt is when the session was created, for SnowpipeStreaming.HP.sessionMaxAge.
	openedAt time.Time
	// uses counts the uploads that acquired the session, so that an idle timer set before the last of them closes nothing.
	uses  int
	timer *time.Timer
}

// acquireSession returns the destination's open session for the upload, or opens one. A session opened by another
// manager, or for another config, is closed rather than reused: its credentials may be outdated. So is a session older
// than sessionMaxAge, whose login may be about to expire. The state must be locked, and stay locked until
// [ManagerV2.releaseSession].
func (m *ManagerV2) acquireSession(ctx context.Context, destConf *destConfig) *sharedSession {
	st := m.state
	now := m.now()
	if s := st.session; s != nil {
		if s.timer != nil {
			s.timer.Stop()
		}
		maxAge := m.config.sessionMaxAge.Load()
		tooOld := maxAge > 0 && now.Sub(s.openedAt) >= maxAge
		if s.owner == m && s.conf == *destConf && !tooOld {
			s.uses++
			return s
		}
		st.session = nil
		s.Close(ctx)
	}
	st.session = &sharedSession{warehouseSession: m.newSession(destConf), owner: m, conf: *destConf, openedAt: now, uses: 1}
	return st.session
}

// releaseSession keeps the session open once the upload is done, and closes it once idle for sessionIdleTimeout, or
// right away when that is not positive. The state must still be locked.
func (m *ManagerV2) releaseSession(ctx context.Context, s *sharedSession) {
	st := m.state
	if st.session != s {
		return // already replaced
	}
	idle := m.config.sessionIdleTimeout.Load()
	if idle <= 0 {
		st.session = nil
		s.Close(ctx)
		return
	}
	uses := s.uses
	s.timer = time.AfterFunc(idle, func() {
		st.mu.Lock()
		idle := st.session == s && s.uses == uses
		if idle {
			st.session = nil
		}
		st.mu.Unlock()
		if idle {
			// Unlocked: closing talks to Snowflake, and nothing else uses the session anymore.
			s.Close(context.Background())
		}
	})
}

// hpStates holds the state of every destination in this process.
type hpStates struct {
	mu            sync.Mutex
	byDestination map[string]*hpState // by destination ID
}

func newHPStates() *hpStates {
	return &hpStates{byDestination: make(map[string]*hpState)}
}

// processHPStates is the state of this process. A restart loses it, which poll handles by reopening channels.
var processHPStates = newHPStates()

func (s *hpStates) get(destinationID string) *hpState {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.byDestination[destinationID]
	if !ok {
		st = &hpState{channels: make(map[string]*hpChannel), polled: make(map[string]*importInfo)}
		s.byDestination[destinationID] = st
	}
	return st
}
