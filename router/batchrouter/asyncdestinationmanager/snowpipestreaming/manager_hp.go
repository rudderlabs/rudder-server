package snowpipestreaming

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/timeutil"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// versionHP is the [importInfo.Version] of imports created by [ManagerV2].
const versionHP = 2

type (
	// hpAPI is the part of the Snowpipe Streaming HP REST API that [ManagerV2] uses. See [restapi.Client].
	hpAPI interface {
		OpenChannel(ctx context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error)
		AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error)
		BulkChannelStatus(ctx context.Context, pipe restapi.PipeRef, channelNames []string) (map[string]restapi.ChannelStatus, error)
	}

	// hpChannel is an open channel, one per table. There is at most one append in flight per channel.
	hpChannel struct {
		ref restapi.ChannelRef
		// continuationToken is the latest token Snowflake returned for the channel. Appending with an older one
		// makes Snowflake drop the rows silently, so it is replaced after every successful call.
		continuationToken string
		// appendedOffset is the end offset of the last chunk Snowflake accepted since the channel was opened.
		// It is empty after an open, since opening a channel discards its uncommitted rows.
		appendedOffset string
		// committedOffset is the committed offset Snowflake last reported for the channel.
		committedOffset string
		// rowsErrorBaseline is the channel's cumulative rows_error_count when it was opened or last polled.
		rowsErrorBaseline int64
		// rejectedRows counts the rows Snowflake rejected since the last upload, with the end offset of the last append
		// that had errors. Errors can show up on a poll before the import commits, so they are kept until the next
		// batch is uploaded, and carried over when poll reopens the channel. Snowflake's message isn't kept: it can
		// quote the rejected values.
		rejectedRows       int64
		lastRejectedOffset string
		// isBroken is set when an append failed: the channel is reopened before its next append.
		isBroken bool
	}

	// hpCredentials identifies the Snowflake user an API client was built for.
	hpCredentials struct {
		account, user, role, privateKey, passphrase string
	}

	// ManagerV2 uploads to Snowpipe Streaming through Snowflake's high-performance (HP) REST API, without snowpipe-clients.
	//
	// Compared to the classic [Manager], it owns the table schema (HP doesn't return it), validates and creates columns
	// before sending (HP silently drops unknown fields), sends JSON values natively, and treats an empty committed offset
	// as "nothing committed yet". Offsets are job IDs: rows are sent in job ID order, split in chunks of at most 4 MB
	// compressed, each chunk's end offset being its last job ID.
	ManagerV2 struct {
		base         *Manager // shared helpers: reading the batch file, discards, abort and fail outputs
		logger       logger.Logger
		statsFactory stats.Stats
		destination  *backendconfig.DestinationT
		now          func() time.Time
		channelName  string // <destinationID>-<instanceID>: each pod writes only its own channels
		maxChunkRows int    // rows per chunk at most, 0 for no limit; set by tests only

		// newAPI builds the REST client for the destination's credentials.
		newAPI func(creds hpCredentials) (hpAPI, error)
		// newSession opens a session for running SQL in the given namespace.
		newSession func(destConf *destConfig) warehouseSession

		// state holds the destination's open channels and the polling state of its batch. It outlives the manager,
		// which batchrouter rebuilds whenever the destination's config changes, so that imports in flight keep their
		// channel's state across a rebuild. Its mutex serialises Upload and Poll, including across an old and a new
		// manager of the same destination.
		state    *hpState
		api      hpAPI
		apiCreds hpCredentials
		schemas  hpSchemas

		config struct {
			schemaCacheTTL     config.ValueLoader[time.Duration] // cached table schemas are read again after this long
			compressionLevel   config.ValueLoader[string]        // zstd level of the chunks: fastest, default, better or best
			sessionIdleTimeout config.ValueLoader[time.Duration] // an SQL session unused for this long is closed; 0 closes it after every upload
			sessionMaxAge      config.ValueLoader[time.Duration] // an SQL session opened this long ago is replaced at the next upload; 0 for no limit
			pollConcurrency    config.ValueLoader[int]           // concurrent channel status calls, then reopens, per poll
			pendingCommitWait  config.ValueLoader[time.Duration] // how long to wait for pending commits before a reopen; 0 disables
			pendingCommitPoll  config.ValueLoader[time.Duration] // how often the channel's status is read while waiting
			recoveryTimeout    config.ValueLoader[time.Duration] // how long one poll's recovery may wait for pending commits
			uploadConcurrency  config.ValueLoader[int]           // tables whose rows are appended at the same time per upload
			prepareConcurrency config.ValueLoader[int]           // tables prepared (schema, channel) at the same time per upload
			maxSQLConns        config.ValueLoader[int]           // connections of a destination's SQL session, at most
			maxRetries         int                               // retries of a retryable REST call
			retryWaitMin       time.Duration                     // minimum backoff between retries
			retryWaitMax       time.Duration                     // maximum backoff between retries
			timeout            time.Duration                     // timeout of a single REST call
			maxConnsPerHost    int                               // HTTP connections per Snowflake host
			stuckPipelineTime  config.ValueLoader[time.Duration] // polling longer than this fails the in-progress imports
		}

		stats hpStats

		invalidLevelMu     sync.Mutex
		invalidLevelWarned string // the invalid compression level last warned about
	}
)

// hpOpt configures a [ManagerV2].
type hpOpt func(*ManagerV2)

// withAPIFactory sets how the REST client is built for the destination's credentials.
func withAPIFactory(newAPI func(creds hpCredentials) (hpAPI, error)) hpOpt {
	return func(m *ManagerV2) {
		m.newAPI = newAPI
	}
}

// withWarehouseSession sets how a session for running SQL is opened.
func withWarehouseSession(newSession func(destConf *destConfig) warehouseSession) hpOpt {
	return func(m *ManagerV2) {
		m.newSession = newSession
	}
}

// withState sets the destination's channel state, which defaults to this process's state for the destination.
func withState(state *hpState) hpOpt {
	return func(m *ManagerV2) {
		m.state = state
	}
}

// withClock sets the clock.
func withClock(now func() time.Time) hpOpt {
	return func(m *ManagerV2) {
		m.now = now
	}
}

// withOneRowPerChunk sends each row in its own append, for tests that need several.
func withOneRowPerChunk() hpOpt {
	return func(m *ManagerV2) { m.maxChunkRows = 1 }
}

// NewV2 creates a [ManagerV2] for the destination. base provides the helpers shared with the classic path.
func NewV2(conf *config.Config, statsFactory stats.Stats, destination *backendconfig.DestinationT, base *Manager, opts ...hpOpt) *ManagerV2 {
	m := &ManagerV2{
		base:         base,
		logger:       base.logger.Withn(logger.NewIntField("version", versionHP)),
		statsFactory: statsFactory,
		destination:  destination,
		now:          timeutil.Now,
		channelName:  destination.ID + "-" + base.config.instanceID,
		state:        processHPStates.get(destination.ID),
		schemas:      hpSchemas{cache: make(map[string]cachedSchema), namespaces: make(map[string]time.Time)},
	}
	// An hour bounds how long values of a column dropped outside RudderStack are silently dropped; reading the schema on
	// every upload instead would add about a second to each and normalize every column again.
	m.config.schemaCacheTTL = conf.GetReloadableDurationVar(60, time.Minute, "SnowpipeStreaming.HP.schemaCacheTTL")
	m.config.compressionLevel = conf.GetReloadableStringVar(restapi.DefaultCompressionLevel.String(), "SnowpipeStreaming.HP.compressionLevel")
	m.config.sessionIdleTimeout = conf.GetReloadableDurationVar(5, time.Minute, "SnowpipeStreaming.HP.sessionIdleTimeout")
	m.config.sessionMaxAge = conf.GetReloadableDurationVar(60, time.Minute, "SnowpipeStreaming.HP.sessionMaxAge")
	m.config.pollConcurrency = conf.GetReloadableIntVar(16, 1, "SnowpipeStreaming.HP.pollConcurrency")
	// Reopening a channel discards its uncommitted rows, so Snowflake asks to wait for pending commits first. A commit
	// took about 9 s in the load test. 30 s is as long as Snowflake's HP SDK example waits for a commit
	// (https://github.com/snowflakedb/snowpipe-streaming-sdk-examples/blob/356f25406d395737e6a6cb816919ae4467689253/java-example/src/main/java/com/snowflake/example/NamedChannelQuickstart.java#L89-L91),
	// polled every second, as Snowflake's Java ingest SDK polls (Constants.COMMIT_RETRY_INTERVAL_IN_MS,
	// https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/utils/Constants.java#L69-L70).
	m.config.pendingCommitWait = conf.GetReloadableDurationVar(30, time.Second, "SnowpipeStreaming.HP.pendingCommitWait")
	m.config.pendingCommitPoll = conf.GetReloadableDurationVar(1, time.Second, "SnowpipeStreaming.HP.pendingCommitPollInterval")
	// Recovery holds the state lock: imports whose channels it has no time left to wait for stay in progress.
	m.config.recoveryTimeout = conf.GetReloadableDurationVar(60, time.Second, "SnowpipeStreaming.HP.recoveryTimeout")
	m.config.uploadConcurrency = conf.GetReloadableIntVar(8, 1, "SnowpipeStreaming.HP.uploadConcurrency")
	m.config.prepareConcurrency = conf.GetReloadableIntVar(16, 1, "SnowpipeStreaming.HP.prepareConcurrency")
	// Each connection of an SQL session logs in to Snowflake: tables prepared in parallel share a few rather than each
	// opening its own.
	m.config.maxSQLConns = conf.GetReloadableIntVar(4, 1, "SnowpipeStreaming.HP.maxOpenConns")
	// Retries are our own choice, shorter than the hour Snowflake's docs allow for: a failed upload's jobs go back to
	// the batch router, which retries them. Each request may take as long as Snowflake's Java ingest SDK allows, a
	// minute (HttpUtil, https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/utils/HttpUtil.java#L81-L82). The connection limit is ours.
	m.config.maxRetries = conf.GetIntVar(5, 1, "SnowpipeStreaming.HP.retryMax")
	m.config.retryWaitMin = conf.GetDurationVar(100, time.Millisecond, "SnowpipeStreaming.HP.retryWaitMin")
	m.config.retryWaitMax = conf.GetDurationVar(10, time.Second, "SnowpipeStreaming.HP.retryWaitMax")
	m.config.timeout = conf.GetDurationVar(60, time.Second, "SnowpipeStreaming.HP.timeout")
	m.config.maxConnsPerHost = conf.GetIntVar(16, 1, "SnowpipeStreaming.HP.maxHTTPConnections")
	m.config.stuckPipelineTime = base.config.stuckPipelineThreshold
	m.stats = newHPStats(statsFactory, destination)
	m.newAPI = m.newRESTClient
	m.newSession = m.newSQLSession
	for _, opt := range opts {
		opt(m)
	}
	return m
}

func (m *ManagerV2) newSQLSession(destConf *destConfig) warehouseSession {
	namespace := destConf.Namespace // the session outlives the upload's config
	return &sqlWarehouseSession{
		namespace: namespace,
		connect: func(ctx context.Context) (*snowflake.Snowflake, error) {
			return m.connectSnowflake(ctx, namespace)
		},
	}
}

func (m *ManagerV2) newRESTClient(creds hpCredentials) (hpAPI, error) {
	key, err := restapi.ParsePrivateKey(whutils.FormatPemContent(creds.privateKey), creds.passphrase)
	if err != nil {
		return nil, err
	}
	return restapi.New(
		restapi.Config{Account: creds.account, User: creds.user, Role: creds.role, PrivateKey: key},
		restapi.WithHTTPClient(&http.Client{
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				MaxConnsPerHost:     m.config.maxConnsPerHost,
				MaxIdleConnsPerHost: m.config.maxConnsPerHost,
				IdleConnTimeout:     90 * time.Second,
			},
			Timeout: m.config.timeout,
		}),
		restapi.WithRetries(m.config.maxRetries, m.config.retryWaitMin, m.config.retryWaitMax),
	)
}

// ensureAPI makes m.api the REST client for the destination's credentials, building a new one when they change.
func (m *ManagerV2) ensureAPI(destConf *destConfig) error {
	creds := hpCredentials{
		account:    destConf.Account,
		user:       destConf.User,
		role:       destConf.Role,
		privateKey: destConf.PrivateKey,
		passphrase: destConf.PrivateKeyPassphrase,
	}
	if m.api != nil && m.apiCreds == creds {
		return nil
	}
	api, err := m.newAPI(creds)
	if err != nil {
		return fmt.Errorf("creating snowflake client: %w", err)
	}
	m.api, m.apiCreds = api, creds
	// Channels belong to the account: a new key, user or role keeps writing to the same channels, but another
	// account has none of them. The same account spelt with another casing is the same account.
	if account := normalizeAccount(creds.account); m.state.account != account {
		clear(m.state.channels)
		m.state.account = account
	}
	return nil
}

func (m *ManagerV2) Transform(job *jobsdb.JobT) (string, error) {
	return m.base.Transform(job)
}

// connectSnowflake connects to Snowflake in the given namespace. It builds the Snowflake integration directly rather
// than through the warehouse manager factory, whose stats decorator hides the connection that SHOW COLUMNS needs.
func (m *ManagerV2) connectSnowflake(ctx context.Context, namespace string) (*snowflake.Snowflake, error) {
	sf := snowflake.New(m.base.appConfig, m.base.logger, m.statsFactory)
	sf.SetConnectionTimeout(whutils.GetConnectionTimeout(m.destination.DestinationDefinition.Name, m.destination.ID))
	modelWarehouse := whutils.ModelWarehouse{
		WorkspaceID: m.destination.WorkspaceID,
		Destination: *m.destination,
		Namespace:   namespace,
		Type:        m.destination.DestinationDefinition.Name,
		Identifier:  m.destination.WorkspaceID + ":" + m.destination.ID,
	}
	if err := sf.Setup(ctx, modelWarehouse, whutils.NewNoOpUploader()); err != nil {
		return nil, fmt.Errorf("setting up snowflake: %w", err)
	}
	sf.DB.SetMaxOpenConns(concurrencyLimit(m.config.maxSQLConns))
	return sf, nil
}

// concurrencyLimit returns a configured concurrency, at least 1: errgroup's limit of 0 would block every goroutine
// forever, and a negative one would lift the limit.
func concurrencyLimit(v config.ValueLoader[int]) int {
	return max(1, v.Load())
}

// State kept across managers of the destination: its channels, its batch's polling state and its SQL session.

// hpState is the per-destination state of the high-performance path that must survive the manager being rebuilt:
// which channels are open, their continuation tokens and the offsets appended on them. Losing it while an import is in
// flight would make poll treat rows still pending as lost, failing them and reopening their channel for nothing.
//
// The polling state of the batch is kept here too: a rebuild mid-batch must neither resolve again an import that was
// aborted for rows Snowflake rejected (its jobs would succeed) nor restart the stuck pipeline timer.
type hpState struct {
	mu       sync.Mutex
	account  string                    // the account the channels belong to
	channels map[channelKey]*hpChannel // by table and channel
	// polled holds the batch's imports that reached a terminal state, by table and channel, until all of them have.
	polled map[channelKey]*importInfo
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
		st = &hpState{channels: make(map[channelKey]*hpChannel), polled: make(map[channelKey]*importInfo)}
		s.byDestination[destinationID] = st
	}
	return st
}

// channelKey identifies a channel of the pod: the table it writes to, and its name.
type channelKey struct {
	table, channel string
}

// importKey is the channel an import was written to, which it is polled and recovered on.
func importKey(info *importInfo) channelKey {
	return channelKey{table: info.Table, channel: info.ChannelID}
}

// Upload: the batch's tables are prepared, their discards sent, then their rows appended.

// tableResult is the outcome of sending one table's events.
type tableResult struct {
	imported      *importInfo
	discards      *importInfo
	importingJobs []int64
	failedJobs    []int64
	failedReason  string
	abortedJobs   []int64
	abortReason   string
}

// abort adds aborted jobs, keeping the first reason.
func (r *tableResult) abort(jobIDs []int64, reason string) {
	r.abortedJobs = append(r.abortedJobs, jobIDs...)
	if r.abortReason == "" {
		r.abortReason = reason
	}
}

// uploadResult accumulates the outcome of an upload, table by table.
type uploadResult struct {
	out         common.AsyncUploadOutput
	importInfos []*importInfo
	discards    *importInfo // a single import for the discards of every table
}

func (u *uploadResult) add(res tableResult) {
	u.out.ImportingJobIDs = append(u.out.ImportingJobIDs, res.importingJobs...)
	if res.imported != nil {
		u.importInfos = append(u.importInfos, res.imported)
		u.setJobTable(res.importingJobs, res.imported.Table)
	}
	if res.discards != nil {
		if u.discards == nil {
			u.discards = res.discards
		} else {
			u.discards.Count += res.discards.Count
			u.discards.Offset = res.discards.Offset
		}
	}
	// The first reason of each is kept.
	u.out.FailedJobIDs = append(u.out.FailedJobIDs, res.failedJobs...)
	if u.out.FailedReason == "" && len(res.failedJobs) > 0 {
		u.out.FailedReason = res.failedReason
	}
	u.out.AbortJobIDs = append(u.out.AbortJobIDs, res.abortedJobs...)
	if u.out.AbortReason == "" && len(res.abortedJobs) > 0 {
		u.out.AbortReason = res.abortReason
	}
}

// setJobTable records each importing job's table, which the batch router stores in the job's importing status, so that
// GetUploadStats can map the job to its import without the job's payload.
func (u *uploadResult) setJobTable(jobIDs []int64, table string) {
	params, err := jsonrs.Marshal(jobImportingParameters{Table: table})
	if err != nil || len(jobIDs) == 0 {
		return // can't happen for a struct of one string; GetUploadStats falls back to the payload
	}
	if u.out.JobImportingParameters == nil {
		u.out.JobImportingParameters = make(map[int64]json.RawMessage)
	}
	for _, jobID := range jobIDs {
		u.out.JobImportingParameters[jobID] = params
	}
}

// output returns the upload's output, with the imports to poll as its importing parameters.
func (u *uploadResult) output(destinationID string) (common.AsyncUploadOutput, error) {
	importInfos := u.importInfos
	if u.discards != nil {
		importInfos = append(importInfos, u.discards)
	}
	if len(importInfos) > 0 {
		params, err := jsonrs.Marshal(common.ImportParameters{ImportId: importInfos, ImportCount: len(u.out.ImportingJobIDs)})
		if err != nil {
			return common.AsyncUploadOutput{}, fmt.Errorf("marshalling import id: %w", err)
		}
		u.out.ImportingParameters = json.RawMessage(params)
	}
	u.out.ImportingCount = len(u.out.ImportingJobIDs)
	u.out.FailedCount = len(u.out.FailedJobIDs)
	u.out.AbortCount = len(u.out.AbortJobIDs)
	u.out.DestinationID = destinationID
	return u.out, nil
}

// Upload sends the batch to Snowflake, one channel per table, and returns the jobs to poll:
//  1. The namespace's columns are read at once, when the cache is cold or expired.
//  2. Tables are prepared in parallel, prepareConcurrency at a time: missing tables and columns are created, discards
//     detected, channels opened. The schema cache and SQL session are locked; channels are recorded afterwards.
//  3. Channels are recorded, and every table's discards are sent together, in one stream of appends on the one
//     discards channel, before any rows.
//  4. Rows are appended in parallel, uploadConcurrency tables at a time, each table on its own channel.
func (m *ManagerV2) Upload(_ context.Context, asyncDest *common.AsyncUploadInput) common.AsyncUploadOutput {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	// batchrouter uploads only once the previous batch settled, so its rejections no longer matter. They are kept until
	// now rather than cleared when it settled, so that a poll repeated after that (e.g. when writing the jobs' statuses
	// failed) still aborts the imports with rejected rows.
	for _, ch := range m.state.channels {
		ch.rejectedRows, ch.lastRejectedOffset = 0, ""
	}
	// Likewise its polling state, which a poll that exited early (e.g. on an import ID it couldn't read) may have left:
	// a stale entry would pass the new batch's import of the same table as already settled.
	m.resetPolling()
	m.logger.Infon("Uploading data to snowpipe streaming destination")

	// Not the manager's context: cancelling requests in flight leaves their outcome unknown, causing duplicates on retry.
	// Request timeouts still bound every call.
	ctx := context.Background()

	var destConf destConfig
	if err := destConf.Decode(asyncDest.Destination.Config); err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("decoding destination config: %w", err).Error())
	}
	if err := m.ensureAPI(&destConf); err != nil {
		m.logger.Warnn("Failed to create snowflake client", obskit.Error(err))
		return m.abortJobs(asyncDest, err.Error())
	}
	events, err := m.readBatch(asyncDest.FileName, len(asyncDest.ImportingJobIDs))
	if err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("reading events from file: %w", err).Error())
	}

	session := m.acquireSession(ctx, &destConf)
	defer m.releaseSession(ctx, session) // before the state is unlocked

	infos := tablesToSend(events)
	m.readNamespace(ctx, session, destConf.Namespace, append(lo.Map(infos, func(info *uploadInfo, _ int) string { return info.tableName }), discardsTable()))

	var (
		result uploadResult
		ready  []*preparedTable
	)
	for _, prep := range m.prepareTables(ctx, session, &destConf, infos) {
		if prep.ch != nil || prep.chErr != nil {
			m.recordChannel(prep.info.tableName, m.channelName, prep.ch, prep.chErr)
		}
		if prep.failed != nil {
			result.add(*prep.failed)
			continue
		}
		ready = append(ready, prep)
	}
	ready = m.sendAllDiscards(ctx, session, &destConf, ready, &result)
	for _, sent := range m.sendRows(ctx, ready) {
		if sent.reopened != nil {
			m.recordChannel(sent.table, sent.reopened.ref.Channel, sent.reopened, nil)
		}
		result.add(sent.tableResult)
	}

	out, err := result.output(asyncDest.Destination.ID)
	if err != nil {
		return m.abortJobs(asyncDest, err.Error())
	}
	m.stats.jobs.importing.Count(out.ImportingCount)
	m.stats.jobs.failed.Count(out.FailedCount)
	m.stats.jobs.aborted.Count(out.AbortCount)
	m.logger.Infon("Uploaded data to snowpipe streaming destination",
		logger.NewIntField("importing", int64(out.ImportingCount)),
		logger.NewIntField("failed", int64(out.FailedCount)),
		logger.NewIntField("aborted", int64(out.AbortCount)),
	)
	return out
}

// hpEventLine is what is decoded of a line of the batch file at first: the event but for its data, which is kept as its
// JSON until it is decoded on its own (see [decodeData]). Its fields are those of [event], so that a line is read as the
// classic path reads it, or fails as it does.
type hpEventLine struct {
	Message struct {
		Metadata struct {
			Table   string            `json:"table"`
			Columns map[string]string `json:"columns"`
		} `json:"metadata"`
		Data json.RawMessage `json:"data"`
	} `json:"message"`
	Metadata struct {
		JobID int64 `json:"job_id"`
	}
}

// readBlockBytes is how much of the batch file is read at a time, and its lines decoded in parallel. A line longer than
// this is read whole all the same.
const readBlockBytes = 16 << 20

// readBatch reads the batch file's events, one per line, in their order, uuid_ts set to the time the batch was read.
// It reads the file a block at a time and decodes each block's lines in parallel, GOMAXPROCS at a time: decoding is
// most of the time it takes. Each line can be as long as the file: unlike the
// classic path, whose per-line limit (SnowpipeStreaming.maxBufferCapacity) fails the whole batch, a single large event
// never stops the others, an event too large for any request being aborted alone when its table is sent. A line that
// can't be decoded fails the whole batch, as on the classic path, but for a value of its data that can't be decoded,
// which aborts its event alone (see [decodeData]).
func (m *ManagerV2) readBatch(fileName string, eventsCount int) ([]*event, error) {
	file, err := os.Open(fileName)
	if err != nil {
		return nil, fmt.Errorf("opening file %s: %w", fileName, err)
	}
	defer func() { _ = file.Close() }()
	uuidTS := m.base.Now().Format(misc.RFC3339Milli)

	events := make([]*event, 0, eventsCount)
	decoders := make([]*lineDecoder, runtime.GOMAXPROCS(0))
	for i := range decoders {
		decoders[i] = &lineDecoder{uuidTS: uuidTS}
	}
	buf := make([]byte, readBlockBytes)
	pending := 0 // bytes of a line not read whole yet, at the start of buf
	for {
		n, readErr := io.ReadFull(file, buf[pending:])
		end := pending + n
		eof := errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF)
		if readErr != nil && !eof {
			return nil, fmt.Errorf("reading file %s: %w", fileName, readErr)
		}
		cut := end // the end of the last whole line
		if !eof {
			cut = bytes.LastIndexByte(buf[:end], '\n') + 1
			if cut == 0 { // a line longer than buf
				buf = append(buf[:end], make([]byte, len(buf))...)
				pending = end
				continue
			}
		}
		if events, err = decodeLines(events, buf[:cut], decoders); err != nil {
			return nil, err
		}
		if eof {
			return events, nil
		}
		pending = copy(buf, buf[cut:end])
	}
}

// decodeLines appends the events of the lines of block to events, in their order, decoding the lines in parallel, one
// part of the block per decoder.
func decodeLines(events []*event, block []byte, decoders []*lineDecoder) ([]*event, error) {
	parts := make([][]*event, len(decoders))
	var g errgroup.Group
	start := 0
	for i, d := range decoders {
		end := len(block)
		if i < len(decoders)-1 { // about an equal share of the block, to the end of a line
			end = max(start, len(block)*(i+1)/len(decoders))
			if j := bytes.IndexByte(block[end:], '\n'); j >= 0 {
				end += j + 1
			} else {
				end = len(block)
			}
		}
		part := block[start:end]
		start = end
		if len(part) == 0 {
			continue
		}
		g.Go(func() error {
			var err error
			parts[i], err = d.decodeAll(part)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	for _, part := range parts {
		events = append(events, part...)
	}
	return events, nil
}

// lineDecoder decodes lines of the batch file, one at a time.
type lineDecoder struct {
	line   hpEventLine
	uuidTS string // the time the batch was read, which uuid_ts is set to
}

// decodeAll decodes the lines of part, which ends with the end of a line, as a scanner of lines splits them: by \n, a
// \r before it dropped, the last line ending without one.
func (d *lineDecoder) decodeAll(part []byte) ([]*event, error) {
	events := make([]*event, 0, bytes.Count(part, []byte{'\n'})+1)
	for len(part) > 0 {
		line := part
		if i := bytes.IndexByte(part, '\n'); i >= 0 {
			line, part = part[:i], part[i+1:]
		} else {
			part = nil
		}
		line = bytes.TrimSuffix(line, []byte{'\r'})
		e, err := d.decode(line)
		if err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, nil
}

// decode decodes a line into an event, its data into Go values, and sets its uuid_ts. Data with a value that can't be
// decoded doesn't fail the batch: the event is aborted alone when its table is sent.
func (d *lineDecoder) decode(line []byte) (*event, error) {
	d.line.Message.Metadata.Table = ""
	d.line.Message.Metadata.Columns = nil         // kept by the event
	d.line.Message.Data = d.line.Message.Data[:0] // reused: only read until it is decoded
	d.line.Metadata.JobID = 0
	if err := jsonrs.Unmarshal(line, &d.line); err != nil {
		return nil, fmt.Errorf("decoding event: %w", err)
	}
	e := &event{}
	e.Message.Metadata.Table = d.line.Message.Metadata.Table
	e.Message.Metadata.Columns = d.line.Message.Metadata.Columns
	e.Metadata.JobID = d.line.Metadata.JobID
	if data := bytes.TrimSpace(d.line.Message.Data); len(data) > 0 && string(data) != "null" {
		if data[0] != '{' {
			return nil, fmt.Errorf("decoding event: %w", errDataNotObject)
		}
		e.Message.Data, e.dataErr = decodeData(data)
	}
	if e.dataErr == nil {
		if _, ok := e.Message.Metadata.Columns[whutils.ToProviderCase(whutils.SnowpipeStreaming, "uuid_ts")]; ok && e.Message.Data == nil {
			e.Message.Data = make(map[string]any, 1) // absent data, which uuid_ts is set in
		}
		e.setUUIDTimestamp(d.uuidTS)
	}
	return e, nil
}

// tablesToSend groups the events by table, in job ID order, so that each append's offsets are its first and last job
// ID. Each table is sent whole, however large, across as many appends as it needs: unlike the classic path, whose single
// insert per table is capped at SnowpipeStreaming.maxInsertRequestSizeBytes, nothing waits for the next batch. Tables
// come in ascending latest job ID, so that uploads are deterministic.
func tablesToSend(events []*event) []*uploadInfo {
	grouped := lo.GroupBy(events, func(e *event) string { return e.Message.Metadata.Table })
	for _, tableEvents := range grouped {
		slices.SortStableFunc(tableEvents, func(a, b *event) int { return cmp.Compare(a.Metadata.JobID, b.Metadata.JobID) })
	}
	infos := lo.MapToSlice(grouped, func(table string, tableEvents []*event) *uploadInfo {
		return &uploadInfo{
			tableName:    table,
			events:       tableEvents,
			jobIDs:       jobIDsOf(tableEvents),
			eventsSchema: schemaFromEvents(tableEvents),
			latestJobID:  tableEvents[len(tableEvents)-1].Metadata.JobID,
		}
	})
	slices.SortFunc(infos, func(a, b *uploadInfo) int { return cmp.Compare(a.latestJobID, b.latestJobID) })
	return infos
}

// sentRows is the outcome of appending one table's rows, and the channel reopened along the way, if any.
type sentRows struct {
	tableResult
	table    string
	reopened *hpChannel
}

// preparedTable is a table whose schema, discards and channel were prepared, or the reason it can't be sent.
type preparedTable struct {
	info     *uploadInfo
	log      func() logger.Logger // see [ManagerV2.tableLogger]
	discards []discardInfo
	existing *hpChannel // the table's channel before preparing, read before the tables are prepared in parallel
	ch       *hpChannel
	chErr    error // opening the channel failed: it is forgotten
	failed   *tableResult
}

// prepareTables prepares the tables in parallel, prepareConcurrency at a time, and returns them in their order.
// Each only reads the pod's channels; Upload records them afterwards with [ManagerV2.recordChannel].
func (m *ManagerV2) prepareTables(ctx context.Context, session warehouseSession, destConf *destConfig, infos []*uploadInfo) []*preparedTable {
	prepared := make([]*preparedTable, len(infos))
	for i, info := range infos {
		prepared[i] = &preparedTable{info: info, existing: m.state.channels[channelKey{table: info.tableName, channel: m.channelName}]}
	}
	var g errgroup.Group
	g.SetLimit(concurrencyLimit(m.config.prepareConcurrency))
	for _, prep := range prepared {
		g.Go(func() error {
			m.prepareTable(ctx, session, destConf, prep)
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: every outcome is in prepared
	return prepared
}

// tableLogger returns the table's logger, built on first use: most tables log once, when sent, and none while prepared.
func (m *ManagerV2) tableLogger(info *uploadInfo) func() logger.Logger {
	events, jobIDs := len(info.events), info.jobIDs // read now: the events are released while sending
	return sync.OnceValue(func() logger.Logger {
		return m.logger.Withn(
			append([]logger.Field{
				logger.NewStringField("table", info.tableName),
				logger.NewIntField("events", int64(events)),
			}, jobIDRangeFields(jobIDs)...)...,
		)
	})
}

// prepareTable makes sure the table has all the events' columns, detects their discards and opens the table's channel.
func (m *ManagerV2) prepareTable(ctx context.Context, session warehouseSession, destConf *destConfig, prep *preparedTable) {
	info := prep.info
	prep.log = m.tableLogger(info)
	schema, err := m.ensureSchema(ctx, session, destConf.Namespace, info.tableName, info.eventsSchema)
	if err != nil {
		res := failedTable(prep.log(), info, fmt.Errorf("preparing table %s: %w", info.tableName, err))
		prep.failed = &res
		return
	}
	prep.discards = m.prepareEvents(info, schema)
	prep.ch, prep.chErr = m.tableChannel(ctx, session, destConf, info.tableName, info.eventsSchema, prep.existing)
	if prep.chErr != nil {
		res := failedTable(prep.log(), info, prep.chErr) // the error names the table's pipe
		prep.failed = &res
	}
}

// sendAllDiscards sends every prepared table's discards together, before any rows: as on the classic path, if rows
// then fail, the retry duplicates discards rather than rows. The discards were detected in parallel while preparing;
// they share one discards channel, whose appends go one at a time, so one stream for all tables is the fastest way to
// send them. If it fails, the tables that had discards fail, never abort: the error is the discards table's, not their
// events'; the others are returned, ready to send.
func (m *ManagerV2) sendAllDiscards(ctx context.Context, session warehouseSession, destConf *destConfig, prepared []*preparedTable, result *uploadResult) []*preparedTable {
	var discards []discardInfo
	for _, prep := range prepared {
		discards = append(discards, prep.discards...)
	}
	if len(discards) == 0 {
		return prepared
	}
	imported, sent, err := m.sendDiscards(ctx, session, destConf, discards)
	if err != nil {
		return lo.Filter(prepared, func(prep *preparedTable, _ int) bool {
			if len(prep.discards) == 0 {
				return true
			}
			err := fmt.Errorf("sending discards for %s: %w", prep.info.tableName, err)
			warnAPIError(prep.log(), "Failed to send events", err)
			result.add(tableResult{failedJobs: prep.info.jobIDs, failedReason: err.Error()})
			return false
		})
	}
	if sent {
		result.add(tableResult{discards: imported})
	}
	return prepared
}

// sendRows appends each table's rows to its channel, up to uploadConcurrency tables at a time, and returns their
// outcomes in the tables' order. Each table only touches its own channel, so nothing is shared between them.
func (m *ManagerV2) sendRows(ctx context.Context, sends []*preparedTable) []sentRows {
	results := make([]sentRows, len(sends))
	var g errgroup.Group
	g.SetLimit(concurrencyLimit(m.config.uploadConcurrency))
	for i, send := range sends {
		g.Go(func() error {
			res, reopened := m.appendRows(ctx, send.ch, send.info.tableName, send.info.events, send.log)
			send.info.events = nil // each event was released as it was sent
			send.log().Infon("Sent events", logger.NewIntField("importing", int64(len(res.importingJobs))))
			results[i] = sentRows{tableResult: res, table: send.info.tableName, reopened: reopened}
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: every outcome is in results
	return results
}

// failedTable fails all of a table's jobs, or aborts them if retrying can't help.
func failedTable(log logger.Logger, info *uploadInfo, err error) tableResult {
	warnAPIError(log, "Failed to send events", err)
	if errors.Is(err, errAbort) {
		return tableResult{abortedJobs: info.jobIDs, abortReason: err.Error()}
	}
	return tableResult{failedJobs: info.jobIDs, failedReason: err.Error()}
}

// prepareEvents detects the values that don't match the table's columns, which it returns as discards, and prepares
// the other values for the high-performance architecture. Events whose data couldn't be decoded are left as they are:
// they are aborted when the table is sent.
func (m *ManagerV2) prepareEvents(info *uploadInfo, schema whutils.ModelTableSchema) []discardInfo {
	formattedTS := m.now().Format(misc.RFC3339Milli)
	var discards []discardInfo
	for _, e := range info.events {
		if e.dataErr != nil {
			continue
		}
		if e.Message.Data == nil && convertsColumns(e, schema) {
			e.Message.Data = make(map[string]any) // absent data, which converted values are set in
		}
		discards = append(discards, discardRecordsFromEvent(m.logger, e, schema, info.tableName, formattedTS, false)...)
		prepareValuesHP(e, schema)
	}
	return discards
}

// convertsColumns tells whether any of the event's columns has another type than the table's, whose value is converted.
func convertsColumns(e *event, schema whutils.ModelTableSchema) bool {
	for column, actual := range e.Message.Metadata.Columns {
		if expected, ok := schema[column]; ok && actual != expected {
			return true
		}
	}
	return false
}

// appendRows marshals the events into rows, one JSON object each, chunks them and appends each chunk as soon as it is
// complete, in order, its end offset being its last job ID. Only about one chunk's rows and body are held at a time,
// and each decoded event is released once marshalled, so a table's memory goes as it is sent rather than once it all
// is. Chunks are cut to fill a request at the compression ratio of the channel's last rows, then of the table's own.
//
// Events whose data couldn't be decoded, events that can't be marshalled, and rows too large for any request, are
// aborted. If an append fails, [ManagerV2.settleFailedAppend] decides which of the chunks sent stay importing. Nothing
// is sent after it and every later row fails, but the remaining events are still marshalled and chunked, so that those
// to abort are aborted rather than retried. The reopened channel is returned for the caller to record.
func (m *ManagerV2) appendRows(ctx context.Context, ch *hpChannel, table string, events []*event, log func() logger.Logger) (res tableResult, reopened *hpChannel) {
	var (
		jobIDs                   = make([]int64, 0, len(events)) // of each row, by row number
		handled                  int                             // rows passed to onChunk or onOversized
		sent                     []restapi.Chunk                 // the chunks appended, without their bodies
		appendErr                error
		oversized, unmarshalable []int64
		marshalErr               error
	)
	onChunk := func(chunk restapi.Chunk) {
		handled = chunk.Last + 1
		if appendErr != nil {
			res.failedJobs = append(res.failedJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		err := m.appendChunk(ctx, ch, chunk, jobIDs[chunk.First], jobIDs[chunk.Last])
		sent = append(sent, restapi.Chunk{First: chunk.First, Last: chunk.Last})
		if err == nil {
			res.importingJobs = append(res.importingJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		warnAPIError(log(), "Failed to append rows, reopening the channel", err, logger.NewIntField("chunk", int64(len(sent)-1)))
		appendErr = err
		res.importingJobs, res.failedJobs, reopened = m.settleFailedAppend(ctx, ch, table, sent, len(sent)-1, jobIDs, log())
		res.failedReason = err.Error()
	}
	stream := m.newStream(onChunk, func(row int) {
		handled = row + 1
		oversized = append(oversized, jobIDs[row])
	})
	for i, e := range events {
		events[i] = nil // the row holds everything that is sent
		if e.dataErr != nil {
			unmarshalable, marshalErr = append(unmarshalable, e.Metadata.JobID), e.dataErr
			continue
		}
		// The row's job ID is known before it is added: adding it may send it, if it is too large to wait for others.
		jobIDs = append(jobIDs, e.Metadata.JobID)
		if err := stream.AddJSON(e.Message.Data); err != nil {
			jobIDs = jobIDs[:len(jobIDs)-1]
			unmarshalable, marshalErr = append(unmarshalable, e.Metadata.JobID), err
		}
	}
	if err := stream.Flush(); err != nil { // the rows not chunked are retried
		res.failedJobs = append(res.failedJobs, jobIDs[handled:]...)
		res.failedReason = fmt.Sprintf("chunking rows: %v", err)
	}
	if len(oversized) > 0 {
		res.abort(oversized, "some events were aborted because they exceed the 4 MB request limit even when compressed")
	}
	if len(unmarshalable) > 0 {
		res.abort(unmarshalable, fmt.Sprintf("marshalling event: %v", marshalErr))
	}
	if n := len(res.importingJobs); n > 0 {
		res.imported = m.newImportInfo(ch, table, res.importingJobs[n-1], n)
	}
	return res, reopened
}

// newStream returns a stream compressing at the configured level.
func (m *ManagerV2) newStream(onChunk func(restapi.Chunk), onOversized func(row int)) *restapi.Stream {
	s := restapi.NewStream(m.compressionLevel(), onChunk, onOversized)
	s.MaxRows = m.maxChunkRows
	return s
}

// compressionLevel returns the configured compression level, or the default one if the configured name is none.
func (m *ManagerV2) compressionLevel() zstd.EncoderLevel {
	name := m.config.compressionLevel.Load()
	level, ok := restapi.CompressionLevel(name)
	if !ok {
		level = restapi.DefaultCompressionLevel
		m.warnInvalidLevel(name)
	}
	return level
}

// warnInvalidLevel warns that the configured compression level names no level, once per value rather than once per table.
func (m *ManagerV2) warnInvalidLevel(name string) {
	m.invalidLevelMu.Lock()
	defer m.invalidLevelMu.Unlock()
	if m.invalidLevelWarned == name {
		return
	}
	m.invalidLevelWarned = name
	m.logger.Warnn("Invalid SnowpipeStreaming.HP.compressionLevel, compressing at the default level instead",
		logger.NewStringField("compressionLevel", name),
		logger.NewStringField("defaultLevel", restapi.DefaultCompressionLevel.String()),
	)
}

// settleFailedAppend decides the outcome of the chunks sent once the chunk at index failed, the last of them, did.
//
// The failed append may still have reached Snowflake (e.g. its response was lost after the retries), and the chunks
// accepted before it aren't committed yet. Reopening the channel discards whatever isn't committed, so its committed
// offset then tells which chunks landed: those stay importing, every other one fails. If the channel can't be
// reopened, nothing is discarded and the failed chunk may still commit, so none of its jobs can be failed yet: every
// chunk sent, the failed one included, stays importing, the import ending at the failed chunk's end offset. Poll waits
// for the chunks accepted before it to commit (see [resolveImport]), then fails the import from there and reopens its
// channel, whose committed offset tells which of them landed.
//
// Snowflake reports the end offset of the last committed append, not the highest one, so a chunk landed only if the
// committed offset moved during this upload to its end offset, or to that of a later chunk sent before the failure.
// Comparing offsets for equality rather than order also holds when job IDs are below the channel's earlier committed
// offset, e.g. when they became visible late. When it can't tell, it fails the chunk: a retry may duplicate a row, but
// never loses one. The reopened channel is returned rather than recorded, as tables are sent in parallel.
func (m *ManagerV2) settleFailedAppend(ctx context.Context, ch *hpChannel, table string, chunks []restapi.Chunk, failed int, jobIDs []int64, log logger.Logger) (importing, failedJobs []int64, reopened *hpChannel) {
	// The append may have failed because the table was dropped or replaced: its columns are read again next time.
	m.forgetTableSchema(ch.ref.Schema, table)
	if failed > 0 {
		// The chunks accepted before the failure may still commit: wait for them, so the reopen doesn't discard them
		// only for them to be resent. The failed chunk's end is a target too: if it landed, so did they.
		m.awaitPendingCommits(ctx, ch.ref, []string{
			strconv.FormatInt(jobIDs[chunks[failed-1].Last], 10),
			strconv.FormatInt(jobIDs[chunks[failed].Last], 10),
		})
	}
	reopened, err := m.openChannel(ctx, ch.ref)
	if err != nil {
		warnAPIError(log, "Failed to reopen channel after a failed append, its rows are left for poll to settle", err)
		ch.isBroken = true
		return chunkJobIDs(chunks[:failed+1], jobIDs), nil, nil
	}

	landed := -1 // index of the last chunk known to have landed
	if committed := reopened.committedOffset; committed != ch.committedOffset {
		for i := failed; i >= 0; i-- {
			if strconv.FormatInt(jobIDs[chunks[i].Last], 10) == committed {
				landed = i
				break
			}
		}
	}
	return chunkJobIDs(chunks[:landed+1], jobIDs), chunkJobIDs(chunks[landed+1:], jobIDs), reopened
}

// chunkRows returns the job IDs of the rows in the chunk.
func chunkRows(c restapi.Chunk, jobIDs []int64) []int64 {
	return jobIDs[c.First : c.Last+1]
}

// newImportInfo returns the import of count rows appended to the channel, up to offset last.
func (m *ManagerV2) newImportInfo(ch *hpChannel, table string, last int64, count int) *importInfo {
	return &importInfo{
		ChannelID: ch.ref.Channel,
		Offset:    strconv.FormatInt(last, 10),
		Table:     table,
		Count:     count,
		Version:   versionHP,
		Schema:    ch.ref.Schema,
		Database:  ch.ref.Database,
	}
}

// chunkJobIDs returns the job IDs of the rows in the chunks.
func chunkJobIDs(chunks []restapi.Chunk, jobIDs []int64) []int64 {
	var ids []int64
	for _, c := range chunks {
		ids = append(ids, chunkRows(c, jobIDs)...)
	}
	return ids
}

// sendDiscards sends discarded values to the discards table, as one stream of appends on the discards channel.
//
// Discards aren't jobs: batchrouter maps imports back to jobs by table, and no job belongs to the discards table, so
// a discards import only tells Poll when the discards are committed. Its offsets are therefore the discards channel's
// own sequence, one per append, rather than job IDs. sent is false when every discard was too large to send: nothing
// was appended, so there is no import to poll.
func (m *ManagerV2) sendDiscards(ctx context.Context, session warehouseSession, destConf *destConfig, discards []discardInfo) (imported *importInfo, sent bool, err error) {
	table := discardsTable()
	if _, err := m.ensureSchema(ctx, session, destConf.Namespace, table, discardsSchema()); err != nil {
		return nil, false, fmt.Errorf("preparing discards table: %w", err)
	}
	ch, err := m.tableChannel(ctx, session, destConf, table, discardsSchema(), m.state.channels[channelKey{table: table, channel: m.channelName}])
	m.recordChannel(table, m.channelName, ch, err)
	if err != nil {
		return nil, false, fmt.Errorf("opening discards channel: %w", err)
	}
	rows := make([][]byte, 0, len(discards))
	for _, discard := range discards {
		b, err := jsonrs.Marshal(discardRowHPOf(discard))
		if err != nil {
			return nil, false, fmt.Errorf("marshalling discard: %w", err)
		}
		rows = append(rows, b)
	}
	var (
		chunks        []restapi.Chunk
		oversizedRows []int
	)
	stream := m.newStream(func(c restapi.Chunk) { chunks = append(chunks, c) }, func(row int) { oversizedRows = append(oversizedRows, row) })
	for _, row := range rows {
		stream.Add(row)
	}
	if err := stream.Flush(); err != nil {
		return nil, false, fmt.Errorf("chunking discards: %w", err)
	}
	if len(oversizedRows) > 0 {
		m.logger.Warnn("Dropping discards too large to send", logger.NewIntField("count", int64(len(oversizedRows))))
	}
	last := int64(0)
	for _, chunk := range chunks {
		offset := max(lastOffset(ch)+1, 1) // the channel's next offset: every append gets its own
		err := m.appendChunk(ctx, ch, chunk, offset, offset)
		if err != nil {
			ch.isBroken = true
			return nil, false, err
		}
		last = offset
	}
	count := len(discards) - len(oversizedRows)
	if count == 0 {
		return nil, false, nil
	}
	m.stats.discards.Count(count)
	return m.newImportInfo(ch, table, last, count), true, nil
}

func (m *ManagerV2) abortJobs(asyncDest *common.AsyncUploadInput, reason string) common.AsyncUploadOutput {
	m.stats.jobs.aborted.Count(len(asyncDest.ImportingJobIDs))
	return common.AsyncUploadOutput{
		AbortJobIDs:   asyncDest.ImportingJobIDs,
		AbortCount:    len(asyncDest.ImportingJobIDs),
		AbortReason:   reason,
		DestinationID: asyncDest.Destination.ID,
	}
}

// Channels: opening and appending.

// writesTo reports whether the channel writes to the given database and schema.
func (ch *hpChannel) writesTo(database, schema string) bool {
	return ch.ref.Database == database && ch.ref.Schema == schema
}

// tableChannel returns the table's existing channel if it is still usable, or opens one. A new column is accepted on an
// open channel, so unlike the classic path, adding columns never reopens it. It doesn't record the channel, so that
// tables can be prepared in parallel: see [ManagerV2.recordChannel].
func (m *ManagerV2) tableChannel(ctx context.Context, session warehouseSession, destConf *destConfig, table string, eventSchema whutils.ModelTableSchema, existing *hpChannel) (*hpChannel, error) {
	if existing != nil && !existing.isBroken && existing.writesTo(destConf.Database, destConf.Namespace) {
		return existing, nil
	}
	ref := restapi.ChannelRef{PipeRef: restapi.DefaultPipe(destConf.Database, destConf.Namespace, table), Channel: m.channelName}
	ch, err := m.openChannel(ctx, ref)
	if isTableGone(err) {
		// The table was dropped after its schema was cached: recreate it and try once more.
		m.logger.Infon("Table missing on channel open, recreating it", logger.NewStringField("table", table), obskit.Error(err))
		m.forgetTableSchema(destConf.Namespace, table)
		if _, err := m.ensureSchema(ctx, session, destConf.Namespace, table, eventSchema); err != nil {
			return nil, err
		}
		ch, err = m.openChannel(ctx, ref)
	}
	if err != nil {
		if isChannelOpenRefused(err) {
			return nil, fmt.Errorf("%w: %w", errAbort, err)
		}
		return nil, err
	}
	return ch, nil
}

// recordChannel keeps the table's channel of the given name in the pod state, or forgets it if it couldn't be opened.
func (m *ManagerV2) recordChannel(table, name string, ch *hpChannel, err error) {
	key := channelKey{table: table, channel: name}
	if err != nil || ch == nil {
		delete(m.state.channels, key)
		return
	}
	m.state.channels[key] = ch
}

// openChannel opens (or reopens) a channel. Reopening discards the channel's uncommitted rows.
func (m *ManagerV2) openChannel(ctx context.Context, ref restapi.ChannelRef) (*hpChannel, error) {
	defer m.stats.apiTimer("open_channel")()
	res, err := m.api.OpenChannel(ctx, ref)
	if err != nil {
		return nil, err
	}
	if !res.ChannelStatus.Healthy() {
		return nil, fmt.Errorf("channel %s opened with status %s", ref.Channel, res.ChannelStatus.ChannelStatusCode)
	}
	m.logger.Infon("Opened channel",
		logger.NewStringField("pipe", ref.Pipe),
		logger.NewStringField("channel", ref.Channel),
		logger.NewStringField("committedOffset", res.ChannelStatus.CommittedOffset()),
	)
	return &hpChannel{
		ref:               ref,
		continuationToken: res.NextContinuationToken,
		committedOffset:   res.ChannelStatus.CommittedOffset(),
		rowsErrorBaseline: res.ChannelStatus.RowsErrorCount,
	}, nil
}

// appendChunk appends one chunk and moves the channel to the continuation token Snowflake returned.
func (m *ManagerV2) appendChunk(ctx context.Context, ch *hpChannel, chunk restapi.Chunk, start, end int64) error {
	defer m.stats.apiTimer("append_rows")()
	m.stats.requestBodySize.Observe(float64(len(chunk.Body)))
	endOffset := strconv.FormatInt(end, 10)
	res, err := m.api.AppendRows(ctx, ch.ref, restapi.AppendRowsRequest{
		ContinuationToken: ch.continuationToken,
		StartOffsetToken:  strconv.FormatInt(start, 10),
		EndOffsetToken:    endOffset,
		Body:              chunk.Body,
		RawBytes:          chunk.RawBytes,
	})
	if err != nil {
		return err
	}
	ch.continuationToken = res.NextContinuationToken
	ch.appendedOffset = endOffset
	return nil
}

// lastOffset returns the highest offset known on the channel: appended in this process, or committed. MinInt64 if none.
func lastOffset(ch *hpChannel) int64 {
	last := int64(math.MinInt64)
	for _, o := range []string{ch.appendedOffset, ch.committedOffset} {
		if v, err := strconv.ParseInt(o, 10, 64); err == nil && v > last {
			last = v
		}
	}
	return last
}

// Poll: imports are resolved from their channels' offsets, and the channels of failed ones reopened.

// importState is the state of an import, derived from its channel's offsets.
type importState int

const (
	importInProgress importState = iota
	importCommitted
	importFailed
)

// resolveImport decides the state of an import from the channel's committed offset, the offset this process last
// appended on the channel (empty if unknown, e.g. after a restart or a reopen), and the import's expected (last)
// offset. Offsets are job IDs, and the jobs of a channel reach it in job ID order.
//
// Snowflake reports the end offset of the last committed append, so the import is committed when the committed offset
// is its own last offset, and still pending when this process appended up to it. It is pending too while rows of it
// this process appended aren't committed: the import's last append failed with an unknown outcome and its channel
// couldn't be reopened (see [ManagerV2.settleFailedAppend]). Once they are, that last append may or may not have
// landed, which only reopening the channel tells: the import fails from there, and is settled when poll reopens its
// channel. Otherwise its uncommitted rows are gone: the jobs up to the committed offset landed and the rest failed.
// A committed offset below the import's jobs, left by an earlier batch, means none of them landed; one above its last
// offset isn't the import's (its jobs' IDs started over, e.g. with a new jobs database), and none of them count as
// landed either. For a failed import, failed is the range of failed job IDs, or nil when all of the import's jobs
// failed. An empty committed offset (a fresh channel, or one whose table was replaced) is handled before parsing,
// never as a number.
func resolveImport(committed, appended, expected string) (state importState, failed *failedJobIds, err error) {
	expectedID, err := strconv.ParseInt(expected, 10, 64)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing expected offset %q: %w", expected, err)
	}
	switch {
	case committed == expected:
		return importCommitted, nil, nil
	case appended == expected:
		return importInProgress, nil, nil // appended in this process, not committed yet
	case appended != committed && appendedBelow(appended, expectedID):
		return importInProgress, nil, nil // rows of it appended in this process, not committed yet
	case committed == "":
		return importFailed, nil, fmt.Errorf("nothing committed on the channel and rows up to offset %d are no longer pending", expectedID)
	}
	committedID, err := strconv.ParseInt(committed, 10, 64)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing committed offset %q: %w", committed, err)
	}
	if committedID < expectedID {
		return importFailed, &failedJobIds{Start: committedID + 1, End: expectedID},
			fmt.Errorf("rows lost: committed offset %d, expected offset %d, no longer pending", committedID, expectedID)
	}
	return importFailed, nil, fmt.Errorf("none of the rows up to offset %d committed: the channel's committed offset %d is above it, and they are no longer pending", expectedID, committedID)
}

// appendedBelow reports whether the offset this process appended up to, other than the committed one, is below an
// import's expected offset: the import's last append failed after it (see [resolveImport]).
func appendedBelow(appended string, expectedID int64) bool {
	appendedID, err := strconv.ParseInt(appended, 10, 64)
	if err != nil {
		return false
	}
	return appendedID < expectedID
}

// Poll checks the imports against their channels' status. Imports that reached a terminal state are remembered until
// every import of the batch has, so later polls only check the rest. Channels of failed imports are reopened right
// away, which discards their uncommitted rows, so that the jobs failed here can't also be committed later.
func (m *ManagerV2) Poll(_ context.Context, pollInput common.AsyncPoll) common.PollStatusResponse {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	ctx := context.Background() // see Upload

	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(pollInput.ImportId), &infos); err != nil {
		m.logger.Errorn("Failed to unmarshal import id", obskit.Error(err))
		// Complete, like every other early exit: the batch is over, so its polling state must not leak into the next.
		m.resetPolling()
		return common.PollStatusResponse{
			StatusCode: http.StatusBadRequest,
			Complete:   true,
			HasFailed:  true,
			Error:      fmt.Errorf("unmarshalling import id: %w", err).Error(),
		}
	}

	// After a restart, Poll can run before any Upload: the client is built from the destination's config.
	var destConf destConfig
	if err := destConf.Decode(m.destination.Config); err != nil {
		return m.failAll(ctx, infos, fmt.Errorf("decoding destination config: %w", err))
	}
	if err := m.ensureAPI(&destConf); err != nil {
		return m.failAll(ctx, infos, err)
	}

	pending := make([]*importInfo, 0, len(infos))
	for _, info := range infos {
		// The import's channel is where the destination's config points: a database or namespace changed mid-batch
		// leaves the rows sent to the old one there, and the jobs are retried into the new one.
		info.Database, info.Schema = destConf.Database, destConf.Namespace
		if _, done := m.state.polled[importKey(info)]; done {
			continue
		}
		pending = append(pending, info)
	}
	inProgress := m.checkImports(ctx, destConf.Database, pending)
	if len(inProgress) > 0 {
		m.stats.pollingInProgress.Increment()
		if m.state.pollingStartTime.IsZero() {
			m.state.pollingStartTime = m.now()
			return common.PollStatusResponse{InProgress: true}
		}
		duration, threshold := m.now().Sub(m.state.pollingStartTime), m.config.stuckPipelineTime.Load()
		if duration <= threshold {
			return common.PollStatusResponse{InProgress: true}
		}
		m.logger.Warnn("Stuck snowpipe pipeline detected",
			logger.NewDurationField("duration", duration),
			logger.NewDurationField("threshold", threshold),
			logger.NewIntField("imports", int64(len(inProgress))),
		)
		for _, info := range inProgress {
			m.markFailed(info, nil, fmt.Sprintf("events still in progress after threshold: %s > %s", duration, threshold))
		}
	}

	return m.settle(ctx, destConf.Database, infos)
}

// settle reopens the channels of the batch's failed imports and reports the outcome of the batch, once every import
// reached a terminal state. An import whose channel couldn't be reopened is in progress again, and so is the batch:
// its rows may still commit, so failing its jobs could send them twice. The stuck pipeline timer starts then if it
// hadn't, so that it bounds how long that lasts (see [ManagerV2.recordReopening]).
func (m *ManagerV2) settle(ctx context.Context, database string, infos []*importInfo) common.PollStatusResponse {
	results := lo.Map(infos, func(info *importInfo, _ int) *importInfo { return m.state.polled[importKey(info)] })
	isFailed := func(info *importInfo, _ int) bool { return info.Failed }
	if deferred := m.recoverFailedImports(ctx, database, lo.Filter(results, isFailed)); len(deferred) > 0 {
		// Settled by the next poll, which reads their channels again. The other imports' outcomes are kept until then.
		for _, info := range deferred {
			clearFailure(info)
			delete(m.state.polled, importKey(info))
		}
		if m.state.pollingStartTime.IsZero() {
			m.state.pollingStartTime = m.now()
		}
		return common.PollStatusResponse{InProgress: true}
	}
	m.updateJobStatistics(results)
	m.resetPolling()
	// Filtered again: recovering a failed import can find it committed after all.
	return m.base.buildPollStatusResponse(results, lo.Filter(results, isFailed))
}

// statusResult is the status of an import's channel: nil if the channel (or its table) doesn't exist.
type statusResult struct {
	status *restapi.ChannelStatus
	err    error
}

// checkImports reads the status of each import's channel and records the imports that reached a terminal state.
// It returns the imports still in progress, including those whose status couldn't be read.
func (m *ManagerV2) checkImports(ctx context.Context, database string, infos []*importInfo) []*importInfo {
	statuses := m.fetchStatuses(ctx, database, infos)
	var inProgress []*importInfo
	for _, info := range infos {
		if m.resolve(info, statuses[info]) == importInProgress {
			inProgress = append(inProgress, info)
		}
	}
	return inProgress
}

// pipeImports are the imports written to the channels of one pipe.
type pipeImports struct {
	pipe     restapi.PipeRef
	channels []string // the imports' channels, each once
	imports  []*importInfo
}

// fetchStatuses reads the status of every import's channel, with one call per pipe for all of its channels, at most
// pollConcurrency pipes at a time.
func (m *ManagerV2) fetchStatuses(ctx context.Context, database string, infos []*importInfo) map[*importInfo]statusResult {
	var (
		byPipe = make(map[restapi.PipeRef]*pipeImports)
		pipes  []*pipeImports
	)
	for _, info := range infos {
		pipe := pipeOf(info, database)
		p, ok := byPipe[pipe]
		if !ok {
			p = &pipeImports{pipe: pipe}
			byPipe[pipe] = p
			pipes = append(pipes, p)
		}
		if !slices.Contains(p.channels, info.ChannelID) {
			p.channels = append(p.channels, info.ChannelID)
		}
		p.imports = append(p.imports, info)
	}

	var (
		mu       sync.Mutex
		statuses = make(map[*importInfo]statusResult, len(infos))
		g        errgroup.Group
	)
	g.SetLimit(concurrencyLimit(m.config.pollConcurrency))
	for _, p := range pipes {
		g.Go(func() error {
			found, err := m.channelStatuses(ctx, p.pipe, p.channels)
			mu.Lock()
			defer mu.Unlock()
			for _, info := range p.imports {
				res := statusResult{err: err} // a failed read leaves the pipe's imports in progress, without stopping the others
				if st, ok := found[info.ChannelID]; ok {
					res.status = &st
				}
				statuses[info] = res // no status when the channel isn't found
			}
			return nil
		})
	}
	_ = g.Wait()
	return statuses
}

// resolve decides the state of one import from its channel's status, recording it when it is terminal.
func (m *ManagerV2) resolve(info *importInfo, res statusResult) importState {
	log := m.logger.Withn(
		logger.NewStringField("table", info.Table),
		logger.NewStringField("channel", info.ChannelID),
		logger.NewStringField("expectedOffset", info.Offset),
	)
	clearFailure(info)

	switch {
	case res.err != nil:
		warnAPIError(log, "Failed to get channel status, polling again", res.err)
		return importInProgress
	case res.status == nil:
		// The channel, or its table, is gone: the table may have been recreated with other columns.
		m.forgetTableSchema(info.Schema, info.Table)
		m.stats.nullOffsetRecovery("channel_not_found").Increment()
		m.markFailed(info, nil, "channel not found")
		return importFailed
	case !res.status.Healthy():
		m.markFailed(info, nil, fmt.Sprintf("channel status is %s", res.status.ChannelStatusCode))
		return importFailed
	}

	committed, appended := res.status.CommittedOffset(), ""
	ch := m.channelFor(info)
	var rej rejection
	if ch != nil {
		m.recordRowErrors(log, ch, res.status)
		rej = ch.rejection()
		appended = ch.appendedOffset
		if committed == "" && ch.committedOffset != "" {
			// The channel lost its committed offset: its table was replaced, maybe with other columns.
			m.forgetTableSchema(info.Schema, info.Table)
		}
		ch.committedOffset = committed
	}
	// After a restart the channel's rejections since the upload are gone with the process: Snowflake only reports the
	// channel's running count, so rows it rejected in that window aren't told apart, and their jobs succeed.

	state, failedRange, err := resolveImport(committed, appended, info.Offset)
	switch state {
	case importCommitted:
		if m.abortIfRejected(log, rej, info) {
			return importFailed
		}
		m.state.polled[importKey(info)] = info
	case importFailed:
		branch := "lost"
		if committed == "" {
			branch = "empty_offset"
			// Nothing committed on a channel that had the import's rows: its table may have been replaced.
			m.forgetTableSchema(info.Schema, info.Table)
		}
		m.stats.nullOffsetRecovery(branch).Increment()
		log.Warnn("Import failed",
			logger.NewStringField("committedOffset", committed),
			logger.NewStringField("appendedOffset", appended),
			obskit.Error(err),
		)
		m.markFailed(info, failedRange, err.Error())
		m.abortIfRejectedCommitted(log, rej, info, failedRange)
	}
	return state
}

// channelStatuses returns the status of the given channels of a pipe, in one call. Channels that don't exist, or whose
// table doesn't, are absent.
func (m *ManagerV2) channelStatuses(ctx context.Context, pipe restapi.PipeRef, channels []string) (map[string]restapi.ChannelStatus, error) {
	defer m.stats.apiTimer("bulk_channel_status")()
	statuses, err := m.api.BulkChannelStatus(ctx, pipe, channels)
	if isTableGone(err) {
		// The table was dropped or replaced: rows not committed by then are gone, and waiting can't bring them back.
		// Snowflake may even have accepted appends for a moment after the drop without ever committing them.
		return map[string]restapi.ChannelStatus{}, nil
	}
	if err != nil {
		return nil, err
	}
	return statuses, nil
}

// pipeOf returns the pipe of an import's channel, in the database given if the import has none.
func pipeOf(info *importInfo, database string) restapi.PipeRef {
	return restapi.DefaultPipe(lo.CoalesceOrEmpty(info.Database, database), info.Schema, info.Table)
}

// channelFor returns the cached channel an import was written to, if this process still has it open.
func (m *ManagerV2) channelFor(info *importInfo) *hpChannel {
	ch, ok := m.state.channels[importKey(info)]
	if !ok || ch.ref.Channel != info.ChannelID || !ch.writesTo(lo.CoalesceOrEmpty(info.Database, ch.ref.Database), info.Schema) {
		return nil
	}
	return ch
}

// recordRowErrors reports the rows Snowflake skipped since the last poll. Skipped rows don't fail the import:
// Snowflake commits the other rows, so retrying would duplicate them. rows_error_count is cumulative per channel,
// so the delta since the channel was opened or last polled is reported, never a negative one.
func (m *ManagerV2) recordRowErrors(log logger.Logger, ch *hpChannel, status *restapi.ChannelStatus) {
	delta := status.RowsErrorCount - ch.rowsErrorBaseline
	ch.rowsErrorBaseline = status.RowsErrorCount
	if delta <= 0 {
		return
	}
	ch.rejectedRows += delta
	ch.lastRejectedOffset = lo.FromPtr(status.LastErrorOffsetUpperBound)
	m.stats.rowErrors.Count(int(delta))
	log.Warnn("Snowflake skipped rows",
		logger.NewIntField("rowErrors", delta),
		logger.NewStringField("lastErrorOffset", ch.lastRejectedOffset),
	)
	// Snowflake's message can quote the rejected values: debug level only, truncated, and never in a job's error.
	if message := lo.FromPtr(status.LastErrorMessage); message != "" {
		log.Debugn("Snowflake's last row error", logger.NewStringField("snowflakeMessage", restapi.TruncateMessage(message)))
	}
}

// rejection is what Snowflake reported rejecting on an import's channel since the import's upload: the number of rows,
// and the end offset of the last append with rejected rows.
type rejection struct {
	rows       int64
	lastOffset string
}

// rejection returns the rows Snowflake rejected on the channel since the last upload.
func (ch *hpChannel) rejection() rejection {
	return rejection{rows: ch.rejectedRows, lastOffset: ch.lastRejectedOffset}
}

// fromFirstJob starts the range of an import's aborted jobs at its first job, whatever its ID.
const fromFirstJob = math.MinInt64

// rejectedRange reports whether Snowflake rejected rows of the import, and which of its jobs to abort: nil for all of
// them. The channel's rejections are counted since the upload, and its jobs reach it in job ID order, so Snowflake's
// end offset of the last append with rejected rows tells which jobs to abort: the import's jobs up to it. Snowflake
// doesn't say which earlier appends had the others, so all of them are aborted; appends after it had none, and their
// jobs succeed. Discards are never aborted, as no job belongs to them.
func rejectedRange(rej rejection, info *importInfo) (rejected bool, aborted *failedJobIds) {
	if rej.rows <= 0 || info.Table == discardsTable() {
		return false, nil
	}
	upper, err := strconv.ParseInt(rej.lastOffset, 10, 64)
	if err != nil {
		return false, nil
	}
	last, err := strconv.ParseInt(info.Offset, 10, 64)
	if err != nil {
		return false, nil
	}
	switch {
	case upper > last:
		return false, nil
	case upper == last:
		return true, nil // every append
	default:
		return true, &failedJobIds{Start: fromFirstJob, End: upper}
	}
}

// committedRejectedRange reports whether Snowflake rejected rows of the committed part of a partly committed import,
// whose jobs in failed are lost, and which of the committed jobs to abort: those up to the last append with rejected
// rows, as in [rejectedRange]. When that append is one of the lost ones and more than one row was rejected, the
// committed appends may hold the others: all of them are aborted.
func committedRejectedRange(rej rejection, info *importInfo, failed *failedJobIds) (rejected bool, aborted *failedJobIds) {
	if failed == nil || rej.rows <= 0 || info.Table == discardsTable() {
		return false, nil
	}
	upper, err := strconv.ParseInt(rej.lastOffset, 10, 64)
	if err != nil {
		return false, nil
	}
	committed := failed.Start - 1
	switch {
	case upper <= committed:
		return true, &failedJobIds{Start: fromFirstJob, End: upper}
	case upper <= failed.End && rej.rows > 1:
		return true, &failedJobIds{Start: fromFirstJob, End: committed}
	default:
		return false, nil
	}
}

// abortIfRejected aborts the jobs of a committed import whose rows Snowflake rejected, and reports whether it did.
func (m *ManagerV2) abortIfRejected(log logger.Logger, rej rejection, info *importInfo) bool {
	rejected, aborted := rejectedRange(rej, info)
	if !rejected {
		return false
	}
	m.markAborted(info, aborted, rejectionReason(rej, info))
	m.countRejection(log, rej, info)
	return true
}

// abortIfRejectedCommitted aborts the jobs of a partly committed import whose rows Snowflake rejected, among those
// committed; the jobs in failed still fail, and are retried.
func (m *ManagerV2) abortIfRejectedCommitted(log logger.Logger, rej rejection, info *importInfo, failed *failedJobIds) {
	rejected, aborted := committedRejectedRange(rej, info, failed)
	if !rejected {
		return
	}
	reason := fmt.Sprintf("%s; rows from offset %d were not committed", rejectionReason(rej, info), failed.Start)
	info.Failed, info.Aborted, info.AbortedJobIds, info.FailedJobIds, info.Reason = true, true, aborted, failed, reason
	m.state.polled[importKey(info)] = info
	m.countRejection(log, rej, info)
}

// rejectionReason is the reason the jobs of an import with rows Snowflake rejected are aborted. Identifiers only:
// Snowflake's message can quote the rejected values (see recordRowErrors).
func rejectionReason(rej rejection, info *importInfo) string {
	return fmt.Sprintf("Snowflake rejected %d rows of the import into table %s on channel %s, the last one at or below offset %s",
		rej.rows, info.Table, info.ChannelID, rej.lastOffset)
}

func (m *ManagerV2) countRejection(log logger.Logger, rej rejection, info *importInfo) {
	// The aborted jobs are counted by GetUploadStats, which has them: the import holds only their range.
	fields := []logger.Field{logger.NewIntField("rejectedRows", rej.rows)}
	if info.AbortedJobIds != nil {
		fields = append(fields, logger.NewIntField("abortedUpToJobID", info.AbortedJobIds.End))
	}
	log.Warnn("Aborting jobs of an import with rows Snowflake rejected", fields...)
}

// markAborted aborts the import's jobs in the given range, or all of them if nil: they are reported as aborted, and
// not retried. The import's other jobs succeed, as their rows landed.
func (m *ManagerV2) markAborted(info *importInfo, aborted *failedJobIds, reason string) {
	info.Failed, info.Aborted, info.AbortedJobIds, info.FailedJobIds, info.Reason = true, true, aborted, nil, reason
	m.state.polled[importKey(info)] = info
}

func (m *ManagerV2) markFailed(info *importInfo, failedRange *failedJobIds, reason string) {
	info.Failed, info.FailedJobIds, info.Reason = true, failedRange, reason
	m.state.polled[importKey(info)] = info
}

// clearFailure resets an import's failure, before it is resolved again.
func clearFailure(info *importInfo) {
	info.Failed, info.Aborted, info.AbortedJobIds, info.FailedJobIds, info.Reason = false, false, nil, nil, ""
}

// resetPolling forgets the polling state of the batch, once all its imports reached a terminal state, and before a new
// batch is uploaded, in case a poll exited early. Rejections are kept until the next upload (see [ManagerV2.Upload]).
func (m *ManagerV2) resetPolling() {
	m.state.pollingStartTime = time.Time{}
	m.state.polled = make(map[channelKey]*importInfo)
}

// reopening is a channel that recoverFailedImports reopens, with the failed imports written to it, and the outcome.
type reopening struct {
	ref     restapi.ChannelRef
	table   string
	imports []*importInfo
	ch      *hpChannel
	err     error
	// lastStatus is the channel's last status read while waiting for pending commits, if any.
	lastStatus *restapi.ChannelStatus
	// skipped is set when the recovery ran out of time before the channel's turn: it wasn't reopened.
	skipped bool
}

// recoverFailedImports reopens the channels of failed imports. Reopening discards their uncommitted rows, so the failed
// jobs can't be committed after being retried. The committed offset at reopen is final: jobs at or below it are
// committed, and only the jobs above it fail. An import found committed is still aborted if Snowflake rejected rows of
// it, as recorded on the channel before the reopen.
//
// Each channel is reopened once, however many of the imports were written to it, and channels are reopened in
// parallel, pollConcurrency at a time: after a stuck batch, every table's channel is. The pod's channels are only
// updated afterwards, one channel at a time, in the order of the imports.
//
// It returns the imports it didn't settle, for the next poll to check and reopen again: those of a channel that
// couldn't be reopened (see [ManagerV2.recordReopening]), and those left when SnowpipeStreaming.HP.recoveryTimeout,
// which bounds the waits for pending commits overall, passed. Reopens already started aren't cancelled, as their
// outcome would be unknown.
func (m *ManagerV2) recoverFailedImports(ctx context.Context, database string, failed []*importInfo) (deferred []*importInfo) {
	reopenings := m.channelsToReopen(database, failed)
	budget, cancel := context.WithTimeout(ctx, m.config.recoveryTimeout.Load())
	defer cancel()
	var g errgroup.Group
	g.SetLimit(concurrencyLimit(m.config.pollConcurrency))
	for _, r := range reopenings {
		g.Go(func() error {
			select {
			case <-budget.Done(): // out of time before the channel's turn
				r.skipped = true
				return nil
			default:
			}
			// Rows of the imports may still commit, e.g. after a restart, when this process no longer knows what it
			// appended: wait for them, so the reopen doesn't discard rows about to land.
			r.lastStatus = m.awaitPendingCommits(budget, r.ref, pendingOffsets(r.imports))
			r.ch, r.err = m.openChannel(ctx, r.ref)
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: every outcome is in reopenings
	for _, r := range reopenings {
		if r.skipped {
			deferred = append(deferred, r.imports...)
			continue
		}
		if r.lastStatus != nil {
			m.recordPendingRejections(r, r.lastStatus)
		}
		if !m.recordReopening(r) {
			deferred = append(deferred, r.imports...)
		}
	}
	return deferred
}

// recordPendingRejections records the rows Snowflake rejected on a channel since it was last polled, from its status
// read before the reopen: the reopened channel counts from there, so they would otherwise be lost. Without the channel
// in this process, e.g. after a restart, there is no count to compare with: rows rejected in that window aren't told
// apart, and their jobs succeed.
func (m *ManagerV2) recordPendingRejections(r *reopening, status *restapi.ChannelStatus) {
	if previous := m.channelFor(r.imports[0]); previous != nil {
		m.recordRowErrors(m.logger.Withn(logger.NewStringField("table", r.table), logger.NewStringField("channel", r.ref.Channel)), previous, status)
	}
}

// pendingOffsets returns the committed offsets that would mean the imports' rows landed: each import's last offset.
func pendingOffsets(imports []*importInfo) []string {
	offsets := make([]string, 0, len(imports))
	for _, info := range imports {
		offsets = append(offsets, info.Offset)
	}
	return offsets
}

// awaitPendingCommits waits, before a channel is reopened, until its committed offset is one of the given offsets, or
// SnowpipeStreaming.HP.pendingCommitWait passes: reopening discards a channel's uncommitted rows, and Snowflake asks to
// wait for pending commits first. Without the wait, rows about to commit would be discarded and resent: nothing is
// lost or duplicated, but the work is done twice. It returns at once when the wait is disabled or nothing is given,
// and as soon as the channel is gone, unhealthy or its status can't be read. Its status is read at most every
// [minPendingCommitPoll], however short SnowpipeStreaming.HP.pendingCommitPollInterval is. It returns the channel's
// last status read, if any.
func (m *ManagerV2) awaitPendingCommits(ctx context.Context, ref restapi.ChannelRef, offsets []string) (last *restapi.ChannelStatus) {
	limit := m.config.pendingCommitWait.Load()
	if limit <= 0 || len(offsets) == 0 {
		return nil
	}
	start := time.Now()
	outcome := "timeout"
	defer func() { m.stats.pendingCommitWait(outcome).Since(start) }()
	interval := max(m.config.pendingCommitPoll.Load(), minPendingCommitPoll)
	for {
		statuses, err := m.channelStatuses(ctx, ref.PipeRef, []string{ref.Channel})
		if err != nil {
			outcome = "status_error"
			return last
		}
		status, ok := statuses[ref.Channel]
		if ok {
			last = &status
		}
		switch {
		case !ok:
			outcome = "channel_gone"
			return last
		case !status.Healthy():
			outcome = "unhealthy"
			return last
		case slices.Contains(offsets, status.CommittedOffset()):
			outcome = "committed"
			return last
		case time.Since(start)+interval > limit:
			return last
		}
		select {
		case <-ctx.Done():
			outcome = "cancelled"
			return last
		case <-time.After(interval):
		}
	}
}

// minPendingCommitPoll is the shortest interval between status reads while waiting for pending commits.
const minPendingCommitPoll = 100 * time.Millisecond

// channelsToReopen returns the channels of the failed imports to reopen, each once, in the order of the imports. The
// tables' columns are forgotten: their previous channels are invalid or gone, maybe with the tables themselves.
func (m *ManagerV2) channelsToReopen(database string, failed []*importInfo) []*reopening {
	var reopenings []*reopening
	byRef := make(map[restapi.ChannelRef]*reopening)
	for _, info := range failed {
		if info.Aborted && info.FailedJobIds == nil {
			continue // its rows committed: nothing to recover, and the abort stands
		}
		if info.settled {
			continue // settled by an earlier poll of the batch
		}
		m.forgetTableSchema(info.Schema, info.Table)
		ref := restapi.ChannelRef{PipeRef: pipeOf(info, database), Channel: info.ChannelID}
		r, ok := byRef[ref]
		if !ok {
			r = &reopening{ref: ref, table: info.Table}
			byRef[ref] = r
			reopenings = append(reopenings, r)
		}
		if !slices.Contains(r.imports, info) { // imports are polled by channel: one can be listed twice
			r.imports = append(r.imports, info)
		}
	}
	return reopenings
}

// recordReopening records a reopened channel in the pod state, settles each of its imports from the channel's
// committed offset, and reports whether it did. A channel that couldn't be reopened is forgotten, and its imports stay
// failed when:
//   - its table is gone, and so are its uncommitted rows;
//   - the batch has been polled for longer than twice the stuck pipeline threshold (see [ManagerV2.recoveryTimedOut]).
//
// Otherwise its uncommitted rows may still commit, so its imports aren't settled: they are in progress again, checked
// and reopened by the next poll, as failing their jobs now could send rows twice. That holds whatever the reopen
// failed with, a refused client (HTTP 400, 401 or 403) included: rows Snowflake accepted before still commit.
func (m *ManagerV2) recordReopening(r *reopening) bool {
	log := m.logger.Withn(logger.NewStringField("table", r.table), logger.NewStringField("channel", r.ref.Channel))
	if r.err != nil {
		warnAPIError(log, "Failed to reopen channel of failed import", r.err, logger.NewIntField("imports", int64(len(r.imports))))
		delete(m.state.channels, channelKey{table: r.table, channel: r.ref.Channel})
		if isTableGone(r.err) {
			return true
		}
		if m.recoveryTimedOut() {
			log.Warnn("Failing imports whose channel can't be reopened", obskit.Error(r.err))
			for _, info := range r.imports {
				info.settled = true
				info.Reason = fmt.Sprintf("%s; reopening channel %s of table %s: %v", info.Reason, r.ref.Channel, r.table, r.err)
			}
			return true
		}
		for _, info := range r.imports {
			clearFailure(info)
			delete(m.state.polled, importKey(info))
		}
		return false
	}
	previous := m.channelFor(r.imports[0])
	if previous != nil {
		// Reopening doesn't undo the rejections recorded on the channel it replaces.
		r.ch.rejectedRows, r.ch.lastRejectedOffset = previous.rejectedRows, previous.lastRejectedOffset
	}
	m.state.channels[channelKey{table: r.table, channel: r.ref.Channel}] = r.ch

	for _, info := range r.imports {
		info.settled = true
		state, failedRange, _ := resolveImport(r.ch.committedOffset, "", info.Offset)
		switch state {
		case importCommitted:
			clearFailure(info)
			if m.abortIfRejected(log, r.ch.rejection(), info) {
				continue
			}
			log.Infon("Import committed before its channel was reopened", logger.NewStringField("committedOffset", r.ch.committedOffset))
		case importFailed:
			info.Aborted, info.AbortedJobIds, info.FailedJobIds = false, nil, failedRange
			m.abortIfRejectedCommitted(log, r.ch.rejection(), info, failedRange)
		}
	}
	return true
}

// failAll fails every import of the batch not settled yet, when their channels' status can't be read at all. Their
// channels are reopened first, as for any failed import, with the client in use, if any. Without one (e.g. after a
// restart, with a config that can't be decoded or a key that can't be parsed), nothing can discard their uncommitted
// rows, so the batch stays in progress, until it has been polled for longer than twice the stuck pipeline threshold
// (see [ManagerV2.recoveryTimedOut]): the imports then fail without their channels being reopened, rather than
// blocking the destination forever.
func (m *ManagerV2) failAll(ctx context.Context, infos []*importInfo, err error) common.PollStatusResponse {
	if m.api == nil && !m.recoveryTimedOut() {
		m.logger.Warnn("Can't check or reopen the imports' channels, polling again", obskit.Error(err))
		if m.state.pollingStartTime.IsZero() {
			m.state.pollingStartTime = m.now()
		}
		return common.PollStatusResponse{InProgress: true}
	}
	m.logger.Warnn("Failing all imports", obskit.Error(err))
	for _, info := range infos {
		if _, done := m.state.polled[importKey(info)]; !done {
			m.markFailed(info, nil, err.Error())
		}
	}
	if m.api == nil {
		results := lo.Map(infos, func(info *importInfo, _ int) *importInfo { return m.state.polled[importKey(info)] })
		m.updateJobStatistics(results)
		m.resetPolling()
		return m.base.buildPollStatusResponse(results, lo.Filter(results, func(info *importInfo, _ int) bool { return info.Failed }))
	}
	return m.settle(ctx, "", infos) // each import records its database
}

// recoveryTimedOut reports whether the batch has been polled for longer than twice the stuck pipeline threshold: its
// failed imports are then settled even if their channels can't be reopened (see [ManagerV2.recordReopening]). Rows
// Snowflake accepted commit or are dropped within seconds, so by then none is left pending, and failing their jobs
// can't send rows twice; waiting longer would only block the destination.
func (m *ManagerV2) recoveryTimedOut() bool {
	start := m.state.pollingStartTime
	return !start.IsZero() && m.now().Sub(start) > 2*m.config.stuckPipelineTime.Load()
}

// updateJobStatistics counts the jobs of the batch's imports by outcome. Aborted imports are counted by
// [ManagerV2.GetUploadStats].
func (m *ManagerV2) updateJobStatistics(infos []*importInfo) {
	var succeeded, failed int
	for _, info := range infos {
		switch {
		case info.Aborted:
			// Counted by GetUploadStats, which has the jobs: the import holds only the range of its aborted ones.
		case info.Failed:
			failed += info.Count
		default:
			succeeded += info.Count
		}
	}
	m.stats.jobs.succeeded.Count(succeeded)
	m.stats.jobs.failed.Count(failed)
}

// GetUploadStats.

// jobTable returns the table a job was uploaded to: from its importing status, where the batch router stores the job's
// importing parameters, or from its payload for jobs uploaded before those were set.
func jobTable(job *jobsdb.JobT) string {
	if table := gjson.GetBytes(job.LastJobStatus.Parameters, "metadata.table"); table.Exists() {
		return table.String()
	}
	return gjson.GetBytes(job.EventPayload, "metadata.table").String()
}

// GetUploadStats maps the polled imports back to jobs, by table, as on the classic path, and reports the jobs of
// aborted imports (rows Snowflake rejected) as aborted: those within the import's aborted range, or all of them. Of
// the other jobs of an aborted import, those within its failed range, if any, fail; the rest succeed, as their rows
// landed.
func (m *ManagerV2) GetUploadStats(input common.GetUploadStatsInput) common.GetUploadStatsResponse {
	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(input.FailedJobParameters), &infos); err != nil {
		return m.base.GetUploadStats(input) // reports the error
	}
	aborted := make(map[string]*importInfo)
	for _, info := range infos {
		if info.Aborted {
			aborted[info.Table] = info
		}
	}
	if len(aborted) == 0 {
		return m.base.GetUploadStats(input)
	}
	within := func(job *jobsdb.JobT, r *failedJobIds) bool { return job.JobID >= r.Start && job.JobID <= r.End }
	var abortedJobs, failedJobs, landedJobs, otherJobs []*jobsdb.JobT
	for _, job := range input.ImportingList {
		info, ok := aborted[jobTable(job)]
		switch {
		case !ok:
			otherJobs = append(otherJobs, job)
		case info.AbortedJobIds == nil || within(job, info.AbortedJobIds):
			abortedJobs = append(abortedJobs, job)
		case info.FailedJobIds != nil && within(job, info.FailedJobIds):
			failedJobs = append(failedJobs, job)
		default:
			landedJobs = append(landedJobs, job)
		}
	}
	params, err := jsonrs.Marshal(lo.Filter(infos, func(info *importInfo, _ int) bool { return !info.Aborted }))
	if err != nil {
		return common.GetUploadStatsResponse{StatusCode: http.StatusInternalServerError, Error: fmt.Errorf("marshalling imports: %w", err).Error()}
	}
	// The classic path settles the other jobs, from the other imports.
	input.FailedJobParameters, input.ImportingList = string(params), otherJobs
	res := m.base.GetUploadStats(input)
	if res.StatusCode != http.StatusOK {
		return res
	}
	for _, job := range landedJobs {
		res.Metadata.SucceededKeys = append(res.Metadata.SucceededKeys, job.JobID)
	}
	if len(failedJobs) > 0 && res.Metadata.FailedReasons == nil {
		res.Metadata.FailedReasons = make(map[int64]string, len(failedJobs))
	}
	for _, job := range failedJobs {
		res.Metadata.FailedKeys = append(res.Metadata.FailedKeys, job.JobID)
		res.Metadata.FailedReasons[job.JobID] = aborted[jobTable(job)].Reason
	}
	res.Metadata.AbortedReasons = make(map[int64]string, len(abortedJobs))
	for _, job := range abortedJobs {
		res.Metadata.AbortedKeys = append(res.Metadata.AbortedKeys, job.JobID)
		res.Metadata.AbortedReasons[job.JobID] = aborted[jobTable(job)].Reason
	}
	// Poll counts the jobs of the other imports (see updateJobStatistics).
	m.stats.jobs.succeeded.Count(len(landedJobs))
	m.stats.jobs.failed.Count(len(failedJobs))
	m.stats.jobs.aborted.Count(len(abortedJobs))
	m.stats.abortedOnRejection.Count(len(abortedJobs))
	return res
}

// Helpers shared by Upload and Poll.

// normalizeAccount returns the account identifier as compared: Snowflake account identifiers are case-insensitive. The client is still given the account as configured: its hostname is case-insensitive, and
// its JWT issuer is upper-cased already.
func normalizeAccount(account string) string {
	return strings.ToUpper(strings.TrimSpace(account))
}

// warnAPIError logs a warning with the error, and Snowflake's message for it at debug level only: the message can quote
// rejected values, so it is never part of the error itself, which ends up in the jobs' errors (see [restapi.APIError]).
func warnAPIError(log logger.Logger, msg string, err error, fields ...logger.Field) {
	log.Warnn(msg, append(fields, obskit.Error(err))...)
	apiErr, ok := errors.AsType[*restapi.APIError](err)
	if !ok || apiErr.Message == "" {
		return
	}
	log.Debugn("Snowflake's error message",
		logger.NewIntField("statusCode", int64(apiErr.StatusCode)),
		logger.NewStringField("code", apiErr.Code),
		logger.NewStringField("requestId", apiErr.RequestID),
		logger.NewStringField("snowflakeMessage", apiErr.Message),
	)
}

// isChannelOpenRefused reports whether Snowflake refused to open a channel for a reason a retry can't fix, so that, as
// on the classic path, the jobs are aborted: the credentials or role (a 401 that persisted after the client refreshed
// its token, or a 403). Other errors, including other 400s and a table, schema or pipe still missing right after the
// table was recreated (it may take a moment to become visible), fail the jobs for a retry; the batch router's retry
// limit still aborts them if the error never clears.
func isChannelOpenRefused(err error) bool {
	apiErr, ok := errors.AsType[*restapi.APIError](err)
	if !ok {
		return false
	}
	switch apiErr.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return true
	}
	return false
}

// isTableGone reports whether Snowflake says the table, its default pipe or its schema no longer exists.
func isTableGone(err error) bool {
	apiErr, ok := errors.AsType[*restapi.APIError](err)
	if !ok {
		return false
	}
	switch apiErr.Code {
	case restapi.CodeTableDoesNotExist, restapi.CodePipeDoesNotExist, restapi.CodeSchemaDoesNotExist:
		return true
	}
	return false
}
