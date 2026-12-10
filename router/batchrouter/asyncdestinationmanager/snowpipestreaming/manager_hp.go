package snowpipestreaming

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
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
		// appendedAt is when the chunk ending at appendedOffset was accepted, to time its commit.
		appendedAt time.Time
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
		// chunkRatio is the compression ratio of the rows last sent on the channel, for the next upload's chunks to be
		// cut to fill a request from the first: see [restapi.WithRatio]. 0 until rows were sent.
		chunkRatio float64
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
			maxChunkRawBytes   config.ValueLoader[int]           // uncompressed bytes of a chunk, at most
			compressionLevel   config.ValueLoader[string]        // zstd level of the chunks: fastest, default, better or best
			encoderConcurrency config.ValueLoader[int]           // chunks compressed at once by the pod's shared zstd encoder
			sessionIdleTimeout config.ValueLoader[time.Duration] // an SQL session unused for this long is closed; 0 closes it after every upload
			sessionMaxAge      config.ValueLoader[time.Duration] // an SQL session opened this long ago is replaced at the next upload; 0 for no limit
			pollConcurrency    config.ValueLoader[int]           // concurrent channel status calls, then reopens, per poll
			uploadConcurrency  config.ValueLoader[int]           // tables whose rows are appended at the same time per upload
			prepareConcurrency config.ValueLoader[int]           // tables prepared (schema, channel) at the same time per upload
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

// withMaxChunkRawBytes sets the uncompressed size compressed per chunk attempt, normally set in MB by config.
func withMaxChunkRawBytes(n int) hpOpt {
	return func(m *ManagerV2) {
		m.config.maxChunkRawBytes = config.SingleValueLoader(n)
	}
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
	m.config.schemaCacheTTL = conf.GetReloadableDurationVar(720, time.Minute, "SnowpipeStreaming.HP.schemaCacheTTL")
	// Chunks are cut to compress to about 3.6 MB, 90% of the request limit, at the ratio measured on the table's rows:
	// 27 MB of realistic event rows, which compress to 0.134 of their size at the default level. A 16 MB bound held
	// them to 2.1 MB, for 70% more appends, which a table sends one at a time.
	m.config.maxChunkRawBytes = conf.GetReloadableIntVar(32, int(bytesize.MB), "SnowpipeStreaming.HP.maxChunkRawBytesInMB")
	m.config.compressionLevel = conf.GetReloadableStringVar(restapi.DefaultCompressionLevel.String(), "SnowpipeStreaming.HP.compressionLevel")
	m.config.encoderConcurrency = conf.GetReloadableIntVar(restapi.DefaultEncoderConcurrency, 1, "SnowpipeStreaming.HP.encoderConcurrency")
	m.config.sessionIdleTimeout = conf.GetReloadableDurationVar(5, time.Minute, "SnowpipeStreaming.HP.sessionIdleTimeout")
	m.config.sessionMaxAge = conf.GetReloadableDurationVar(60, time.Minute, "SnowpipeStreaming.HP.sessionMaxAge")
	m.config.pollConcurrency = conf.GetReloadableIntVar(16, 1, "SnowpipeStreaming.HP.pollConcurrency")
	m.config.uploadConcurrency = conf.GetReloadableIntVar(8, 1, "SnowpipeStreaming.HP.uploadConcurrency")
	m.config.prepareConcurrency = conf.GetReloadableIntVar(16, 1, "SnowpipeStreaming.HP.prepareConcurrency")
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
		database:  destConf.Database,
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
	return sf, nil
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
func (m *ManagerV2) Upload(_ context.Context, asyncDest *common.AsyncDestinationStruct) common.AsyncUploadOutput {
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
	start := time.Now()
	defer func() { m.stats.uploadStep("total").Since(start) }()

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
	steps := newStepTimer(m.stats.uploadStep)
	// Data isn't measured: only the classic path's request size limit needs it.
	events, err := m.base.readEvents(asyncDest.FileName, asyncDest.Count, wholeFileLines, false)
	if err != nil {
		return m.abortJobs(asyncDest, fmt.Errorf("reading events from file: %w", err).Error())
	}
	steps.done("read_events")

	session := m.acquireSession(ctx, &destConf)
	defer m.releaseSession(ctx, session) // before the state is unlocked

	infos := tablesToSend(events)
	m.stats.uploadTables.Observe(float64(len(infos)))
	steps.done("group_tables")
	m.readNamespace(ctx, session, destConf.Namespace, append(lo.Map(infos, func(info *uploadInfo, _ int) string { return info.tableName }), discardsTable()))
	steps.done("read_namespace")

	var (
		result uploadResult
		ready  []*preparedTable
	)
	for _, prep := range m.prepareTables(ctx, session, &destConf, infos) {
		if prep.ch != nil || prep.chErr != nil {
			m.recordChannel(prep.info.tableName, prep.ch, prep.chErr)
		}
		if prep.failed != nil {
			result.add(*prep.failed)
			continue
		}
		ready = append(ready, prep)
	}
	steps.done("prepare_tables")
	ready = m.sendAllDiscards(ctx, session, &destConf, ready, &result)
	steps.done("send_discards")
	for _, sent := range m.sendRows(ctx, ready) {
		if sent.reopened != nil {
			m.state.channels[sent.table] = sent.reopened
		}
		result.add(sent.tableResult)
	}
	steps.done("send_rows")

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

// wholeFileLines lets the batch file's lines be as long as the file itself. Unlike the classic path, whose per-line
// limit (SnowpipeStreaming.maxBufferCapacity) fails the whole batch, a single large event never stops the others: an
// event too large for any request is aborted alone when its table is sent.
func wholeFileLines(file *os.File) (int, error) {
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	return int(info.Size()) + 1, nil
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
		prepared[i] = &preparedTable{info: info, existing: m.state.channels[info.tableName]}
	}
	var g errgroup.Group
	g.SetLimit(m.config.prepareConcurrency.Load())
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
	steps := newStepTimer(m.stats.tableStep)
	schema, err := m.ensureSchema(ctx, session, destConf.Namespace, info.tableName, info.eventsSchema)
	steps.done("ensure_schema")
	if err != nil {
		res := failedTable(prep.log(), info, fmt.Errorf("preparing table %s: %w", info.tableName, err))
		prep.failed = &res
		return
	}
	prep.discards = m.prepareEvents(info, schema)
	steps.done("prepare_events")
	prep.ch, prep.chErr = m.tableChannel(ctx, session, destConf, info.tableName, info.eventsSchema, prep.existing)
	steps.done("channel")
	if prep.chErr != nil {
		res := failedTable(prep.log(), info, prep.chErr) // the error names the table's pipe
		prep.failed = &res
	}
}

// sendAllDiscards sends every prepared table's discards together, before any rows: as on the classic path, if rows
// then fail, the retry duplicates discards rather than rows. The discards were detected in parallel while preparing;
// they share one discards channel, whose appends go one at a time, so one stream for all tables is the fastest way to
// send them. If it fails, the tables that had discards fail; the others are returned, ready to send.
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
			result.add(failedTable(prep.log(), prep.info, fmt.Errorf("sending discards for %s: %w", prep.info.tableName, err)))
			return false
		})
	}
	if sent {
		result.add(tableResult{discards: imported})
	}
	return prepared
}

// sendRows appends each table's rows to its channel, up to uploadConcurrency tables at a time, and returns their
// outcomes in the tables' order. Each table only touches its own channel, so nothing is shared between them. Each
// table's likely duplicates are counted first, in parallel too.
func (m *ManagerV2) sendRows(ctx context.Context, sends []*preparedTable) []sentRows {
	results := make([]sentRows, len(sends))
	var (
		g           errgroup.Group
		mu          sync.Mutex
		slowest     time.Duration
		slowestRows int
	)
	g.SetLimit(m.config.uploadConcurrency.Load())
	for i, send := range sends {
		g.Go(func() error {
			start := time.Now()
			eventCount := len(send.info.events)
			m.countDuplicates(send.log, send.ch, send.info)
			res, reopened := m.appendRows(ctx, send.ch, send.info.tableName, send.info.events, send.log)
			send.info.events = nil // each event was released as it was sent
			if took := time.Since(start); took > 0 {
				mu.Lock()
				if took > slowest {
					slowest, slowestRows = took, eventCount
				}
				mu.Unlock()
			}
			send.log().Infon("Sent events", logger.NewIntField("importing", int64(len(res.importingJobs))))
			results[i] = sentRows{tableResult: res, table: send.info.tableName, reopened: reopened}
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: every outcome is in results
	if len(sends) > 0 {
		m.stats.slowestTable.SendTiming(slowest)
		m.stats.slowestTableRows.Observe(float64(slowestRows))
	}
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
// the other values for the high-performance architecture.
func (m *ManagerV2) prepareEvents(info *uploadInfo, schema whutils.ModelTableSchema) []discardInfo {
	formattedTS := m.now().Format(misc.RFC3339Milli)
	var discards []discardInfo
	for _, e := range info.events {
		discards = append(discards, discardRecordsFromEvent(m.logger, e, schema, info.tableName, formattedTS, false)...)
		prepareValuesHP(e, schema)
	}
	return discards
}

// appendRows marshals the events into rows, one JSON object each, chunks them and appends each chunk as soon as it is
// complete, in order, its end offset being its last job ID. Only about one chunk's rows and body are held at a time,
// and each decoded event is released once marshalled, so a table's memory goes as it is sent rather than once it all
// is. Chunks are cut to fill a request at the compression ratio of the channel's last rows, then of the table's own.
//
// Events that can't be marshalled, and rows too large for any request, are aborted. If an append fails,
// [ManagerV2.settleFailedAppend] decides which of the chunks sent stay importing. Nothing is sent after it and every
// later row fails, but the remaining events are still marshalled and chunked, so that those to abort are aborted rather
// than retried. The reopened channel is returned for the caller to record.
func (m *ManagerV2) appendRows(ctx context.Context, ch *hpChannel, table string, events []*event, log func() logger.Logger) (res tableResult, reopened *hpChannel) {
	var (
		jobIDs                   = make([]int64, 0, len(events)) // of each row, by row number
		sent                     []restapi.Chunk                 // the chunks appended, without their bodies
		appendErr                error
		unconfirmed              string
		chunks                   int
		oversized, unmarshalable []int64
		marshalErr               error
		appendTook               time.Duration
	)
	start := time.Now()
	onChunk := func(chunk restapi.Chunk) {
		chunks++
		defer restapi.ReleaseBody(chunk.Body) // reused only once no request reads it anymore, even a failed one
		if appendErr != nil {
			res.failedJobs = append(res.failedJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		appendStart := time.Now()
		err := m.appendChunk(ctx, ch, chunk.Body, jobIDs[chunk.First], jobIDs[chunk.Last])
		sent = append(sent, restapi.Chunk{First: chunk.First, Last: chunk.Last})
		if err == nil {
			appendTook += time.Since(appendStart)
			res.importingJobs = append(res.importingJobs, chunkRows(chunk, jobIDs)...)
			return
		}
		warnAPIError(log(), "Failed to append rows, reopening the channel", err, logger.NewIntField("chunk", int64(len(sent)-1)))
		appendErr = err
		res.importingJobs, res.failedJobs, reopened, unconfirmed = m.settleFailedAppend(ctx, ch, table, sent, len(sent)-1, jobIDs, log())
		res.failedReason = err.Error()
		appendTook += time.Since(appendStart)
	}
	stream := m.newChunker(ch.chunkRatio).Stream(onChunk, func(row int) { oversized = append(oversized, jobIDs[row]) })
	stream.ExpectRows(len(events))
	for i, e := range events {
		events[i] = nil // the row holds everything that is sent
		// The row's job ID is known before it is added: adding it may send it, if it is too large to wait for others.
		jobIDs = append(jobIDs, e.Metadata.JobID)
		if err := stream.AddJSON(e.Message.Data); err != nil {
			jobIDs = jobIDs[:len(jobIDs)-1]
			unmarshalable, marshalErr = append(unmarshalable, e.Metadata.JobID), err
		}
	}
	stream.Flush()
	ch.chunkRatio = stream.Ratio()
	if reopened != nil {
		reopened.chunkRatio = ch.chunkRatio
	}
	marshalTook := stream.EncodeTime()
	m.stats.tableStep("marshal").SendTiming(marshalTook)
	m.stats.tableStep("chunk").SendTiming(time.Since(start) - marshalTook - appendTook)
	m.stats.tableStep("append").SendTiming(appendTook)
	m.stats.tableChunks.Observe(float64(chunks))

	if len(oversized) > 0 {
		res.abort(oversized, "some events were aborted because they exceed the 4 MB request limit even when compressed")
	}
	if len(unmarshalable) > 0 {
		res.abort(unmarshalable, fmt.Sprintf("marshalling event: %v", marshalErr))
	}
	if n := len(res.importingJobs); n > 0 {
		res.imported = m.newImportInfo(ch, table, res.importingJobs[0], res.importingJobs[n-1], n)
		res.imported.UnconfirmedOffset = unconfirmed
	}
	return res, reopened
}

// newChunker returns a chunker of the configured chunk size, compression level and encoder concurrency, whose rows are
// expected to compress at the given ratio, 0 if unknown.
func (m *ManagerV2) newChunker(ratio float64) *restapi.Chunker {
	name := m.config.compressionLevel.Load()
	level, ok := restapi.CompressionLevel(name)
	if !ok {
		level = restapi.DefaultCompressionLevel
		m.warnInvalidLevel(name)
	}
	return restapi.NewChunker(m.config.maxChunkRawBytes.Load(),
		restapi.WithCompressionLevel(level),
		restapi.WithEncoderConcurrency(m.config.encoderConcurrency.Load()),
		restapi.WithRatio(ratio),
	)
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
// reopened, the chunks accepted so far stay importing for poll to confirm, and the rest fail. The failed chunk's end
// offset is then returned as unconfirmed: if it landed, the committed offset becomes it rather than the import's own,
// and it confirms the chunks before it too (see [importInfo.UnconfirmedOffset]).
//
// Snowflake reports the end offset of the last committed append, not the highest one, so a chunk landed only if the
// committed offset moved during this upload to its end offset, or to that of a later chunk sent before the failure.
// Comparing offsets for equality rather than order also holds when job IDs are below the channel's earlier committed
// offset, e.g. when they became visible late. When it can't tell, it fails the chunk: a retry may duplicate a row, but
// never loses one. The reopened channel is returned rather than recorded, as tables are sent in parallel.
func (m *ManagerV2) settleFailedAppend(ctx context.Context, ch *hpChannel, table string, chunks []restapi.Chunk, failed int, jobIDs []int64, log logger.Logger) (importing, failedJobs []int64, reopened *hpChannel, unconfirmed string) {
	// The append may have failed because the table was dropped or replaced: its columns are read again next time.
	m.forgetTableSchema(ch.ref.Schema, table)
	reopened, err := m.openChannel(ctx, ch.ref)
	if err != nil {
		warnAPIError(log, "Failed to reopen channel after a failed append", err)
		ch.isBroken = true
		unconfirmed = strconv.FormatInt(jobIDs[chunks[failed].Last], 10)
		return chunkJobIDs(chunks[:failed], jobIDs), chunkJobIDs(chunks[failed:], jobIDs), nil, unconfirmed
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
	return chunkJobIDs(chunks[:landed+1], jobIDs), chunkJobIDs(chunks[landed+1:], jobIDs), reopened, ""
}

// chunkRows returns the job IDs of the rows in the chunk.
func chunkRows(c restapi.Chunk, jobIDs []int64) []int64 {
	return jobIDs[c.First : c.Last+1]
}

// newImportInfo returns the import of count rows appended to the channel, from offset first to offset last, in the
// account of the current client.
func (m *ManagerV2) newImportInfo(ch *hpChannel, table string, first, last int64, count int) *importInfo {
	return &importInfo{
		ChannelID:   ch.ref.Channel,
		Offset:      strconv.FormatInt(last, 10),
		FirstOffset: strconv.FormatInt(first, 10),
		Table:       table,
		Count:       count,
		Version:     versionHP,
		Schema:      ch.ref.Schema,
		Database:    ch.ref.Database,
		Account:     normalizeAccount(m.apiCreds.account),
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
	ch, err := m.tableChannel(ctx, session, destConf, table, discardsSchema(), m.state.channels[table])
	m.recordChannel(table, ch, err)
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
	chunks, oversizedRows := m.newChunker(ch.chunkRatio).Chunk(rows)
	if len(oversizedRows) > 0 {
		m.logger.Warnn("Dropping discards too large to send", logger.NewIntField("count", int64(len(oversizedRows))))
	}
	first, last := int64(0), int64(0)
	for i, chunk := range chunks {
		offset := max(lastOffset(ch)+1, 1) // the channel's next offset: every append gets its own
		err := m.appendChunk(ctx, ch, chunk.Body, offset, offset)
		restapi.ReleaseBody(chunk.Body)
		if err != nil {
			ch.isBroken = true
			return nil, false, err
		}
		if i == 0 {
			first = offset
		}
		last = offset
	}
	count := len(discards) - len(oversizedRows)
	if count == 0 {
		return nil, false, nil
	}
	m.stats.discards.Count(count)
	return m.newImportInfo(ch, table, first, last, count), true, nil
}

// countDuplicates reports events that are likely duplicates, without dropping them: job IDs repeated in the batch,
// and job IDs at or below the channel's committed offset. A job ID below the committed offset doesn't prove that its
// row landed, so events are never skipped on this basis.
func (m *ManagerV2) countDuplicates(log func() logger.Logger, ch *hpChannel, info *uploadInfo) {
	if info.tableName == whutils.ToProviderCase(whutils.SnowpipeStreaming, whutils.UsersTable) {
		return
	}
	if n := duplicateIDs(info.events); n > 0 {
		log().Warnn("Duplicate ids found in the events", logger.NewIntField("duplicateEvents", int64(n)), logger.NewStringField("reason", "batch"))
		m.stats.duplicateEventsInBatch.Count(n)
	}
	committed, err := strconv.ParseInt(ch.committedOffset, 10, 64)
	if err != nil {
		return // nothing committed yet
	}
	n := lo.CountBy(info.events, func(e *event) bool { return e.Metadata.JobID >= 0 && e.Metadata.JobID <= committed })
	if n > 0 {
		log().Warnn("Duplicate ids found in the events", logger.NewIntField("duplicateEvents", int64(n)), logger.NewStringField("reason", "offset"))
		m.stats.duplicateEventsDueToOffset.Count(n)
	}
}

// duplicateIDs counts the events whose id an earlier event of the table has, as [checkForDuplicateIDsInBatch] does, but
// with typed keys rather than any: ids are strings, bar the odd number or boolean. A JSON id, which only a json id
// column holds, is compared by its text, or not at all when it is native JSON; the classic path can't compare either.
func duplicateIDs(events []*event) (n int) {
	idColumn := whutils.ToProviderCase(whutils.SnowpipeStreaming, "id")
	var (
		strs   = make(map[string]struct{}, len(events))
		raws   = make(map[string]struct{})
		others = make(map[any]struct{})
	)
	for _, e := range events {
		id, ok := e.Message.Data[idColumn]
		if !ok {
			continue
		}
		var dup bool
		switch v := id.(type) {
		case string:
			dup = seenBefore(strs, v)
		case json.RawMessage:
			dup = seenBefore(raws, string(v))
		case nil, float64, bool, json.Number:
			dup = seenBefore(others, id)
		}
		if dup {
			n++
		}
	}
	return n
}

// seenBefore adds key to the set, and reports whether it was in it already.
func seenBefore[K comparable](set map[K]struct{}, key K) bool {
	if _, ok := set[key]; ok {
		return true
	}
	set[key] = struct{}{}
	return false
}

func (m *ManagerV2) abortJobs(asyncDest *common.AsyncDestinationStruct, reason string) common.AsyncUploadOutput {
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
		if isAuthError(err) {
			return nil, fmt.Errorf("%w: %w", errAbort, err)
		}
		return nil, err
	}
	if existing != nil {
		ch.chunkRatio = existing.chunkRatio // the table's rows are as compressible on the reopened channel
	}
	return ch, nil
}

// recordChannel keeps the table's channel in the pod state, or forgets it if it couldn't be opened.
func (m *ManagerV2) recordChannel(table string, ch *hpChannel, err error) {
	if err != nil || ch == nil {
		delete(m.state.channels, table)
		return
	}
	m.state.channels[table] = ch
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
func (m *ManagerV2) appendChunk(ctx context.Context, ch *hpChannel, body []byte, start, end int64) error {
	defer m.stats.apiTimer("append_rows")()
	m.stats.requestBodySize.Observe(float64(len(body)))
	endOffset := strconv.FormatInt(end, 10)
	res, err := m.api.AppendRows(ctx, ch.ref, restapi.AppendRowsRequest{
		ContinuationToken: ch.continuationToken,
		StartOffsetToken:  strconv.FormatInt(start, 10),
		EndOffsetToken:    endOffset,
		Body:              body,
	})
	if err != nil {
		return err
	}
	ch.continuationToken = res.NextContinuationToken
	ch.appendedOffset, ch.appendedAt = endOffset, time.Now()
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
// appended on the channel (empty if unknown, e.g. after a restart or a reopen), the import's first and expected
// (last) offsets, and its unconfirmed offset (see [importInfo.UnconfirmedOffset], empty if none).
//
// Snowflake reports the end offset of the last committed append, not the highest one, so offsets are compared for
// equality: the import is committed when the committed offset is its own last offset, or the end offset of the append
// that followed it with an unknown outcome, and still pending when this process appended up to it. Otherwise its
// uncommitted rows are gone. If the committed offset falls within the import's own range, the rows up to it landed
// and only the rest failed; otherwise, e.g. when the import's job IDs are below an offset the channel committed
// earlier, none of them landed. For a failed import, failed is the range of failed job IDs, or nil when all of the
// import's jobs failed. An empty committed offset (a fresh channel, or one whose table was replaced) is handled before
// parsing, never as a number.
func resolveImport(committed, appended, first, expected, unconfirmed string) (state importState, failed *failedJobIds, err error) {
	expectedID, err := strconv.ParseInt(expected, 10, 64)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing expected offset %q: %w", expected, err)
	}
	switch {
	case committed == expected:
		return importCommitted, nil, nil
	case unconfirmed != "" && committed == unconfirmed:
		// The append after the import landed: it was sent on the same channel after the import's rows were accepted.
		return importCommitted, nil, nil
	case appended == expected:
		return importInProgress, nil, nil // appended in this process, not committed yet
	case committed == "":
		return importFailed, nil, fmt.Errorf("nothing committed on the channel and rows up to offset %d are no longer pending", expectedID)
	}
	committedID, err := strconv.ParseInt(committed, 10, 64)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing committed offset %q: %w", committed, err)
	}
	firstID, err := parseFirstOffset(first)
	if err != nil {
		return importFailed, nil, fmt.Errorf("parsing first offset %q: %w", first, err)
	}
	if committedID >= firstID && committedID < expectedID {
		return importFailed, &failedJobIds{Start: committedID + 1, End: expectedID},
			fmt.Errorf("rows lost: committed offset %d, expected offset %d, no longer pending", committedID, expectedID)
	}
	return importFailed, nil, fmt.Errorf("none of the rows from offset %s to %d committed: the channel's committed offset is %d, and they are no longer pending", first, expectedID, committedID)
}

// Poll checks the imports against their channels' status. Imports that reached a terminal state are remembered until
// every import of the batch has, so later polls only check the rest. Channels of failed imports are reopened right
// away, which discards their uncommitted rows, so that the jobs failed here can't also be committed later.
func (m *ManagerV2) Poll(_ context.Context, pollInput common.AsyncPoll) common.PollStatusResponse {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	ctx := context.Background() // see Upload
	start := time.Now()
	defer func() { m.stats.pollStep("total").Since(start) }()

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
		return m.failAll(infos, fmt.Errorf("decoding destination config: %w", err))
	}
	if err := m.ensureAPI(&destConf); err != nil {
		return m.failAll(infos, err)
	}

	pending := make([]*importInfo, 0, len(infos))
	for _, info := range infos {
		if _, done := m.state.polled[info.Table]; done {
			continue
		}
		if m.fromOtherAccount(info) {
			// Its channel is in the old account, where rows may still commit: the current account's channel of the same
			// name is another one, so it is neither checked nor reopened, and the jobs are retried.
			m.logger.Warnn("Failing an import written to another account",
				logger.NewStringField("table", info.Table),
				logger.NewStringField("channel", info.ChannelID),
			)
			m.markFailed(info, nil, "the destination's account changed while the import was in flight")
			continue
		}
		pending = append(pending, info)
	}
	m.stats.pollImports.Observe(float64(len(pending)))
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

	results := lo.Map(infos, func(info *importInfo, _ int) *importInfo { return m.state.polled[info.Table] })
	isFailed := func(info *importInfo, _ int) bool { return info.Failed }
	recoverStart := time.Now()
	m.recoverFailedImports(ctx, destConf.Database, lo.Filter(results, isFailed))
	m.stats.pollStep("recover_failed").Since(recoverStart)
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
	steps := newStepTimer(m.stats.pollStep)
	statuses := m.fetchStatuses(ctx, database, infos)
	steps.done("fetch_statuses")
	var inProgress []*importInfo
	for _, info := range infos {
		if m.resolve(info, statuses[info]) == importInProgress {
			inProgress = append(inProgress, info)
		}
	}
	steps.done("resolve")
	return inProgress
}

// fetchStatuses reads the status of every import's channel, at most pollConcurrency at a time.
func (m *ManagerV2) fetchStatuses(ctx context.Context, database string, infos []*importInfo) map[*importInfo]statusResult {
	var (
		mu       sync.Mutex
		statuses = make(map[*importInfo]statusResult, len(infos))
		g        errgroup.Group
	)
	g.SetLimit(m.config.pollConcurrency.Load())
	for _, info := range infos {
		g.Go(func() error {
			status, _, err := m.channelStatus(ctx, pipeOf(info, database), info.ChannelID) // nil when not found
			mu.Lock()
			statuses[info] = statusResult{status: status, err: err}
			mu.Unlock()
			return nil // a failed read leaves this import in progress, without stopping the others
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
	if ch != nil {
		m.recordRowErrors(log, ch, res.status)
		appended = ch.appendedOffset
		if committed == "" && ch.committedOffset != "" {
			// The channel lost its committed offset: its table was replaced, maybe with other columns.
			m.forgetTableSchema(info.Schema, info.Table)
		}
		ch.committedOffset = committed
	}

	state, failedRange, err := resolveImport(committed, appended, info.FirstOffset, info.Offset, info.UnconfirmedOffset)
	switch state {
	case importCommitted:
		if ch != nil && m.abortIfRejected(log, ch, info) {
			return importFailed
		}
		if ch != nil && ch.appendedOffset == info.Offset && !ch.appendedAt.IsZero() {
			m.stats.commitLatency.Since(ch.appendedAt)
		}
		m.state.polled[info.Table] = info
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
	}
	return state
}

// channelStatus returns the status of one channel; found is false if the channel or its table doesn't exist.
func (m *ManagerV2) channelStatus(ctx context.Context, pipe restapi.PipeRef, channel string) (status *restapi.ChannelStatus, found bool, err error) {
	defer m.stats.apiTimer("bulk_channel_status")() // the API's name: one channel is a bulk of one
	statuses, err := m.api.BulkChannelStatus(ctx, pipe, []string{channel})
	if isTableGone(err) {
		// The table was dropped or replaced: rows not committed by then are gone, and waiting can't bring them back.
		// Snowflake may even have accepted appends for a moment after the drop without ever committing them (verified).
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	st, ok := statuses[channel]
	if !ok {
		return nil, false, nil
	}
	return &st, true, nil
}

// pipeOf returns the pipe an import was written to. Imports from before the database was recorded use the current one.
func pipeOf(info *importInfo, database string) restapi.PipeRef {
	return restapi.DefaultPipe(lo.CoalesceOrEmpty(info.Database, database), info.Schema, info.Table)
}

// fromOtherAccount reports whether the import was written to an account other than the current client's. Imports from
// before the account was recorded are assumed to be from the current one. Accounts are compared case-insensitively,
// as Snowflake does, so that imports recorded with another casing still match.
func (m *ManagerV2) fromOtherAccount(info *importInfo) bool {
	return info.Account != "" && normalizeAccount(info.Account) != normalizeAccount(m.apiCreds.account)
}

// channelFor returns the cached channel an import was written to, if this process still has it open.
func (m *ManagerV2) channelFor(info *importInfo) *hpChannel {
	ch, ok := m.state.channels[info.Table]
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

// rejectedWithin reports whether Snowflake rejected rows of the import: the channel's last append with errors ends
// within the import's offsets. Discards are never aborted, as no job belongs to them.
func (m *ManagerV2) rejectedWithin(ch *hpChannel, info *importInfo) bool {
	if ch.rejectedRows == 0 || info.Table == discardsTable() {
		return false
	}
	upper, err := strconv.ParseInt(ch.lastRejectedOffset, 10, 64)
	if err != nil {
		return false
	}
	last, err := strconv.ParseInt(info.Offset, 10, 64)
	if err != nil {
		return false
	}
	first, err := parseFirstOffset(info.FirstOffset)
	if err != nil {
		return false
	}
	return upper >= first && upper <= last
}

// parseFirstOffset parses an import's [importInfo.FirstOffset]. Imports without one, from before it was recorded, may
// own any offset below their last one: MinInt64.
func parseFirstOffset(first string) (int64, error) {
	if first == "" {
		return math.MinInt64, nil
	}
	return strconv.ParseInt(first, 10, 64)
}

// abortIfRejected aborts a committed import if Snowflake rejected rows of it, and reports whether it did.
func (m *ManagerV2) abortIfRejected(log logger.Logger, ch *hpChannel, info *importInfo) bool {
	if !m.rejectedWithin(ch, info) {
		return false
	}
	// Identifiers only: Snowflake's message can quote the rejected values (see recordRowErrors).
	reason := fmt.Sprintf("Snowflake rejected %d rows of the import into table %s on channel %s, the last one at or below offset %s",
		ch.rejectedRows, info.Table, ch.ref.Channel, ch.lastRejectedOffset)
	log.Warnn("Aborting an import with rows Snowflake rejected", logger.NewIntField("rejectedRows", ch.rejectedRows))
	m.stats.abortedOnRejection.Count(info.Count)
	m.markAborted(info, reason)
	return true
}

// markAborted aborts all of the import's jobs: they are reported as aborted, and not retried.
func (m *ManagerV2) markAborted(info *importInfo, reason string) {
	info.Failed, info.Aborted, info.FailedJobIds, info.Reason = true, true, nil, reason
	m.state.polled[info.Table] = info
}

func (m *ManagerV2) markFailed(info *importInfo, failedRange *failedJobIds, reason string) {
	info.Failed, info.FailedJobIds, info.Reason = true, failedRange, reason
	m.state.polled[info.Table] = info
}

// clearFailure resets an import's failure, before it is resolved again.
func clearFailure(info *importInfo) {
	info.Failed, info.Aborted, info.FailedJobIds, info.Reason = false, false, nil, ""
}

// resetPolling forgets the polling state of the batch, once all its imports reached a terminal state, and before a new
// batch is uploaded, in case a poll exited early. Rejections are kept until the next upload (see [ManagerV2.Upload]).
func (m *ManagerV2) resetPolling() {
	m.state.pollingStartTime = time.Time{}
	m.state.polled = make(map[string]*importInfo)
}

// reopening is a channel that recoverFailedImports reopens, with the failed imports written to it, and the outcome.
type reopening struct {
	ref     restapi.ChannelRef
	table   string
	imports []*importInfo
	ch      *hpChannel
	err     error
}

// recoverFailedImports reopens the channels of failed imports. Reopening discards their uncommitted rows, so the failed
// jobs can't be committed after being retried. The committed offset at reopen is final: jobs at or below it are
// committed, and only the jobs above it fail. An import found committed is still aborted if Snowflake rejected rows of
// it, as recorded on the channel before the reopen.
//
// Each channel is reopened once, however many of the imports were written to it, and channels are reopened in
// parallel, pollConcurrency at a time: after a stuck batch, every table's channel is. The pod's channels are only
// updated afterwards, one channel at a time, in the order of the imports.
func (m *ManagerV2) recoverFailedImports(ctx context.Context, database string, failed []*importInfo) {
	reopenings := m.channelsToReopen(database, failed)
	var g errgroup.Group
	g.SetLimit(m.config.pollConcurrency.Load())
	for _, r := range reopenings {
		g.Go(func() error {
			r.ch, r.err = m.openChannel(ctx, r.ref)
			return nil
		})
	}
	_ = g.Wait() // the goroutines never fail: every outcome is in reopenings
	for _, r := range reopenings {
		m.recordReopening(r)
	}
}

// channelsToReopen returns the channels of the failed imports to reopen, each once, in the order of the imports. The
// tables' columns are forgotten: their previous channels are invalid or gone, maybe with the tables themselves.
func (m *ManagerV2) channelsToReopen(database string, failed []*importInfo) []*reopening {
	var reopenings []*reopening
	byRef := make(map[restapi.ChannelRef]*reopening)
	for _, info := range failed {
		if info.Aborted {
			continue // its rows committed: nothing to recover, and the abort stands
		}
		if m.fromOtherAccount(info) {
			continue // its channel is in the old account: nothing in the current one is touched
		}
		m.forgetTableSchema(info.Schema, info.Table)
		ref := restapi.ChannelRef{PipeRef: pipeOf(info, database), Channel: info.ChannelID}
		r, ok := byRef[ref]
		if !ok {
			r = &reopening{ref: ref, table: info.Table}
			byRef[ref] = r
			reopenings = append(reopenings, r)
		}
		if !slices.Contains(r.imports, info) { // imports are polled by table: one can be listed twice
			r.imports = append(r.imports, info)
		}
	}
	return reopenings
}

// recordReopening records a reopened channel in the pod state, and settles each of its imports from the channel's
// committed offset. A channel that couldn't be reopened is forgotten, and its imports stay failed.
func (m *ManagerV2) recordReopening(r *reopening) {
	log := m.logger.Withn(logger.NewStringField("table", r.table), logger.NewStringField("channel", r.ref.Channel))
	if r.err != nil {
		// The next upload reopens it. Until then nothing else is appended, so the outcome stands.
		warnAPIError(log, "Failed to reopen channel of failed import", r.err, logger.NewIntField("imports", int64(len(r.imports))))
		delete(m.state.channels, r.table)
		return
	}
	if previous := m.channelFor(r.imports[0]); previous != nil {
		// Reopening undoes neither the rejections recorded on the channel it replaces, nor how compressible the rows are.
		r.ch.rejectedRows, r.ch.lastRejectedOffset = previous.rejectedRows, previous.lastRejectedOffset
		r.ch.chunkRatio = previous.chunkRatio
	}
	m.state.channels[r.table] = r.ch

	for _, info := range r.imports {
		state, failedRange, _ := resolveImport(r.ch.committedOffset, "", info.FirstOffset, info.Offset, info.UnconfirmedOffset)
		switch state {
		case importCommitted:
			clearFailure(info)
			if m.abortIfRejected(log, r.ch, info) {
				continue
			}
			log.Infon("Import committed before its channel was reopened", logger.NewStringField("committedOffset", r.ch.committedOffset))
		case importFailed:
			info.FailedJobIds = failedRange
		}
	}
}

// failAll fails every import of the batch, when their channels can't be checked at all.
func (m *ManagerV2) failAll(infos []*importInfo, err error) common.PollStatusResponse {
	m.logger.Warnn("Failing all imports", obskit.Error(err))
	for _, info := range infos {
		info.Failed, info.FailedJobIds, info.Reason = true, nil, err.Error()
	}
	m.updateJobStatistics(infos)
	m.resetPolling()
	return m.base.buildPollStatusResponse(infos, infos)
}

func (m *ManagerV2) updateJobStatistics(infos []*importInfo) {
	var succeeded, failed, aborted int
	for _, info := range infos {
		switch {
		case info.Aborted:
			aborted += info.Count
		case info.Failed:
			failed += info.Count
		default:
			succeeded += info.Count
		}
	}
	m.stats.jobs.succeeded.Count(succeeded)
	m.stats.jobs.failed.Count(failed)
	m.stats.jobs.aborted.Count(aborted)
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
// aborted imports (rows Snowflake rejected) as aborted.
func (m *ManagerV2) GetUploadStats(input common.GetUploadStatsInput) common.GetUploadStatsResponse {
	var infos []*importInfo
	if err := jsonrs.Unmarshal([]byte(input.FailedJobParameters), &infos); err != nil {
		return m.base.GetUploadStats(input) // reports the error
	}
	aborted := make(map[string]*importInfo)
	others := lo.Filter(infos, func(info *importInfo, _ int) bool {
		if info.Aborted {
			aborted[info.Table] = info
		}
		return !info.Aborted
	})
	if len(aborted) == 0 {
		return m.base.GetUploadStats(input)
	}
	params, err := jsonrs.Marshal(others)
	if err != nil {
		return common.GetUploadStatsResponse{StatusCode: http.StatusInternalServerError, Error: fmt.Errorf("marshalling imports: %w", err).Error()}
	}
	input.FailedJobParameters = string(params)
	res := m.base.GetUploadStats(input)
	if res.StatusCode != http.StatusOK {
		return res
	}
	res.Metadata.AbortedReasons = make(map[int64]string)
	for _, job := range input.ImportingList {
		info, ok := aborted[jobTable(job)]
		if !ok {
			continue
		}
		res.Metadata.AbortedKeys = append(res.Metadata.AbortedKeys, job.JobID)
		res.Metadata.AbortedReasons[job.JobID] = info.Reason
	}
	return res
}

// Helpers shared by Upload and Poll.

// normalizeAccount returns the account identifier as compared and recorded on imports: Snowflake account identifiers
// are case-insensitive. The client is still given the account as configured: its hostname is case-insensitive, and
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

// isAuthError reports whether Snowflake refused the credentials, the role or the request itself. Retrying can't help,
// so, as on the classic path, the jobs are aborted.
func isAuthError(err error) bool {
	apiErr, ok := errors.AsType[*restapi.APIError](err)
	if !ok {
		return false
	}
	switch apiErr.StatusCode {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden:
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
