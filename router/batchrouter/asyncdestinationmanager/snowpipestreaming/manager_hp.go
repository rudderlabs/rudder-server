package snowpipestreaming

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	"github.com/rudderlabs/rudder-server/utils/timeutil"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const (
	versionHP       = 2
	idleConnTimeout = 90 * time.Second // as http.DefaultTransport
)

type hpAPI interface {
	OpenChannel(ctx context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error)
	AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error)
	BulkChannelStatus(ctx context.Context, pipe restapi.PipeRef, channelNames []string) (map[string]restapi.ChannelStatus, error)
	Authenticate(ctx context.Context) error
}

type hpCredentials struct {
	account, user, role, privateKey, passphrase string
}

// The default pipe matches columns by name and, without ENABLE_SCHEMA_EVOLUTION, drops unknown fields: columns are created before sending.
type ManagerV2 struct {
	base         *Manager
	logger       logger.Logger
	statsFactory stats.Stats
	destination  *backendconfig.DestinationT
	now          func() time.Time
	channelName  string // <destinationID>-<instanceID>: each pod writes only its own channels

	newAPI              func(creds hpCredentials) (hpAPI, error)
	newChunker          func(level zstd.EncoderLevel, onChunk func(restapi.Chunk), onOversized func(int)) (rowChunker, error)
	chunkRawBytes       func(ratio float64) int
	newWarehouseSession func(destConf *destConfig) warehouseSession

	// Unlocked: the batch router gives a manager one Upload or Poll at a time.
	state   *hpState
	api     hpAPI
	apiErr  error
	schemas hpSchemas

	config struct {
		schemaCacheTTL     config.ValueLoader[time.Duration]
		compressionLevel   config.ValueLoader[string]
		decodeConcurrency  config.ValueLoader[int]
		sessionIdleTimeout config.ValueLoader[time.Duration] // 0 closes it after every upload
		sessionMaxAge      config.ValueLoader[time.Duration] // 0 for no limit
		pollConcurrency    config.ValueLoader[int]
		pendingCommitWait  config.ValueLoader[time.Duration] // 0 disables
		pendingCommitPoll  config.ValueLoader[time.Duration]
		recoveryTimeout    config.ValueLoader[time.Duration]
		uploadConcurrency  config.ValueLoader[int]
		channelsPerTable   config.ValueLoader[int]
		prepareConcurrency config.ValueLoader[int]
		maxSQLConns        config.ValueLoader[int]
		maxRetries         int
		retryWaitMin       time.Duration
		retryWaitMax       time.Duration
		timeout            time.Duration
		maxConnsPerHost    int
		stuckPipelineTime  config.ValueLoader[time.Duration]
	}

	stats hpStats
}

// hpState is lost when the manager is rebuilt (restart or config change); poll recovers by reopening channels.
type hpState struct {
	channels         map[channelKey]*hpChannel // a table has one channel per lane
	polled           map[channelKey]*importInfo
	batches          int64
	pollingStartTime time.Time
	sessionMu        sync.Mutex // the idle timer closes the session from its own goroutine
	session          *sharedSession
}

type channelKey struct {
	table, channel string
}

type hpOpt func(*ManagerV2)

func newHPState() *hpState {
	return &hpState{channels: make(map[channelKey]*hpChannel), polled: make(map[channelKey]*importInfo)}
}

func importKey(info *importInfo) channelKey {
	return channelKey{table: info.Table, channel: info.ChannelID}
}

func NewV2(conf *config.Config, statsFactory stats.Stats, destination *backendconfig.DestinationT, base *Manager, opts ...hpOpt) *ManagerV2 {
	m := &ManagerV2{
		base:          base,
		logger:        base.logger.Withn(logger.NewIntField("version", versionHP)),
		statsFactory:  statsFactory,
		destination:   destination,
		now:           timeutil.Now,
		newChunker:    newStreamChunker,
		chunkRawBytes: restapi.ChunkRawBytes,
		channelName:   destination.ID + "-" + base.config.instanceID,
		state:         newHPState(),
		schemas:       hpSchemas{tables: make(map[tableKey]cachedSchema), namespaces: make(map[string]time.Time)},
	}
	// Bounds loss from columns dropped outside RudderStack; a schema read costs ~1 s per upload.
	m.config.schemaCacheTTL = conf.GetReloadableDurationVar(60, time.Minute, "SnowpipeStreaming.HP.schemaCacheTTL")
	m.config.compressionLevel = conf.GetReloadableStringVar(restapi.DefaultCompressionLevel.String(), "SnowpipeStreaming.HP.compressionLevel")
	// Per upload, and up to 16 destinations upload at once: each decoding chunk holds 4 MB and its events.
	m.config.decodeConcurrency = conf.GetReloadableIntVar(4, 1, "SnowpipeStreaming.HP.decodeConcurrency")
	m.config.sessionIdleTimeout = conf.GetReloadableDurationVar(5, time.Minute, "SnowpipeStreaming.HP.sessionIdleTimeout")
	m.config.sessionMaxAge = conf.GetReloadableDurationVar(60, time.Minute, "SnowpipeStreaming.HP.sessionMaxAge")
	m.config.pollConcurrency = conf.GetReloadableIntVar(16, 1, "SnowpipeStreaming.HP.pollConcurrency")
	m.config.uploadConcurrency = conf.GetReloadableIntVar(8, 1, "SnowpipeStreaming.HP.uploadConcurrency")
	m.config.prepareConcurrency = conf.GetReloadableIntVar(16, 1, "SnowpipeStreaming.HP.prepareConcurrency")
	// Each connection logs in to Snowflake: tables prepared in parallel share a few.
	m.config.maxSQLConns = conf.GetReloadableIntVar(4, 1, "SnowpipeStreaming.HP.maxOpenConns")
	// A reopen discards uncommitted rows, so Snowflake asks to wait for pending commits first.
	m.config.pendingCommitWait = conf.GetReloadableDurationVar(30, time.Second, "SnowpipeStreaming.HP.pendingCommitWait")
	m.config.pendingCommitPoll = conf.GetReloadableDurationVar(1, time.Second, "SnowpipeStreaming.HP.pendingCommitPollInterval")
	// Recovery blocks the poll: imports it has no time left to wait for stay in progress.
	m.config.recoveryTimeout = conf.GetReloadableDurationVar(60, time.Second, "SnowpipeStreaming.HP.recoveryTimeout")
	// A channel takes at most 20 MB/s uncompressed and 10 requests/s: large tables can use several.
	m.config.channelsPerTable = conf.GetReloadableIntVar(1, 1,
		"SnowpipeStreaming."+destination.ID+".HP.channelsPerTable",
		"SnowpipeStreaming.HP.channelsPerTable",
	)
	m.config.maxRetries = conf.GetIntVar(restapi.DefaultMaxRetries, 1, "SnowpipeStreaming.HP.retryMax")
	m.config.retryWaitMin = conf.GetDurationVar(int64(restapi.DefaultMinRetryWait/time.Millisecond), time.Millisecond, "SnowpipeStreaming.HP.retryWaitMin")
	m.config.retryWaitMax = conf.GetDurationVar(int64(restapi.DefaultMaxRetryWait/time.Second), time.Second, "SnowpipeStreaming.HP.retryWaitMax")
	// A minute, as the Java ingest SDK's connect and socket timeouts: https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/utils/HttpUtil.java#L81-L82
	m.config.timeout = conf.GetDurationVar(60, time.Second, "SnowpipeStreaming.HP.timeout")
	m.config.maxConnsPerHost = conf.GetIntVar(16, 1, "SnowpipeStreaming.HP.maxHTTPConnections")
	m.config.stuckPipelineTime = base.config.stuckPipelineThreshold
	m.stats = newHPStats(statsFactory, destination)
	m.newAPI = m.newRESTClient
	m.newWarehouseSession = m.newSnowflakeSession
	for _, opt := range opts {
		opt(m)
	}
	return m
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
				MaxIdleConnsPerHost: m.config.maxConnsPerHost, // net/http keeps 2 by default, so connections would churn
				IdleConnTimeout:     idleConnTimeout,
			},
			Timeout: m.config.timeout,
		}),
		restapi.WithRetries(m.config.maxRetries, m.config.retryWaitMin, m.config.retryWaitMax),
	)
}

// Transform copies the payload as stored into the classic line format: decoding and encoding it again costs most
// of a batch's build time and memory. Payloads that aren't a one-line JSON object take the classic path.
func (m *ManagerV2) Transform(job *jobsdb.JobT) (string, error) {
	payload := bytes.TrimSpace(job.EventPayload)
	if len(payload) == 0 || payload[0] != '{' || bytes.ContainsAny(payload, "\r\n") || !jsonrs.Valid(payload) {
		return m.base.Transform(job)
	}
	return `{"message":` + string(payload) + `,"metadata":{"job_id":` + strconv.FormatInt(job.JobID, 10) + `}}`, nil
}

// Built on first use: a destination on the classic path never parses its key. The error is kept:
// it comes from the credentials, and a config change builds a new manager.
func (m *ManagerV2) ensureAPI(destConf *destConfig) error {
	if m.api == nil && m.apiErr == nil {
		m.api, m.apiErr = m.newAPI(credentialsOf(destConf))
	}
	if m.apiErr != nil {
		return fmt.Errorf("creating snowflake client: %w", m.apiErr)
	}
	return nil
}

func credentialsOf(destConf *destConfig) hpCredentials {
	return hpCredentials{
		account:    destConf.Account,
		user:       destConf.User,
		role:       destConf.Role,
		privateKey: destConf.PrivateKey,
		passphrase: destConf.PrivateKeyPassphrase,
	}
}

// As on the classic path, refused credentials or role abort the jobs.
func isAuthError(err error) bool {
	apiErr, ok := errors.AsType[*restapi.APIError](err)
	return ok && (apiErr.StatusCode == http.StatusUnauthorized || apiErr.StatusCode == http.StatusForbidden)
}

// Snowflake reports a missing schema, table or pipe as an HTTP error or as a channel status code.
var tableGoneCodes = []string{restapi.CodeTableDoesNotExist, restapi.CodePipeDoesNotExist, restapi.CodeSchemaDoesNotExist}

func isTableGone(err error) bool {
	var code string
	if apiErr, ok := errors.AsType[*restapi.APIError](err); ok {
		code = apiErr.Code
	} else if statusErr, ok := errors.AsType[*channelStatusError](err); ok {
		code = statusErr.code
	}
	return slices.Contains(tableGoneCodes, code)
}

// errgroup blocks forever on a limit of 0 and lifts it on a negative one.
func concurrencyLimit(v config.ValueLoader[int]) int {
	return max(1, v.Load())
}
