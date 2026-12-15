package snowpipestreaming

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/restapi"
	"github.com/rudderlabs/rudder-server/utils/timeutil"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/snowflake"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const versionHP = 2

type hpAPI interface {
	OpenChannel(ctx context.Context, ref restapi.ChannelRef) (*restapi.OpenChannelResponse, error)
	AppendRows(ctx context.Context, ref restapi.ChannelRef, req restapi.AppendRowsRequest) (*restapi.AppendRowsResponse, error)
	BulkChannelStatus(ctx context.Context, pipe restapi.PipeRef, channelNames []string) (map[string]restapi.ChannelStatus, error)
}

type hpCredentials struct {
	account, user, role, privateKey, passphrase string
}

// HP doesn't return the schema, and the default pipe matches columns by name, so without ENABLE_SCHEMA_EVOLUTION unknown fields are lost: columns are created before sending.
type ManagerV2 struct {
	base         *Manager
	logger       logger.Logger
	statsFactory stats.Stats
	destination  *backendconfig.DestinationT
	now          func() time.Time
	channelName  string // <destinationID>-<instanceID>: each pod writes only its own channels
	maxChunkRows int    // tests only; 0 for no limit

	newAPI     func(creds hpCredentials) (hpAPI, error)
	newSession func(destConf *destConfig) warehouseSession

	// state's mutex serialises Upload and Poll.
	state    *hpState
	api      hpAPI
	apiCreds hpCredentials
	schemas  hpSchemas

	config struct {
		schemaCacheTTL    config.ValueLoader[time.Duration]
		compressionLevel  config.ValueLoader[string]
		pendingCommitWait config.ValueLoader[time.Duration] // 0 disables
		pendingCommitPoll config.ValueLoader[time.Duration]
		recoveryTimeout   config.ValueLoader[time.Duration]
		maxRetries        int
		retryWaitMin      time.Duration
		retryWaitMax      time.Duration
		timeout           time.Duration
		maxConnsPerHost   int
		stuckPipelineTime config.ValueLoader[time.Duration]
	}

	stats hpStats

	invalidLevelMu     sync.Mutex
	invalidLevelWarned string
}

type hpOpt func(*ManagerV2)

func withAPIFactory(newAPI func(creds hpCredentials) (hpAPI, error)) hpOpt {
	return func(m *ManagerV2) { m.newAPI = newAPI }
}

func withWarehouseSession(newSession func(destConf *destConfig) warehouseSession) hpOpt {
	return func(m *ManagerV2) { m.newSession = newSession }
}

func withClock(now func() time.Time) hpOpt {
	return func(m *ManagerV2) { m.now = now }
}

func withOneRowPerChunk() hpOpt {
	return func(m *ManagerV2) { m.maxChunkRows = 1 }
}

func NewV2(conf *config.Config, statsFactory stats.Stats, destination *backendconfig.DestinationT, base *Manager, opts ...hpOpt) *ManagerV2 {
	m := &ManagerV2{
		base:         base,
		logger:       base.logger.Withn(logger.NewIntField("version", versionHP)),
		statsFactory: statsFactory,
		destination:  destination,
		now:          timeutil.Now,
		channelName:  destination.ID + "-" + base.config.instanceID,
		state:        newHPState(),
		schemas:      hpSchemas{cache: make(map[string]cachedSchema), namespaces: make(map[string]time.Time)},
	}
	// Bounds loss from columns dropped outside RudderStack; a schema read costs ~1 s per upload.
	m.config.schemaCacheTTL = conf.GetReloadableDurationVar(60, time.Minute, "SnowpipeStreaming.HP.schemaCacheTTL")
	m.config.compressionLevel = conf.GetReloadableStringVar(restapi.DefaultCompressionLevel.String(), "SnowpipeStreaming.HP.compressionLevel")
	// A reopen discards uncommitted rows, so Snowflake asks to wait for pending commits first: 30 s as its HP SDK example
	// (https://github.com/snowflakedb/snowpipe-streaming-sdk-examples/blob/356f25406d395737e6a6cb816919ae4467689253/java-example/src/main/java/com/snowflake/example/NamedChannelQuickstart.java#L89-L91),
	// polled every second as the Java ingest SDK (https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/utils/Constants.java#L69-L70).
	m.config.pendingCommitWait = conf.GetReloadableDurationVar(30, time.Second, "SnowpipeStreaming.HP.pendingCommitWait")
	m.config.pendingCommitPoll = conf.GetReloadableDurationVar(1, time.Second, "SnowpipeStreaming.HP.pendingCommitPollInterval")
	// Recovery holds the state lock: imports it has no time left to wait for stay in progress.
	m.config.recoveryTimeout = conf.GetReloadableDurationVar(60, time.Second, "SnowpipeStreaming.HP.recoveryTimeout")
	m.config.maxRetries = conf.GetIntVar(restapi.DefaultMaxRetries, 1, "SnowpipeStreaming.HP.retryMax")
	m.config.retryWaitMin = conf.GetDurationVar(int64(restapi.DefaultMinRetryWait/time.Millisecond), time.Millisecond, "SnowpipeStreaming.HP.retryWaitMin")
	m.config.retryWaitMax = conf.GetDurationVar(int64(restapi.DefaultMaxRetryWait/time.Second), time.Second, "SnowpipeStreaming.HP.retryWaitMax")
	// A minute, as the Java ingest SDK's connect and socket timeouts: https://github.com/snowflakedb/snowflake-ingest-java/blob/d7e9488cca707a9c6f75253fc314dfe2be39596b/src/main/java/net/snowflake/ingest/utils/HttpUtil.java#L81-L82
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

const idleConnTimeout = 90 * time.Second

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
				IdleConnTimeout:     idleConnTimeout,
			},
			Timeout: m.config.timeout,
		}),
		restapi.WithRetries(m.config.maxRetries, m.config.retryWaitMin, m.config.retryWaitMax),
	)
}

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
	// Channels belong to the account, not the key, user or role. Account identifiers are case-insensitive.
	if account := strings.ToUpper(strings.TrimSpace(creds.account)); m.state.account != account {
		clear(m.state.channels)
		m.state.account = account
	}
	return nil
}

func (m *ManagerV2) Transform(job *jobsdb.JobT) (string, error) {
	return m.base.Transform(job)
}

// Not via the warehouse factory: its stats decorator hides the connection SHOW COLUMNS needs.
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

// hpState is lost when the manager is rebuilt (restart or config change); poll recovers by reopening channels.
type hpState struct {
	mu               sync.Mutex
	account          string
	channels         map[channelKey]*hpChannel
	polled           map[channelKey]*importInfo
	pollingStartTime time.Time
}

func newHPState() *hpState {
	return &hpState{channels: make(map[channelKey]*hpChannel), polled: make(map[channelKey]*importInfo)}
}

type channelKey struct {
	table, channel string
}

func importKey(info *importInfo) channelKey {
	return channelKey{table: info.Table, channel: info.ChannelID}
}

// Snowflake's message is free text that may quote request data: debug level only.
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

// A 401 or 403 left after one token refresh can't be fixed by a retry: abort, as on the classic path.
func isChannelOpenRefused(err error) bool {
	apiErr, ok := errors.AsType[*restapi.APIError](err)
	return ok && (apiErr.StatusCode == http.StatusUnauthorized || apiErr.StatusCode == http.StatusForbidden)
}

// Snowflake reports a missing table or pipe as an HTTP error or as a channel status code.
func isTableGone(err error) bool {
	var code string
	if apiErr, ok := errors.AsType[*restapi.APIError](err); ok {
		code = apiErr.Code
	} else if statusErr, ok := errors.AsType[*channelStatusError](err); ok {
		code = statusErr.code
	}
	return slices.Contains([]string{restapi.CodeTableDoesNotExist, restapi.CodePipeDoesNotExist, restapi.CodeSchemaDoesNotExist}, code)
}
