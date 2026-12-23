package redis

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"

	jsonpatch "github.com/evanphx/json-patch"
	"github.com/redis/go-redis/v9"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	kitconfig "github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/types"
)

var abortableErrors = []string{}

type RedisManager struct {
	logger        logger.Logger
	clusterMode   bool
	config        types.ConfigT
	client        *redis.Client
	clusterClient *redis.ClusterClient
}

func init() {
	abortableErrors = []string{"connection refused", "invalid password"}
}

func NewRedisManager(config types.ConfigT) *RedisManager {
	redisMgr := &RedisManager{
		config: config,
		logger: logger.NewLogger().Child("kvstoremgr.redis"),
	}
	redisMgr.CreateClient()
	return redisMgr
}

func (m *RedisManager) GetClient() redis.Cmdable {
	if m.clusterMode {
		return m.clusterClient
	}
	return m.client
}

func (m *RedisManager) CreateClient() {
	var ok bool
	if m.clusterMode, ok = m.config["clusterMode"].(bool); !ok {
		// setting redis to cluster mode by default if setting missing in config
		m.clusterMode = true
	}
	shouldSecureConn, _ := m.config["secure"].(bool)
	addr, _ := m.config["address"].(string)
	password, _ := m.config["password"].(string)

	tlsConfig := tls.Config{}
	if shouldSecureConn {
		if skipServerCertCheck, ok := m.config["skipVerify"].(bool); ok && skipServerCertCheck {
			tlsConfig.InsecureSkipVerify = true
		}
		if serverCACert, ok := m.config["caCertificate"].(string); ok && len(strings.TrimSpace(serverCACert)) > 0 {
			caCert := []byte(serverCACert)
			caCertPool := x509.NewCertPool()
			caCertPool.AppendCertsFromPEM(caCert)
			tlsConfig.RootCAs = caCertPool
		}
	}

	netDialer := privateip.NewClientDialer(kitconfig.Default, "REDIS")

	if m.clusterMode {
		addrs := strings.Split(addr, ",")
		for i := range addrs {
			addrs[i] = strings.TrimSpace(addrs[i])
		}
		opts := redis.ClusterOptions{
			Addrs:    addrs,
			Password: password,
		}
		if shouldSecureConn {
			opts.TLSConfig = &tlsConfig
		}
		m.clusterClient = redis.NewClusterClient(&opts)
		if dial := guardedDialer(netDialer, opts.TLSConfig); dial != nil {
			// a ClusterClient dials through one client per node, created when the node is first needed
			m.clusterClient.OnNewNode(func(node *redis.Client) { node.AddHook(dialHook{dial: dial}) })
		}
	} else {
		var db int
		if dbStr, ok := m.config["database"].(string); ok {
			db, _ = strconv.Atoi(dbStr)
		}
		opts := redis.Options{
			Addr:     strings.TrimSpace(addr),
			Password: password,
			DB:       db,
		}
		if shouldSecureConn {
			opts.TLSConfig = &tlsConfig
		}
		m.client = redis.NewClient(&opts)
		if dial := guardedDialer(netDialer, opts.TLSConfig); dial != nil {
			m.client.AddHook(dialHook{dial: dial})
		}
	}
}

// dialHook is a go-redis hook that opens every connection with dial instead of go-redis' default dialer.
//
// It is a hook and not Options.Dialer because go-redis keeps its own dial retries only when Options.Dialer is nil.
// With a custom Dialer, each attempt of a command dials go-redis' DialerRetries times again, so a Redis that never
// answers takes about four times as long to fail.
type dialHook struct {
	dial redis.DialHook
}

var _ redis.Hook = dialHook{}

func (h dialHook) DialHook(redis.DialHook) redis.DialHook { return h.dial }

func (dialHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (dialHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// guardedDialer returns a dial function that dials with netDialer, or nil, which keeps go-redis' default dialer,
// when netDialer is nil.
//
// go-redis applies Options.TLSConfig only in its default dialer: without the tls.Dialer below, the dial function
// would send plaintext to a TLS server. go-redis passes it a context that expires after its DialTimeout, so
// netDialer needs no Timeout of its own.
func guardedDialer(
	netDialer *net.Dialer, tlsConfig *tls.Config,
) func(ctx context.Context, network, addr string) (net.Conn, error) {
	switch {
	case netDialer == nil:
		return nil
	case tlsConfig == nil:
		return netDialer.DialContext
	default:
		return (&tls.Dialer{NetDialer: netDialer, Config: tlsConfig}).DialContext
	}
}

func (m *RedisManager) Close() error {
	if m.clusterMode {
		return m.clusterClient.Close()
	}
	return m.client.Close()
}

func (m *RedisManager) HMSet(key string, fields map[string]any) (err error) {
	ctx := context.Background()
	if m.clusterMode {
		_, err = m.clusterClient.HMSet(ctx, key, fields).Result()
	} else {
		_, err = m.client.HMSet(ctx, key, fields).Result()
	}
	return err
}

func (*RedisManager) StatusCode(err error) int {
	if err == nil {
		return http.StatusOK
	}
	if errors.Is(err, privateip.ErrDenied) {
		return http.StatusBadRequest
	}
	statusCode := http.StatusInternalServerError
	errorString := err.Error()
	for _, s := range abortableErrors {
		if strings.Contains(errorString, s) {
			statusCode = 400
			break
		}
	}
	return statusCode
}

func (m *RedisManager) DeleteKey(key string) (err error) {
	ctx := context.Background()
	if m.clusterMode {
		_, err = m.clusterClient.Del(ctx, key).Result()
	} else {
		_, err = m.client.Del(ctx, key).Result()
	}
	return err
}

func (m *RedisManager) HMGet(key string, fields ...string) (result []any, err error) {
	ctx := context.Background()
	if m.clusterMode {
		result, err = m.clusterClient.HMGet(ctx, key, fields...).Result()
	} else {
		result, err = m.client.HMGet(ctx, key, fields...).Result()
	}
	return result, err
}

func (m *RedisManager) HGetAll(key string) (result map[string]string, err error) {
	ctx := context.Background()
	if m.clusterMode {
		result, err = m.clusterClient.HGetAll(ctx, key).Result()
	} else {
		result, err = m.client.HGetAll(ctx, key).Result()
	}
	return result, err
}

func (m *RedisManager) HSet(hash, key string, value any) (err error) {
	ctx := context.Background()
	if m.clusterMode {
		_, err = m.clusterClient.HSet(ctx, hash, key, value).Result()
	} else {
		_, err = m.client.HSet(ctx, hash, key, value).Result()
	}
	return err
}

type jsonSetCmdArgs struct {
	key   string
	path  string
	value string
}

func (m *RedisManager) setArgsForMergeStrategy(inputArgs setArguments) (*jsonSetCmdArgs, error) {
	isRootInsert := inputArgs.path == ""
	setCmdArgs := &jsonSetCmdArgs{
		key:   inputArgs.key,
		path:  "$",
		value: inputArgs.jsonVal.String(),
	}
	redisValueForKey, err := m.GetClient().JSONGet(context.Background(), inputArgs.key).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	valueToBeInserted := redisValueForKey // value to which the transformed value should be merged which will be inserted into Redis
	if redisValueForKey == "" {
		valueToBeInserted = "{}"
	}

	mergeFrom := inputArgs.jsonVal.String() // transformed value
	if !isRootInsert {
		nestedJsonVal, setErr := sjson.Set("{}", inputArgs.path, inputArgs.jsonVal.Value())
		if setErr != nil {
			return nil, fmt.Errorf("setArgsForMergeStrategy: setting value into path: %w", setErr)
		}
		mergeFrom = nestedJsonVal
	}
	// merge jsons
	mergedValueToBeInserted, mergedErr := jsonpatch.MergeMergePatches([]byte(valueToBeInserted), []byte(mergeFrom))
	if mergedErr != nil {
		return nil, fmt.Errorf("setArgsForMergeStrategy: JSON merge failed: %w", mergedErr)
	}
	setCmdArgs.value = string(mergedValueToBeInserted)
	return setCmdArgs, nil
}

type setArguments struct {
	key     string
	path    string
	jsonVal gjson.Result
}

// nolint:unparam
func (m *RedisManager) extractJSONSetArgs(transformedData json.RawMessage, config map[string]any) (*jsonSetCmdArgs, error) {
	key := gjson.GetBytes(transformedData, "message.key").String()
	path := gjson.GetBytes(transformedData, "message.path").String()
	jsonVal := gjson.GetBytes(transformedData, "message.value")

	return m.setArgsForMergeStrategy(setArguments{
		key:     key,
		path:    path,
		jsonVal: jsonVal,
	})
}

func (m *RedisManager) SendDataAsJSON(jsonData json.RawMessage, config map[string]any) (any, error) {
	nmSetArgs, err := m.extractJSONSetArgs(jsonData, config)
	if err != nil {
		return nil, err
	}
	redisClient := m.GetClient()
	ctx := context.Background()
	val, err := redisClient.JSONSet(ctx, nmSetArgs.key, nmSetArgs.path, nmSetArgs.value).Result()
	if err != nil {
		return nil, fmt.Errorf("SendDataAsJSON: error setting JSON data at key '%s' with path '%s' and value '%s': %w", nmSetArgs.key, nmSetArgs.path, nmSetArgs.value, err)
	}

	return val, err
}

func (*RedisManager) ShouldSendDataAsJSON(config map[string]any) bool {
	var dataAsJSON bool
	if dataAsJSONI, ok := config["useJSONModule"]; ok {
		if dataAsJSON, ok = dataAsJSONI.(bool); ok {
			return dataAsJSON
		}
	}
	return dataAsJSON
}
