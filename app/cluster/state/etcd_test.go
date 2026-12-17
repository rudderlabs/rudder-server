package state_test

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/tcpproxy"
	"github.com/rudderlabs/rudder-go-kit/testhelper"
	thEtcd "github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/etcd"

	"github.com/rudderlabs/rudder-server/app/cluster/state"
	"github.com/rudderlabs/rudder-server/utils/types/servermode"
)

func Init() {
	config.Reset()
	logger.Reset()
}

func Test_Ping(t *testing.T) {
}

func Test_ServerMode(t *testing.T) {
	Init()

	pool, err := dockertest.NewPool("")
	require.NoError(t, err)

	etcdRes, err := thEtcd.Setup(pool, t)
	require.NoError(t, err)

	etcdClient := etcdRes.Client

	t.Run("ping", func(t *testing.T) {
		em := state.ETCDManager{
			Config: &state.ETCDConfig{
				Endpoints: etcdRes.Hosts,
			},
		}

		err := em.Ping()
		require.NoError(t, err)
		em.Close()
	})

	provider := state.ETCDManager{
		Config: &state.ETCDConfig{
			Endpoints:   etcdRes.Hosts,
			ReleaseName: "test",
			ServerIndex: "0",
		},
	}
	modeRequestKey := fmt.Sprintf("/%s/SERVER/%s/MODE", provider.Config.ReleaseName, provider.Config.ServerIndex)
	defer provider.Close()

	t.Run("key is missing initially", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()

		ch := provider.ServerMode(ctx)

		_, err := etcdClient.Put(ctx, modeRequestKey, `{"mode": "DEGRADED", "ack_key": "test-ack/1"}`)
		require.NoError(t, err)
		m, ok := <-ch

		require.True(t, ok)
		require.NoError(t, m.Err())
		require.Equal(t, servermode.DegradedMode, m.Mode())
		require.NoError(t, m.Ack(ctx))

		resp, err := etcdClient.Get(ctx, "test-ack/1")
		require.NoError(t, err)
		require.JSONEq(t, `{"status":"DEGRADED"}`, string(resp.Kvs[0].Value))
	})

	t.Run("goes back to initial state when interrupted (DEGRADED)", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()

		_, err := etcdClient.Put(ctx, modeRequestKey, `{"mode": "DEGRADED", "ack_key": "test-ack/1"}`)
		require.NoError(t, err)
		// Was in degraded mode previously before interruption/Expected to be in degraded mode when starts

		ch := provider.ServerMode(ctx)
		m, ok := <-ch

		require.True(t, ok)
		require.NoError(t, m.Err())
		require.Equal(t, servermode.DegradedMode, m.Mode()) // should start in degraded mode
		require.NoError(t, m.Ack(ctx))

		resp, err := etcdClient.Get(ctx, "test-ack/1")
		require.NoError(t, err)
		require.JSONEq(t, `{"status":"DEGRADED"}`, string(resp.Kvs[0].Value))
	})

	t.Run("goes back to initial state when interrupted (NORMAL)", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()

		_, err := etcdClient.Put(ctx, modeRequestKey, `{"mode": "NORMAL", "ack_key": "test-ack/1"}`)
		require.NoError(t, err)
		// Was in normal mode previously before interruption/Expected to be in normal mode when starts

		ch := provider.ServerMode(ctx)
		m, ok := <-ch

		require.True(t, ok)
		require.NoError(t, m.Err())
		require.Equal(t, servermode.NormalMode, m.Mode()) // should start in normal mode
		require.NoError(t, m.Ack(ctx))

		resp, err := etcdClient.Get(ctx, "test-ack/1")
		require.NoError(t, err)
		require.JSONEq(t, `{"status":"NORMAL"}`, string(resp.Kvs[0].Value))
	})

	t.Run("ack timeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()

		provider := state.ETCDManager{
			Config: &state.ETCDConfig{
				Endpoints:   etcdRes.Hosts,
				ReleaseName: "test_ack_timeout",
				ServerIndex: "0",
				ACKTimeout:  time.Duration(1),
			},
		}
		modeRequestKey := fmt.Sprintf("/%s/SERVER/%s/MODE", provider.Config.ReleaseName, provider.Config.ServerIndex)

		ch := provider.ServerMode(ctx)

		_, err := etcdClient.Put(ctx, modeRequestKey, `{"mode": "DEGRADED", "ack_key": "test-ack/1"}`)
		require.NoError(t, err)
		m, ok := <-ch

		require.True(t, ok)
		require.NoError(t, m.Err())

		require.ErrorAs(t, m.Ack(ctx), &context.DeadlineExceeded)
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	_, err = etcdRes.Client.Put(ctx, modeRequestKey, `{"mode": "DEGRADED", "ack_key": "test-ack/1"}`)
	require.NoError(t, err)

	ch := provider.ServerMode(ctx)

	t.Log("Should get initial state")
	{
		m, ok := <-ch
		require.True(t, ok)
		require.NoError(t, m.Err())
		require.Equal(t, servermode.DegradedMode, m.Mode())
		require.NoError(t, m.Ack(ctx))

		resp, err := etcdClient.Get(ctx, "test-ack/1")
		require.NoError(t, err)
		require.JSONEq(t, `{"status":"DEGRADED"}`, string(resp.Kvs[0].Value))
	}

	t.Log("update should be received")
	{
		_, err := etcdClient.Put(ctx, modeRequestKey, `{"mode": "NORMAL", "ack_key": "test-ack/2"}`)
		require.NoError(t, err)

		m, ok := <-ch
		require.True(t, ok)
		require.NoError(t, m.Err())
		require.Equal(t, servermode.NormalMode, m.Mode())
		require.NoError(t, m.Ack(ctx))

		resp, err := etcdClient.Get(ctx, "test-ack/2")
		require.NoError(t, err)
		require.JSONEq(t, `{"status":"NORMAL"}`, string(resp.Kvs[0].Value))
	}

	t.Log("update with invalid JSON should return error")
	{
		_, err := etcdClient.Put(ctx, modeRequestKey, `{"mode''`)
		require.NoError(t, err)

		m, ok := <-ch
		require.True(t, ok)
		require.Error(t, m.Err())
	}

	t.Log("update with invalid mode should return error")
	{
		_, err := etcdClient.Put(ctx, modeRequestKey, `{"mode": "NOT_A_MODE", "ack_key": "test-ack/2"}`)
		require.NoError(t, err)

		m, ok := <-ch
		require.True(t, ok)
		require.Error(t, m.Err())
	}

	t.Log("channel should close after context cancelation")
	cancel()
	{
		_, ok := <-ch
		require.False(t, ok)
	}
	cancel()
}

// Test_ServerMode_IdleWatchSurvivesCompaction verifies that an idle server mode watch can be resumed after a reconnect,
// even if the revision it started from has been compacted in the meantime.
func Test_ServerMode_IdleWatchSurvivesCompaction(t *testing.T) {
	Init()

	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	etcdRes, err := thEtcd.Setup(pool, t, thEtcd.WithWatchProgressNotifyInterval(time.Second))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// The provider connects through a proxy, so that it can be disconnected
	proxyPort, err := testhelper.GetFreePort()
	require.NoError(t, err)
	proxyAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(proxyPort))
	startProxy := func() *tcpproxy.Proxy {
		proxy := &tcpproxy.Proxy{LocalAddr: proxyAddr, RemoteAddr: strings.TrimPrefix(etcdRes.Hosts[0], "http://")}
		go proxy.Start(t)
		return proxy
	}
	proxy := startProxy()

	provider := state.ETCDManager{
		Config: &state.ETCDConfig{
			Endpoints:   []string{"http://" + proxyAddr},
			ReleaseName: "test_compaction",
			ServerIndex: "0",
		},
	}
	defer provider.Close()
	modeRequestKey := fmt.Sprintf("/%s/SERVER/%s/MODE", provider.Config.ReleaseName, provider.Config.ServerIndex)

	_, err = etcdRes.Client.Put(ctx, modeRequestKey, `{"mode": "NORMAL", "ack_key": "test-ack/1"}`)
	require.NoError(t, err)
	ch := provider.ServerMode(ctx)
	m, ok := <-ch
	require.True(t, ok)
	require.NoError(t, m.Err())
	require.Equal(t, servermode.NormalMode, m.Mode())

	// Unrelated writes move the store's revision forward, but not the watched key
	var revision int64
	for range 5 {
		resp, err := etcdRes.Client.Put(ctx, "/test/unrelated", "x")
		require.NoError(t, err)
		revision = resp.Header.Revision
	}

	// Wait for two rounds of progress notifications on the provider's watch stream, so that its watch got at least one
	probeCtx, stopProbe := context.WithCancel(ctx)
	defer stopProbe()
	probe := provider.Client.Watch(probeCtx, "/test/probe", clientv3.WithProgressNotify())
	for range 2 {
		resp, ok := <-probe
		require.True(t, ok, "the probe should be notified")
		require.True(t, resp.IsProgressNotify())
		require.GreaterOrEqual(t, resp.Header.Revision, revision)
	}
	stopProbe()

	// Compact while the provider is disconnected
	proxy.Stop()
	_, err = etcdRes.Client.Compact(ctx, revision)
	require.NoError(t, err)
	_, err = etcdRes.Client.Put(ctx, modeRequestKey, `{"mode": "DEGRADED", "ack_key": "test-ack/2"}`)
	require.NoError(t, err)
	proxy = startProxy()
	defer func() { proxy.Stop() }()

	select {
	case m, ok := <-ch:
		require.True(t, ok, "the watch should still be open")
		require.NoError(t, m.Err())
		require.Equal(t, servermode.DegradedMode, m.Mode())
	case <-ctx.Done():
		t.Fatal("timeout waiting for the mode change that was missed while disconnected")
	}
}
