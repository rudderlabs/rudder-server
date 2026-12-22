package redis

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"

	dockerredis "github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/redis"

	"github.com/rudderlabs/rudder-server/utils/privateip"
)

func TestBlockPrivateIPs(t *testing.T) {
	// listen starts a listener on a loopback address, which is reachable unless private IPs are blocked. It
	// closes every connection it accepts and counts them.
	listen := func(t *testing.T) (addr string, accepted *atomic.Int64) {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close() })
		accepted = &atomic.Int64{}
		go func() {
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				accepted.Add(1)
				_ = conn.Close()
			}
		}()
		return listener.Addr().String(), accepted
	}

	for _, tc := range []struct {
		name        string
		clusterMode bool
	}{
		{name: "single node", clusterMode: false},
		{name: "cluster", clusterMode: true},
	} {
		t.Run(tc.name+" blocked", func(t *testing.T) {
			t.Setenv("RSERVER_ROUTER_REDIS_BLOCK_PRIVATE_IPS", "true")
			addr, accepted := listen(t)
			m := NewRedisManager(map[string]any{"address": addr, "clusterMode": tc.clusterMode})
			t.Cleanup(func() { _ = m.Close() })

			start := time.Now()
			err := m.HSet("hash", "key", "value")
			elapsed := time.Since(start)

			require.ErrorIs(t, err, privateip.ErrDenied)
			require.Equal(t, http.StatusBadRequest, m.StatusCode(err))
			require.Zero(t, accepted.Load(), "the listener must not receive any connection")
			// One failed dial sequence, 5 dials 100ms apart, ends the command as with go-redis' default dialer. With
			// a custom Options.Dialer, each of the command's 4 attempts would repeat it.
			require.Less(t, elapsed, time.Second, "the command must stop after one dial sequence")
		})

		t.Run(tc.name+" not blocked", func(t *testing.T) {
			t.Setenv("RSERVER_ROUTER_REDIS_BLOCK_PRIVATE_IPS", "false")
			addr, accepted := listen(t)
			m := NewRedisManager(map[string]any{"address": addr, "clusterMode": tc.clusterMode})
			t.Cleanup(func() { _ = m.Close() })

			// the listener is not a Redis server, so the command fails after the connection is made
			err := m.HSet("hash", "key", "value")

			require.Error(t, err)
			require.NotErrorIs(t, err, privateip.ErrDenied)
			require.Eventually(t, func() bool { return accepted.Load() > 0 }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

func TestBlockPrivateIPsTLS(t *testing.T) {
	// The guard always refuses loopback, so the listener uses another address of this host, and the blocked ranges
	// are narrowed to TEST-NET-1 so that address is allowed.
	ip := hostIP(t)
	t.Setenv("RSERVER_ROUTER_REDIS_BLOCK_PRIVATE_IPS", "true")
	t.Setenv("RSERVER_ROUTER_REDIS_PRIVATE_IPRANGES", "192.0.2.0/24")

	for _, tc := range []struct {
		name        string
		clusterMode bool
	}{
		{name: "single node", clusterMode: false},
		{name: "cluster", clusterMode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", net.JoinHostPort(ip, "0"))
			require.NoError(t, err)
			t.Cleanup(func() { _ = listener.Close() })
			// the listener reads the first byte of every connection, keeps the first connection's, and closes them
			firstByte := make(chan byte, 1)
			go func() {
				for {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
					b := make([]byte, 1)
					if _, err := io.ReadFull(conn, b); err == nil {
						select {
						case firstByte <- b[0]:
						default:
						}
					}
					_ = conn.Close()
				}
			}()

			m := NewRedisManager(map[string]any{
				"address": listener.Addr().String(), "clusterMode": tc.clusterMode, "secure": true,
			})
			t.Cleanup(func() { _ = m.Close() })

			// the listener is not a Redis server, so the command fails after the client has sent its first bytes
			require.Error(t, m.HSet("hash", "key", "value"))

			select {
			case b := <-firstByte:
				require.Equal(t, byte(0x16), b, "the client must open with a TLS handshake record, not plaintext")
			case <-time.After(5 * time.Second):
				t.Fatal("the listener received nothing")
			}
		})
	}
}

func TestBlockPrivateIPsDialRetries(t *testing.T) {
	// The guard always refuses loopback, so the client reaches Redis through a proxy on another address of this
	// host, and the blocked ranges are narrowed to TEST-NET-1 so that address is allowed.
	ip := hostIP(t)
	t.Setenv("RSERVER_ROUTER_REDIS_BLOCK_PRIVATE_IPS", "true")
	t.Setenv("RSERVER_ROUTER_REDIS_PRIVATE_IPRANGES", "192.0.2.0/24")

	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	redisResource, err := dockerredis.Setup(context.Background(), pool, t)
	require.NoError(t, err)

	// the proxy's port is left closed for 250ms, so the first dials are refused
	listener, err := net.Listen("tcp", net.JoinHostPort(ip, "0"))
	require.NoError(t, err)
	proxyAddr := listener.Addr().String()
	require.NoError(t, listener.Close())

	m := NewRedisManager(map[string]any{"address": proxyAddr, "clusterMode": false})
	t.Cleanup(func() { _ = m.Close() })

	proxyListening := make(chan net.Listener, 1)
	go func() {
		time.Sleep(250 * time.Millisecond)
		proxy, err := net.Listen("tcp", proxyAddr)
		if err != nil {
			close(proxyListening)
			return
		}
		proxyListening <- proxy
		for {
			conn, err := proxy.Accept()
			if err != nil {
				return
			}
			go forward(conn, redisResource.Addr)
		}
	}()

	err = m.HSet("hash", "key", "value")

	proxy, ok := <-proxyListening
	require.True(t, ok, "the proxy could not listen on %s", proxyAddr)
	t.Cleanup(func() { _ = proxy.Close() })
	// go-redis' default dialer makes 5 dials 100ms apart, so the command must wait out the refusal
	require.NoError(t, err, "a Redis that refuses connections for 250ms must still get the command")
}

// forward copies bytes both ways between conn and a new connection to addr, until either side closes.
func forward(conn net.Conn, addr string) {
	defer func() { _ = conn.Close() }()
	upstream, err := net.Dial("tcp", addr)
	if err != nil {
		return
	}
	defer func() { _ = upstream.Close() }()
	go func() {
		_, _ = io.Copy(upstream, conn)
		_ = upstream.Close()
	}()
	_, _ = io.Copy(conn, upstream)
}

// hostIP returns an IPv4 address of this host that is neither loopback nor link-local, or skips the test.
func hostIP(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	require.NoError(t, err)
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok || ipNet.IP.To4() == nil || ipNet.IP.IsLoopback() || ipNet.IP.IsLinkLocalUnicast() {
			continue
		}
		return ipNet.IP.String()
	}
	t.Skip("this host has no IPv4 address other than loopback and link-local")
	return ""
}

func TestGuardedDialerTLS(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	addr := server.Listener.Addr().String()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())

	// the guard refuses loopback, so these dial with an unrestricted dialer, as a guarded one does for other IPs
	netDialer := &net.Dialer{Timeout: 5 * time.Second}

	t.Run("nil dialer keeps the default dialer", func(t *testing.T) {
		require.Nil(t, guardedDialer(nil, nil))
		require.Nil(t, guardedDialer(nil, &tls.Config{RootCAs: roots}))
	})

	t.Run("TLS config makes the dialer do the handshake", func(t *testing.T) {
		conn, err := guardedDialer(netDialer, &tls.Config{RootCAs: roots})(context.Background(), "tcp", addr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		tlsConn, ok := conn.(*tls.Conn)
		require.True(t, ok, "expected a TLS connection, got %T", conn)
		require.True(t, tlsConn.ConnectionState().HandshakeComplete)
	})

	t.Run("TLS config is verified", func(t *testing.T) {
		_, err := guardedDialer(netDialer, &tls.Config{RootCAs: x509.NewCertPool()})(context.Background(), "tcp", addr)
		_, ok := errors.AsType[x509.UnknownAuthorityError](err)
		require.True(t, ok, "expected an unknown authority error, got %v", err)
	})

	t.Run("no TLS config stays plain", func(t *testing.T) {
		conn, err := guardedDialer(netDialer, nil)(context.Background(), "tcp", addr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		require.IsType(t, &net.TCPConn{}, conn)
	})
}

func TestStatusCode(t *testing.T) {
	m := &RedisManager{}
	require.Equal(t, http.StatusOK, m.StatusCode(nil))
	require.Equal(t, http.StatusBadRequest, m.StatusCode(errors.New("dial tcp 10.0.0.1:6379: connection refused")))
	require.Equal(t, http.StatusBadRequest, m.StatusCode(fmt.Errorf("dial tcp 10.0.0.1:6379: %w", privateip.ErrDenied)))
	require.Equal(t, http.StatusInternalServerError, m.StatusCode(errors.New("i/o timeout")))
}
