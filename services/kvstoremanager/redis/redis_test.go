package redis

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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

			err := m.HSet("hash", "key", "value")

			require.ErrorIs(t, err, privateip.ErrDenied)
			require.Equal(t, http.StatusBadRequest, m.StatusCode(err))
			require.Zero(t, accepted.Load(), "the listener must not receive any connection")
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
