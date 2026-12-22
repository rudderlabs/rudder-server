package egress_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stats/memstats"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"
	"github.com/rudderlabs/rudder-go-kit/testhelper/keygen"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/manager"
	"github.com/rudderlabs/rudder-server/warehouse/internal/egress"
	mockuploader "github.com/rudderlabs/rudder-server/warehouse/internal/mocks/utils"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// newListener accepts and closes connections, counting them.
// newListener counts the connections it accepts and records the first byte a client sends on them.
func newListener(t *testing.T) (port string, accepted *atomic.Int64, firstByte *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	accepted, firstByte = &atomic.Int64{}, &atomic.Int32{}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			b := make([]byte, 1)
			_ = conn.SetReadDeadline(time.Now().Add(time.Second))
			if n, _ := conn.Read(b); n == 1 {
				firstByte.Store(int32(b[0]))
			}
			accepted.Add(1)
			_ = conn.Close()
		}
	}()
	return strconv.Itoa(ln.Addr().(*net.TCPAddr).Port), accepted, firstByte
}

func newWarehouse(destType string, conf map[string]any) model.Warehouse {
	return model.Warehouse{
		WorkspaceID: "workspace",
		Type:        destType,
		Namespace:   "namespace",
		Destination: backendconfig.DestinationT{
			ID:                    "destination",
			Config:                conf,
			DestinationDefinition: backendconfig.DestinationDefinitionT{Name: destType},
		},
	}
}

func testConnection(t *testing.T, conf *config.Config, stat stats.Stats, warehouse model.Warehouse) error {
	t.Helper()
	m, err := manager.NewWarehouseOperations(warehouse.Type, conf, logger.NOP, stat)
	require.NoError(t, err)
	m.SetConnectionTimeout(5 * time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	uploader := mockuploader.NewMockUploader(gomock.NewController(t))
	uploader.EXPECT().UseRudderStorage().Return(false).AnyTimes()
	uploader.EXPECT().IsWarehouseSchemaEmpty().Return(false).AnyTimes()
	if err := m.Setup(ctx, warehouse, uploader); err != nil {
		return err
	}
	return m.TestConnection(ctx, warehouse)
}

func foundCount(t *testing.T, stat *memstats.Store, destType string, blocked bool) float64 {
	t.Helper()
	m := stat.Get("warehouse_private_ip_found", stats.Tags{
		"module": whutils.WAREHOUSE, "destType": destType, "destID": "destination", "workspaceId": "workspace", "sourceID": "",
		"blocked": strconv.FormatBool(blocked),
	})
	if m == nil {
		return 0
	}
	return m.LastValue()
}

func TestTestConnectionBlocksPrivateIPs(t *testing.T) {
	keyPath, _, err := keygen.NewRSAKeyPair(2048, keygen.SaveTo(t.TempDir()))
	require.NoError(t, err)
	key, err := os.ReadFile(keyPath)
	require.NoError(t, err)

	direct := func(port string) map[string]any {
		return map[string]any{
			"host": "localhost", "port": port, "database": "db", "user": "user", "password": "password", "sslMode": "disable",
		}
	}
	tunnelled := func(port string) map[string]any {
		return map[string]any{
			"host": "warehouse.example.com", "port": "5432", "database": "db", "user": "user", "password": "password", "sslMode": "disable",
			"useSSH": true, "sshHost": "localhost", "sshPort": port, "sshUser": "user", "sshPrivateKey": string(key),
		}
	}
	secure := func(port string) map[string]any {
		conf := direct(port)
		conf["secure"] = true
		conf["skipVerify"] = true
		return conf
	}

	for _, tc := range []struct {
		name     string
		destType string
		conf     func(port string) map[string]any
		tls      bool
	}{
		{"postgres", whutils.POSTGRES, direct, false},
		{"postgres over ssh", whutils.POSTGRES, tunnelled, false},
		{"redshift", whutils.RS, direct, false},
		{"redshift over ssh", whutils.RS, tunnelled, false},
		{"mssql", whutils.MSSQL, direct, false},
		{"azure synapse", whutils.AzureSynapse, direct, false},
		{"clickhouse", whutils.CLICKHOUSE, direct, false},
		{"clickhouse over tls", whutils.CLICKHOUSE, secure, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			port, accepted, firstByte := newListener(t)
			warehouse := newWarehouse(tc.destType, tc.conf(port))
			stat, err := memstats.New()
			require.NoError(t, err)

			conf := config.New()
			conf.Set("Warehouse.privateIPMode", "block")
			require.ErrorIs(t, testConnection(t, conf, stat, warehouse), privateip.ErrDenied)
			require.Zero(t, accepted.Load())
			require.Positive(t, foundCount(t, stat, tc.destType, true))

			allowed := func(t *testing.T, conf *config.Config) {
				t.Helper()
				before := accepted.Load()
				err := testConnection(t, conf, stat, warehouse)
				require.Error(t, err, "the listener is not a warehouse")
				require.NotErrorIs(t, err, privateip.ErrDenied)
				require.Greater(t, accepted.Load(), before)
			}

			conf = config.New()
			conf.Set("Warehouse.privateIPMode", "block")
			conf.Set("Warehouse."+whutils.WHDestNameMap[tc.destType]+".privateIPMode", "off")
			allowed(t, conf)

			conf = config.New()
			conf.Set("Warehouse.privateIPMode", "block")
			conf.Set("Warehouse.destination.privateIPMode", "off")
			allowed(t, conf)

			conf = config.New()
			conf.Set("Warehouse.privateIPMode", "report")
			allowed(t, conf)
			require.Positive(t, foundCount(t, stat, tc.destType, false))
			const tlsHandshake = 0x16 // the record type a TLS client starts with
			require.Equal(t, tc.tls, firstByte.Load() == tlsHandshake, "tls through the dialer")
		})
	}

	// loopback is refused by the clients themselves, the other private ranges are not
	for destType, warehouseConf := range map[string]map[string]any{
		whutils.DELTALAKE: {"host": "10.0.0.1", "port": "443", "path": "/sql", "token": "token"},
		whutils.MicrosoftFabric: {
			"host": "10.0.0.1", "database": "db", "tenantId": "tenant", "clientId": "client", "clientSecret": "secret",
		},
	} {
		t.Run(destType, func(t *testing.T) {
			stat, err := memstats.New()
			require.NoError(t, err)
			conf := config.New()
			conf.Set("Warehouse."+destType+".privateIPMode", "block")
			require.ErrorIs(t, testConnection(t, conf, stat, newWarehouse(destType, warehouseConf)), privateip.ErrDenied)
			require.Positive(t, foundCount(t, stat, destType, true))
		})
	}
}

// TestAllowedConnections uses a dialer that blocks nothing, since test servers listen on loopback.
func TestAllowedConnections(t *testing.T) {
	dialer := &egress.Dialer{Dialer: &net.Dialer{}}

	t.Run("postgres", func(t *testing.T) {
		pool, err := dockertest.NewPool("")
		require.NoError(t, err)
		resource, err := postgres.Setup(pool, t)
		require.NoError(t, err)
		db, err := dialer.OpenPostgres(resource.DBDsn)
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		require.NoError(t, db.PingContext(t.Context()))
	})

	t.Run("clickhouse tls", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.NotFoundHandler())
		defer srv.Close()
		rootCAs := x509.NewCertPool()
		rootCAs.AddCert(srv.Certificate())

		// No ServerName is set, as in the clickhouse integration: it has to come from the address.
		dial := dialer.ClickHouseDialContext(0, &tls.Config{RootCAs: rootCAs, MinVersion: tls.VersionTLS12})
		conn, err := dial(t.Context(), srv.Listener.Addr().String())
		require.NoError(t, err)
		require.IsType(t, &tls.Conn{}, conn)
		require.NoError(t, conn.Close())

		dial = dialer.ClickHouseDialContext(0, &tls.Config{MinVersion: tls.VersionTLS12})
		_, err = dial(t.Context(), srv.Listener.Addr().String())
		require.Error(t, err, "the certificate is verified")
	})
}

func TestResolve(t *testing.T) {
	warehouse := newWarehouse(whutils.POSTGRES, nil)

	t.Run("disabled", func(t *testing.T) {
		dialer := egress.NewDialer(config.New(), stats.NOP, logger.NOP, &warehouse)
		require.Nil(t, dialer)
		host, err := dialer.Resolve(t.Context(), "localhost")
		require.NoError(t, err)
		require.Equal(t, "localhost", host)
	})

	conf := config.New()
	conf.Set("Warehouse.privateIPMode", "block")
	dialer := egress.NewDialer(conf, stats.NOP, logger.NOP, &warehouse)

	for _, host := range []string{"localhost", "10.0.0.1", "172.20.0.1", "169.254.169.254", "::1", "::ffff:10.0.0.1", "0.0.0.0"} {
		_, err := dialer.Resolve(t.Context(), host)
		require.ErrorIs(t, err, privateip.ErrDenied, host)
	}
	for _, host := range []string{"8.8.8.8", "2001:4860:4860::8888"} {
		ip, err := dialer.Resolve(t.Context(), host)
		require.NoError(t, err)
		require.Equal(t, host, ip)
	}
	_, err := dialer.Resolve(t.Context(), "")
	require.Error(t, err, "an empty host would be dialled as localhost")
}

func TestResolveReportMode(t *testing.T) {
	warehouse := newWarehouse(whutils.POSTGRES, nil)
	conf := config.New()
	conf.Set("Warehouse.privateIPMode", "report")
	host, err := egress.NewDialer(conf, stats.NOP, logger.NOP, &warehouse).Resolve(t.Context(), "10.0.0.1")
	require.NoError(t, err)
	require.Equal(t, "10.0.0.1", host)

	host, err = egress.NewDialer(conf, stats.NOP, logger.NOP, &warehouse).Resolve(t.Context(), "localhost")
	require.NoError(t, err)
	require.Equal(t, "localhost", host, "the host is left as it was")
}

func TestRefused(t *testing.T) {
	require.True(t, egress.Refused(fmt.Errorf("connecting: %w", privateip.ErrDenied)))
	require.True(t, egress.Refused(errors.New("upload failed: "+privateip.ErrDenied.Error())), "the notifier keeps only the message")
	require.False(t, egress.Refused(errors.New("connection refused")))
	require.False(t, egress.Refused(nil))
}
