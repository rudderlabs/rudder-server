package privateip_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/netutil"

	"github.com/rudderlabs/rudder-server/utils/privateip"
)

func TestControl(t *testing.T) {
	control := privateip.Control(netutil.DefaultPrivateCidrRanges)

	for _, address := range []string{"10.0.0.1:80", "127.0.0.1:443", "192.168.1.1:80", "[fe80::1%eth0]:80", "[::ffff:10.0.0.1]:80", "[::1]:80", "0.0.0.0:80", "[::]:80"} {
		require.ErrorIs(t, control("tcp", address, nil), privateip.ErrDenied, address)
	}
	for _, address := range []string{"8.8.8.8:443", "[2001:4860:4860::8888]:443"} {
		require.NoError(t, control("tcp", address, nil), address)
	}
}

func TestNewTransport(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	get := func(t *testing.T, conf *config.Config, url ...string) error {
		transport, err := privateip.NewTransport(conf, "DEST")
		require.NoError(t, err)
		client := &http.Client{Transport: transport}
		target := srv.URL
		if len(url) > 0 {
			target = url[0]
		}
		resp, err := client.Get(target)
		if err == nil {
			require.NoError(t, resp.Body.Close())
		}
		return err
	}

	t.Run("blocked for all destinations", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		require.ErrorIs(t, get(t, conf), privateip.ErrDenied)
	})

	t.Run("blocked by host name", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
		require.NoError(t, err)
		require.ErrorIs(t, get(t, conf, "http://localhost:"+port), privateip.ErrDenied)
	})

	t.Run("blocked for the destination type", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.DEST.blockPrivateIPs", true)
		require.ErrorIs(t, get(t, conf), privateip.ErrDenied)
	})

	t.Run("destination type overrides the global setting", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		conf.Set("Router.DEST.blockPrivateIPs", false)
		require.NoError(t, get(t, conf))
	})

	t.Run("disabled", func(t *testing.T) {
		require.NoError(t, get(t, config.New()))
	})

	t.Run("invalid ranges", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		conf.Set("privateIPRanges", "not-a-cidr")
		require.NoError(t, get(t, conf))
	})
}

func TestNewDialer(t *testing.T) {
	t.Run("custom ranges", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		conf.Set("privateIPRanges", "10.0.0.0/8")
		dialer := privateip.NewDialer(conf, "DEST")
		require.ErrorIs(t, dialer.Control("tcp", "10.0.0.1:80", nil), privateip.ErrDenied)
		require.NoError(t, dialer.Control("tcp", "192.168.1.1:80", nil))
	})

	t.Run("destination type ranges", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		conf.Set("privateIPRanges", "10.0.0.0/8")
		conf.Set("Router.DEST.privateIPRanges", "169.254.0.0/16")
		dialer := privateip.NewDialer(conf, "DEST")
		require.ErrorIs(t, dialer.Control("tcp", "169.254.169.254:80", nil), privateip.ErrDenied)
		require.NoError(t, dialer.Control("tcp", "10.0.0.1:80", nil))

		other := privateip.NewDialer(conf, "OTHER")
		require.ErrorIs(t, other.Control("tcp", "10.0.0.1:80", nil), privateip.ErrDenied)
		require.NoError(t, other.Control("tcp", "169.254.169.254:80", nil))
	})

	t.Run("disabled", func(t *testing.T) {
		dialer := privateip.NewDialer(config.New(), "DEST")
		require.Nil(t, dialer.Control)
	})

	t.Run("enabled", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		dialer := privateip.NewDialer(conf, "DEST")

		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer func() { _ = l.Close() }()

		_, err = dialer.Dial("tcp", l.Addr().String())
		require.ErrorIs(t, err, privateip.ErrDenied)
	})

	t.Run("invalid ranges", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		conf.Set("privateIPRanges", "not-a-cidr")
		dialer := privateip.NewDialer(conf, "DEST")
		require.Nil(t, dialer.Control)
		require.NotZero(t, dialer.Timeout)
	})
}

func TestNewClientDialer(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		require.Nil(t, privateip.NewClientDialer(config.New(), "DEST"))
	})

	t.Run("blocked", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer func() { _ = ln.Close() }()

		conf := config.New()
		conf.Set("Router.DEST.blockPrivateIPs", true)
		dialer := privateip.NewClientDialer(conf, "DEST")
		require.Zero(t, dialer.Timeout)
		require.Zero(t, dialer.KeepAlive)
		_, err = dialer.Dial("tcp", ln.Addr().String())
		require.ErrorIs(t, err, privateip.ErrDenied)
	})

	t.Run("invalid ranges", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.DEST.blockPrivateIPs", true)
		conf.Set("privateIPRanges", "not-a-cidr")
		require.Nil(t, privateip.NewClientDialer(conf, "DEST"))
	})
}

func TestNewFileManagerDialer(t *testing.T) {
	enabled := func(conf *config.Config, provider string) bool {
		dialer := privateip.NewFileManagerDialer(conf, provider)
		return dialer != nil
	}

	t.Run("disabled by default", func(t *testing.T) {
		require.False(t, enabled(config.New(), "MINIO"))
	})

	t.Run("router settings have no effect", func(t *testing.T) {
		conf := config.New()
		conf.Set("Router.blockPrivateIPs", true)
		conf.Set("Router.MINIO.blockPrivateIPs", true)
		require.False(t, enabled(conf, "MINIO"))
	})

	t.Run("global setting is read for every provider", func(t *testing.T) {
		conf := config.New()
		conf.Set("FileManager.blockPrivateIPs", true)
		for _, provider := range []string{"MINIO", "S3", "GCS", "AZURE_BLOB"} {
			require.True(t, enabled(conf, provider), provider)
		}
	})

	t.Run("provider setting enables one provider", func(t *testing.T) {
		conf := config.New()
		conf.Set("FileManager.MINIO.blockPrivateIPs", true)
		require.True(t, enabled(conf, "MINIO"))
		require.False(t, enabled(conf, "S3"))
	})

	t.Run("provider setting overrides the global setting", func(t *testing.T) {
		conf := config.New()
		conf.Set("FileManager.blockPrivateIPs", true)
		conf.Set("FileManager.MINIO.blockPrivateIPs", false)
		require.False(t, enabled(conf, "MINIO"))
		require.True(t, enabled(conf, "S3"))
	})

	t.Run("blocked ranges come from privateIPRanges", func(t *testing.T) {
		conf := config.New()
		conf.Set("FileManager.blockPrivateIPs", true)
		conf.Set("privateIPRanges", "203.0.113.0/24")
		conf.Set("Router.MINIO.privateIPRanges", "198.51.100.0/24")
		dialer := privateip.NewFileManagerDialer(conf, "MINIO")
		require.Zero(t, dialer.Timeout)
		require.Zero(t, dialer.KeepAlive)
		require.ErrorIs(t, dialer.Control("tcp", "203.0.113.5:80", nil), privateip.ErrDenied)
		require.ErrorIs(t, dialer.Control("tcp", "127.0.0.1:80", nil), privateip.ErrDenied)
		require.NoError(t, dialer.Control("tcp", "198.51.100.5:80", nil))
		require.NoError(t, dialer.Control("tcp", "10.0.0.1:80", nil))
	})

	t.Run("invalid ranges", func(t *testing.T) {
		conf := config.New()
		conf.Set("FileManager.blockPrivateIPs", true)
		conf.Set("privateIPRanges", "not-a-cidr")
		require.Nil(t, privateip.NewFileManagerDialer(conf, "MINIO"))
	})
}

func TestNewWarehouseDialer(t *testing.T) {
	for _, tc := range []struct {
		name                string
		settings            map[string]any
		postgres, mssql     string // expected mode: off, report or block
		postgresDestination string
	}{
		{"default", nil, "off", "off", "off"},
		{"router settings have no effect", map[string]any{"Router.blockPrivateIPs": true, "Router.postgres.blockPrivateIPs": true}, "off", "off", "off"},
		{"all types", map[string]any{"Warehouse.privateIPMode": "block"}, "block", "block", "block"},
		{"report", map[string]any{"Warehouse.privateIPMode": "report"}, "report", "report", "report"},
		{"unknown mode", map[string]any{"Warehouse.privateIPMode": "on"}, "off", "off", "off"},
		{"one type", map[string]any{"Warehouse.postgres.privateIPMode": "block"}, "block", "off", "block"},
		{"all except one type", map[string]any{"Warehouse.privateIPMode": "block", "Warehouse.postgres.privateIPMode": "off"}, "off", "block", "off"},
		{"one destination", map[string]any{"Warehouse.privateIPMode": "block", "Warehouse.postgres.dest.privateIPMode": "report"}, "block", "block", "report"},
		{"invalid ranges", map[string]any{"Warehouse.privateIPMode": "block", "privateIPRanges": "not-a-cidr"}, "off", "off", "off"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conf := config.New()
			for key, value := range tc.settings {
				conf.Set(key, value)
			}
			mode := func(destType, destID string) string {
				dialer, report := privateip.NewWarehouseDialer(conf, destType, destID)
				switch {
				case dialer == nil:
					return "off"
				case report:
					return "report"
				}
				return "block"
			}
			require.Equal(t, tc.postgres, mode("postgres", "other"))
			require.Equal(t, tc.mssql, mode("mssql", "other"))
			require.Equal(t, tc.postgresDestination, mode("postgres", "dest"))
		})
	}

	t.Run("destination type ranges", func(t *testing.T) {
		conf := config.New()
		conf.Set("Warehouse.privateIPMode", "block")
		conf.Set("privateIPRanges", "10.0.0.0/8")
		conf.Set("Warehouse.postgres.privateIPRanges", "192.168.0.0/16")
		pg, _ := privateip.NewWarehouseDialer(conf, "postgres", "dest")
		require.ErrorIs(t, pg.Control("tcp", "192.168.1.1:80", nil), privateip.ErrDenied)
		require.NoError(t, pg.Control("tcp", "10.0.0.1:80", nil))
		ms, _ := privateip.NewWarehouseDialer(conf, "mssql", "dest")
		require.ErrorIs(t, ms.Control("tcp", "10.0.0.1:80", nil), privateip.ErrDenied)
	})
}
