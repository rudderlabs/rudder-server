package tunnelling

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"syscall"
	"testing"

	"github.com/ory/dockertest/v3"
	dc "github.com/ory/dockertest/v3/docker"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/sshserver"
	"github.com/rudderlabs/rudder-go-kit/testhelper/keygen"

	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/warehouse/internal/egress"
)

func TestConnect(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)

	// Start shared Docker network
	network, err := pool.Client.CreateNetwork(dc.CreateNetworkOptions{Name: "uploads_tunneling_network"})
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := pool.Client.RemoveNetwork(network.ID); err != nil {
			t.Logf("Error while removing Docker network: %v", err)
		}
	})

	privateKeyPath, publicKeyPath, err := keygen.NewRSAKeyPair(2048, keygen.SaveTo(t.TempDir()))
	require.NoError(t, err)

	postgresResource, err := postgres.Setup(pool, t, postgres.WithNetwork(network))
	require.NoError(t, err)
	sshServerResource, err := sshserver.Setup(pool, t,
		sshserver.WithPublicKeyPath(publicKeyPath),
		sshserver.WithCredentials("linuxserver.io", ""),
		sshserver.WithDockerNetwork(network),
	)
	require.NoError(t, err)

	postgresContainer, err := pool.Client.InspectContainer(postgresResource.ContainerID)
	require.NoError(t, err)

	tunnelledHost := postgresContainer.NetworkSettings.Networks[network.Name].IPAddress
	tunnelledDatabase := "jobsdb"
	tunnelledUser := "rudder"
	tunnelledPassword := "password"
	tunnelledSSHUser := "linuxserver.io"
	tunnelledSSHHost := "localhost"
	tunnelledSSHPort := strconv.Itoa(sshServerResource.Port)
	tunnelledPrivateKey, err := os.ReadFile(privateKeyPath)
	require.NoError(t, err)
	untrustedKeyPath, _, err := keygen.NewRSAKeyPair(2048, keygen.SaveTo(t.TempDir()))
	require.NoError(t, err)
	untrustedPrivateKey, err := os.ReadFile(untrustedKeyPath)
	require.NoError(t, err)

	testCases := []struct {
		name          string
		dsn           string
		config        Config
		errorContains string
	}{
		{
			name:          "empty config",
			dsn:           "dsn",
			config:        Config{},
			errorContains: ErrMissingKey.Error(),
		},
		{
			name: "invalid config",
			dsn:  "dsn",
			config: Config{
				sshUser:       "user",
				sshHost:       "host",
				sshPort:       22,
				sshPrivateKey: "privateKey",
			},
			errorContains: "unexpected type: sshPort expected string",
		},
		{
			name: "missing sshUser",
			dsn:  "dsn",
			config: Config{
				sshHost:       "host",
				sshPort:       "port",
				sshPrivateKey: "privateKey",
			},
			errorContains: ErrMissingKey.Error(),
		},
		{
			name: "missing sshHost",
			dsn:  "dsn",
			config: Config{
				sshUser:       "user",
				sshPort:       "port",
				sshPrivateKey: "privateKey",
			},
			errorContains: ErrMissingKey.Error(),
		},
		{
			name: "missing sshPort",
			dsn:  "dsn",
			config: Config{
				sshUser:       "user",
				sshHost:       "host",
				sshPrivateKey: "privateKey",
			},
			errorContains: ErrMissingKey.Error(),
		},
		{
			name: "missing sshPrivateKey",
			dsn:  "dsn",
			config: Config{
				sshUser: "user",
				sshHost: "host",
				sshPort: "port",
			},
			errorContains: ErrMissingKey.Error(),
		},
		{
			name: "invalid sshPort",
			dsn:  "dsn",
			config: Config{
				sshUser:       "user",
				sshHost:       "host",
				sshPort:       "port",
				sshPrivateKey: "privateKey",
			},
			errorContains: `parsing "port": invalid syntax`,
		},
		{
			name: "invalid dsn",
			dsn:  "postgres://user:password@host:5439/db?query1=val1&query2=val2",
			config: Config{
				sshUser:       tunnelledSSHUser,
				sshHost:       tunnelledSSHHost,
				sshPort:       tunnelledSSHPort,
				sshPrivateKey: string(tunnelledPrivateKey),
			},
			errorContains: "connection reset by peer",
		},
		{
			name: "untrusted ssh key",
			dsn:  "postgres://user:password@host:5439/db",
			config: Config{
				sshUser:       tunnelledSSHUser,
				sshHost:       tunnelledSSHHost,
				sshPort:       tunnelledSSHPort,
				sshPrivateKey: string(untrustedPrivateKey),
			},
			errorContains: ErrSSHAuthFailed.Error(),
		},
		{
			name: "valid dsn",
			dsn: fmt.Sprintf(
				"postgres://%s:%s@%s:5432/%s?sslmode=disable",
				tunnelledUser, tunnelledPassword, tunnelledHost, tunnelledDatabase,
			),
			config: Config{
				sshUser:       tunnelledSSHUser,
				sshHost:       tunnelledSSHHost,
				sshPort:       tunnelledSSHPort,
				sshPrivateKey: string(tunnelledPrivateKey),
			},
			errorContains: "", // No error expected
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Connect(tc.dsn, tc.config, nil)
			if tc.errorContains != "" {
				require.Nil(t, db)
				require.ErrorContains(t, err, tc.errorContains)
			} else {
				require.NoError(t, err)
				require.NotNil(t, db)
			}
		})
	}
}

func TestConnectErrorsDoNotLeakDSN(t *testing.T) {
	const privateKey = "-----BEGIN OPENSSH PRIVATE KEY-----SECRETKEYMATERIAL"

	t.Run("malformed ssh user", func(t *testing.T) {
		db, err := Connect("postgres://user:SECRETDBPASSWORD@db:5432/x?sslmode=disable", Config{
			sshUser: "ro%zzot", sshHost: "bastion", sshPort: "22", sshPrivateKey: privateKey,
		}, nil)
		require.Nil(t, db)
		require.ErrorIs(t, err, ErrOpeningTunnel)
		require.NotContains(t, err.Error(), "SECRETKEYMATERIAL")
		require.NotContains(t, err.Error(), "SECRETDBPASSWORD")
	})
	t.Run("unparsable warehouse dsn", func(t *testing.T) {
		db, err := Connect("postgres://user:SECRETDBPASSWORD@db:5432/x\x7f", Config{
			sshUser: "user", sshHost: "bastion", sshPort: "22", sshPrivateKey: privateKey,
		}, nil)
		require.Nil(t, db)
		require.ErrorIs(t, err, ErrEncodingDSN)
		require.NotContains(t, err.Error(), "SECRETDBPASSWORD")
	})
}

func TestConnectClassifiesTunnelErrors(t *testing.T) {
	keyPath, _, err := keygen.NewRSAKeyPair(2048, keygen.SaveTo(t.TempDir()))
	require.NoError(t, err)
	key, err := os.ReadFile(keyPath)
	require.NoError(t, err)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedPort := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	require.NoError(t, listener.Close())

	const dsn = "postgres://user:SECRETDBPASSWORD@db:5432/x?sslmode=disable"
	testCases := []struct {
		name    string
		config  Config
		wantErr error
	}{
		{
			name:    "host not found",
			config:  Config{sshUser: "user", sshHost: "rudder-test-bastion.invalid", sshPort: "22", sshPrivateKey: string(key)},
			wantErr: ErrSSHHostNotFound,
		},
		{
			name:    "host unreachable",
			config:  Config{sshUser: "user", sshHost: "127.0.0.1", sshPort: closedPort, sshPrivateKey: string(key)},
			wantErr: ErrSSHUnreachable,
		},
		{
			name:    "invalid private key",
			config:  Config{sshUser: "user", sshHost: "127.0.0.1", sshPort: closedPort, sshPrivateKey: "not-a-key"},
			wantErr: ErrSSHInvalidKey,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Connect(dsn, tc.config, nil)
			require.Nil(t, db)
			require.Equal(t, tc.wantErr, err)
			require.NotContains(t, err.Error(), "PRIVATE KEY")
			require.NotContains(t, err.Error(), "SECRETDBPASSWORD")
		})
	}
}

func TestConnectChecksSSHHost(t *testing.T) {
	keyPath, _, err := keygen.NewRSAKeyPair(2048, keygen.SaveTo(t.TempDir()))
	require.NoError(t, err)
	key, err := os.ReadFile(keyPath)
	require.NoError(t, err)

	for _, address := range []string{"127.0.0.1", "::1"} {
		t.Run(address, func(t *testing.T) {
			listener, err := net.Listen("tcp", net.JoinHostPort(address, "0"))
			if err != nil {
				t.Skipf("listening on %s: %v", address, err)
			}
			defer func() { _ = listener.Close() }()
			accepted := make(chan struct{}, 1)
			go func() {
				if conn, err := listener.Accept(); err == nil {
					accepted <- struct{}{}
					_ = conn.Close()
				}
			}()
			conf := Config{
				sshUser: "user", sshHost: address, sshPort: strconv.Itoa(listener.Addr().(*net.TCPAddr).Port), sshPrivateKey: string(key),
			}
			const dsn = "postgres://user:password@db:5432/x?sslmode=disable"

			denying := &egress.Dialer{Dialer: &net.Dialer{Control: privateip.Control(nil)}}
			_, err = Connect(dsn, conf, denying)
			require.ErrorIs(t, err, privateip.ErrDenied)
			require.Empty(t, accepted)

			allowing := &egress.Dialer{Dialer: &net.Dialer{Control: func(string, string, syscall.RawConn) error { return nil }}}
			_, err = Connect(dsn, conf, allowing)
			require.Error(t, err, "the listener is not an SSH server")
			require.NotErrorIs(t, err, privateip.ErrDenied)
			require.Len(t, accepted, 1)
		})
	}
}

func TestConnectRefusesInvalidSSHUserAndHost(t *testing.T) {
	for _, c := range []string{"/", "?", "#"} {
		for _, config := range []Config{
			{sshUser: "user" + c + "x", sshHost: "bastion", sshPort: "22", sshPrivateKey: "key"},
			{sshUser: "user", sshHost: "bastion" + c + "x", sshPort: "22", sshPrivateKey: "key"},
		} {
			db, err := Connect("postgres://user:password@db:5432/x?sslmode=disable", config, nil)
			require.Nil(t, db)
			require.ErrorIs(t, err, ErrInvalidSSHHost, "user %q, host %q", config[sshUser], config[sshHost])
		}
	}
}
