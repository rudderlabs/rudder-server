package validations

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/lib/pq"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"
	"golang.org/x/oauth2"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
	whclickhouse "github.com/rudderlabs/rudder-server/warehouse/integrations/clickhouse"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/tunnelling"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestPublicError(t *testing.T) {
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("10.0.0.1:5432: connection refused")}
	_, fileErr := os.Open("/does/not/exist")
	permissionErr := &pq.Error{Code: "42501", Message: "permission denied"}
	connecting := func(err error) error { return &warehouseError{err: err, connecting: true} }
	querying := func(err error) error { return fmt.Errorf("create table: %w", &warehouseError{err: err}) }

	malformedKey := &url.Error{Op: "Post", URL: "https://oauth2.googleapis.com/token", Err: errors.New("private key should be a PEM or plain PKCS1 or PKCS8")}
	for name, tc := range map[string]struct {
		destType string
		err      error
		want     error // nil when the error is kept
	}{
		"dial":                                {warehouseutils.POSTGRES, connecting(dialErr), errConnection},
		"dial in a later step":                {warehouseutils.POSTGRES, querying(dialErr), errConnection},
		"dial of an API warehouse":            {warehouseutils.SNOWFLAKE, connecting(dialErr), errConnection},
		"dial of a bucket":                    {warehouseutils.POSTGRES, fmt.Errorf("upload file: %w", dialErr), errConnection},
		"lookup":                              {warehouseutils.MSSQL, connecting(&net.DNSError{Name: "db.internal"}), errConnection},
		"blocked private IP":                  {warehouseutils.POSTGRES, connecting(privateip.ErrDenied), errConnection},
		"connection closed":                   {warehouseutils.POSTGRES, connecting(fmt.Errorf("pinging: %w", io.EOF)), errConnection},
		"timeout":                             {warehouseutils.POSTGRES, connecting(context.DeadlineExceeded), errConnection},
		"no TLS":                              {warehouseutils.POSTGRES, connecting(pq.ErrSSLNotSupported), errConnection},
		"postgres password":                   {warehouseutils.POSTGRES, connecting(&pq.Error{Code: "28P01"}), errAuthentication},
		"postgres password in later step":     {warehouseutils.POSTGRES, querying(&pq.Error{Code: "28P01"}), errAuthentication},
		"postgres database":                   {warehouseutils.POSTGRES, connecting(&pq.Error{Code: "3D000"}), errDatabase},
		"postgres other connection error":     {warehouseutils.POSTGRES, connecting(&pq.Error{Code: "53300", Message: "x"}), errConnection},
		"mssql password":                      {warehouseutils.MSSQL, connecting(mssql.Error{Number: 18456}), errAuthentication},
		"mssql database":                      {warehouseutils.AzureSynapse, connecting(mssql.Error{Number: 4060}), errDatabase},
		"clickhouse password":                 {warehouseutils.CLICKHOUSE, connecting(&clickhouse.Exception{Code: 516}), errAuthentication},
		"untyped handshake error":             {warehouseutils.POSTGRES, connecting(errors.New(`pq: unknown response for startup: 'H'`)), errConnection},
		"untyped handshake in later step":     {warehouseutils.MSSQL, querying(errors.New("login error: x")), errConnection},
		"token response":                      {warehouseutils.BQ, &url.Error{Op: "Post", Err: &oauth2.RetrieveError{Body: []byte("internal"), Response: &http.Response{}}}, errAuthentication},
		"permission denied in later step":     {warehouseutils.POSTGRES, querying(permissionErr), nil},
		"postgres no connect permission":      {warehouseutils.POSTGRES, connecting(permissionErr), errPermission},
		"timeout of an API warehouse":         {warehouseutils.SNOWFLAKE, querying(context.DeadlineExceeded), nil},
		"local file":                          {warehouseutils.POSTGRES, fileErr, nil},
		"blocked setting":                     {warehouseutils.GCS, testconfig.ErrBlocked, nil},
		"tunnel":                              {warehouseutils.POSTGRES, connecting(tunnelling.ErrSSHAuthFailed), errTunnel},
		"tunnel key":                          {warehouseutils.POSTGRES, connecting(tunnelling.ErrSSHInvalidKey), nil},
		"tunnel user or host":                 {warehouseutils.POSTGRES, connecting(tunnelling.ErrInvalidSSHHost), nil},
		"tunnel host refused":                 {warehouseutils.POSTGRES, connecting(fmt.Errorf("%w: checking ssh host: %w", tunnelling.ErrOpeningTunnel, privateip.ErrDenied)), errTunnel},
		"malformed key isn't a network error": {warehouseutils.BQ, connecting(malformedKey), nil},
		"redshift password":                   {warehouseutils.RS, connecting(errors.New("handshake")), errConnection},
		"clickhouse partition type":           {warehouseutils.CLICKHOUSE, querying(whclickhouse.ErrInvalidPartitionType), nil},
		"message of an API warehouse":         {warehouseutils.BQ, connecting(errors.New("project not found")), nil},
	} {
		t.Run(name, func(t *testing.T) {
			want := tc.want
			if want == nil {
				want = tc.err
			}
			dest := &backendconfig.DestinationT{DestinationDefinition: backendconfig.DestinationDefinitionT{Name: tc.destType}}
			require.Equal(t, want, publicError(dest, tc.err))
		})
	}

	t.Run("redshift IAM keeps its errors", func(t *testing.T) {
		dest := &backendconfig.DestinationT{
			DestinationDefinition: backendconfig.DestinationDefinitionT{Name: warehouseutils.RS},
			Config:                map[string]any{"useIAMForAuth": true},
		}
		for _, err := range []error{connecting(errors.New("AssumeRole: AccessDenied")), querying(context.DeadlineExceeded)} {
			require.Equal(t, err, publicError(dest, err))
		}
	})
}

func validateStep(t *testing.T, destType, step string, cfg map[string]any) *DestinationValidationResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	return validateDestination(ctx, &backendconfig.DestinationT{
		ID:                    "dest",
		DestinationDefinition: backendconfig.DestinationDefinitionT{Name: destType},
		Config:                cfg,
	}, step)
}

// Every step connects, so a caller must not learn what is listening on a host from any of them.
func TestValidate_DoesNotRevealWhatIsListening(t *testing.T) {
	misc.Init()
	warehouseutils.Init()
	Init()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := &http.Server{Handler: http.NotFoundHandler(), ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	for _, destType := range []string{
		warehouseutils.POSTGRES, warehouseutils.RS, warehouseutils.MSSQL, warehouseutils.AzureSynapse, warehouseutils.CLICKHOUSE,
	} {
		for _, step := range []string{"2", "3", "4", "5"} {
			t.Run(destType+" step "+step, func(t *testing.T) {
				res := validateStep(t, destType, step, map[string]any{
					"host": "127.0.0.1", "port": strconv.Itoa(listener.Addr().(*net.TCPAddr).Port),
					"database": "db", "user": "user", "password": "password", "namespace": "ns", "sslMode": "disable",
				})
				require.False(t, res.Success)
				require.Equal(t, errConnection.Error(), res.Error)
				require.Equal(t, res.Error, res.Steps[0].Error)
			})
		}
	}

	t.Run("through an SSH tunnel", func(t *testing.T) {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		block, err := ssh.MarshalPrivateKey(key, "")
		require.NoError(t, err)
		signer, err := ssh.NewSignerFromKey(key)
		require.NoError(t, err)

		sshListener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = sshListener.Close() })
		sshConfig := &ssh.ServerConfig{PublicKeyCallback: func(ssh.ConnMetadata, ssh.PublicKey) (*ssh.Permissions, error) {
			return nil, errors.New("denied")
		}}
		sshConfig.AddHostKey(signer)
		go func() {
			for {
				conn, err := sshListener.Accept()
				if err != nil {
					return
				}
				go func() { _, _, _, _ = ssh.NewServerConn(conn, sshConfig) }()
			}
		}()

		closed, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		require.NoError(t, closed.Close())

		for name, addr := range map[string]net.Addr{
			"closed port":   closed.Addr(),
			"other service": listener.Addr(),
			"ssh server":    sshListener.Addr(),
			"unknown host":  nil,
		} {
			t.Run(name, func(t *testing.T) {
				host, port := "no-such-host.invalid", "22"
				if addr != nil {
					host, port = "127.0.0.1", strconv.Itoa(addr.(*net.TCPAddr).Port)
				}
				res := validateStep(t, warehouseutils.POSTGRES, "2", map[string]any{
					"host": "db.example.com", "port": "5432", "database": "db", "user": "user", "password": "password", "namespace": "ns", "sslMode": "disable",
					"useSSH": true, "sshHost": host, "sshPort": port, "sshUser": "user", "sshPrivateKey": string(pem.EncodeToMemory(block)),
				})
				require.False(t, res.Success)
				require.Equal(t, errTunnel.Error(), res.Error)
			})
		}
	})
}

func TestValidate_GCSTokenURI(t *testing.T) {
	misc.Init()
	warehouseutils.Init()
	Init()

	const internalBody = "internal service response"
	var requests atomic.Int64
	internal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, internalBody, http.StatusNotFound)
	}))
	t.Cleanup(internal.Close)
	attacker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, internal.URL, http.StatusSeeOther)
	}))
	t.Cleanup(attacker.Close)

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	credentials, err := jsonrs.Marshal(map[string]string{
		"type": "service_account", "client_email": "a@b.iam.gserviceaccount.com", "private_key_id": "id", "project_id": "p",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})),
		"token_uri":   attacker.URL,
	})
	require.NoError(t, err)
	cfg := map[string]any{"bucketProvider": "GCS", "bucketName": "b", "credentials": string(credentials)}

	t.Run("block: no request is made", func(t *testing.T) {
		t.Setenv(config.ConfigKeyToEnv(config.DefaultEnvPrefix, "Google.tokenURIMode"), "block")
		res := validateStep(t, warehouseutils.POSTGRES, "1", cfg)
		require.False(t, res.Success)
		require.Contains(t, res.Error, testconfig.ErrTokenURI.Error())
		require.Zero(t, requests.Load())
	})

	t.Run("off: the response isn't returned", func(t *testing.T) {
		res := validateStep(t, warehouseutils.POSTGRES, "1", cfg)
		require.False(t, res.Success)
		require.Positive(t, requests.Load())
		require.NotContains(t, res.Error, internalBody)
		require.Equal(t, errAuthentication.Error(), res.Error)
	})
}
