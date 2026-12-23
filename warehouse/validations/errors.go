package validations

import (
	"context"
	"crypto/tls"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"slices"

	"cloud.google.com/go/auth"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/lib/pq"
	mssql "github.com/microsoft/go-mssqldb"
	"golang.org/x/oauth2"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	whclickhouse "github.com/rudderlabs/rudder-server/warehouse/integrations/clickhouse"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/tunnelling"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// Fixed messages returned in place of connection errors; the original error is logged.
var (
	errConnection     = errors.New("unable to connect: check the host, port, network access and SSL settings")
	errAuthentication = errors.New("authentication failed: check the credentials, the SSL settings and that RudderStack's IPs are allowed")
	errPermission     = errors.New("permission denied: check that the user can connect to the database")
	errDatabase       = errors.New("database does not exist or is not accessible")
	errTunnel         = errors.New("unable to open the SSH tunnel: check the SSH host, port, user and key")
)

// tunnelErrors are the SSH tunnel's connection errors.
var tunnelErrors = []error{
	tunnelling.ErrSSHHostNotFound,
	tunnelling.ErrSSHUnreachable,
	tunnelling.ErrSSHAuthFailed,
	tunnelling.ErrOpeningTunnel,
}

// hostDestTypes are the destinations that connect to a host and port of the customer's choice.
var hostDestTypes = map[string]struct{}{
	warehouseutils.POSTGRES:     {},
	warehouseutils.RS:           {},
	warehouseutils.MSSQL:        {},
	warehouseutils.AzureSynapse: {},
	warehouseutils.CLICKHOUSE:   {},
}

// settingErrors describe the caller's own settings in fixed messages, so they are kept.
var settingErrors = []error{
	whclickhouse.ErrInvalidPartitionType,
	tunnelling.ErrMissingKey,
	tunnelling.ErrUnexpectedType,
	tunnelling.ErrEncodingDSN,
	tunnelling.ErrSSHInvalidKey,
	tunnelling.ErrInvalidSSHHost,
}

// warehouseError marks an error of the calls that connect to the warehouse: the setup, and the first call of a step.
type warehouseError struct {
	err        error
	connecting bool // the call does nothing but connect
}

func (e *warehouseError) Error() string { return e.err.Error() }
func (e *warehouseError) Unwrap() error { return e.err }

// publicError returns the error to show for a failed step. Connection errors are replaced by fixed messages; errors
// of a warehouse or bucket that was reached, such as missing permissions, are kept.
func publicError(dest *backendconfig.DestinationT, err error) error {
	host := connectsToHost(dest)
	if known := connectionError(err); known != nil {
		return known
	}
	// Timeouts of API warehouses are slow queries, not unreachable hosts.
	if host && errors.Is(err, context.DeadlineExceeded) {
		return errConnection
	}
	whErr, ok := errors.AsType[*warehouseError](err)
	if !ok || !host {
		return err
	}
	if slices.ContainsFunc(settingErrors, func(target error) bool { return errors.Is(err, target) }) {
		return err
	}
	if pqErr, ok := errors.AsType[*pq.Error](err); ok && whErr.connecting && pqErr.Code == "42501" { // insufficient_privilege
		return errPermission
	}
	// The drivers report many handshake failures as plain strings, so anything that isn't a server error is one.
	if whErr.connecting || !isServerError(err) {
		return errConnection
	}
	return err
}

// connectsToHost reports whether the destination connects to a host and port of the customer's choice.
func connectsToHost(dest *backendconfig.DestinationT) bool {
	destType := dest.DestinationDefinition.Name
	if _, ok := hostDestTypes[destType]; !ok {
		return false
	}
	// Redshift with IAM auth goes through the Data API of a region, not to a host: keep its AssumeRole errors.
	useIAM, _ := dest.Config[model.UseIAMForAuthSetting.String()].(bool)
	return destType != warehouseutils.RS || !useIAM
}

func isServerError(err error) bool {
	if _, ok := errors.AsType[*pq.Error](err); ok {
		return true
	}
	if _, ok := errors.AsType[mssql.Error](err); ok {
		return true
	}
	_, ok := errors.AsType[*clickhouse.Exception](err)
	return ok
}

// connectionError returns the fixed message for a recognised connection error, or nil.
func connectionError(err error) error {
	// Token exchange errors contain the response body, and can be wrapped in a net.Error.
	if _, ok := errors.AsType[*oauth2.RetrieveError](err); ok {
		return errAuthentication
	}
	if _, ok := errors.AsType[*auth.Error](err); ok {
		return errAuthentication
	}
	if slices.ContainsFunc(tunnelErrors, func(target error) bool { return errors.Is(err, target) }) {
		return errTunnel
	}
	if isServerError(err) {
		return serverConnectionError(err)
	}
	if isNetworkError(err) {
		return errConnection
	}
	return nil
}

// isNetworkError reports an error of reaching the host: resolving, dialling, the TLS handshake, or the connection
// dropping. A *url.Error is a net.Error whatever it wraps, such as a malformed key, so net.Error isn't matched.
func isNetworkError(err error) bool {
	if _, ok := errors.AsType[*net.OpError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return true
	}
	if _, ok := errors.AsType[tls.RecordHeaderError](err); ok {
		return true
	}
	return errors.Is(err, pq.ErrSSLNotSupported) ||
		errors.Is(err, privateip.ErrDenied) ||
		errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// serverConnectionError returns the fixed message for a server's refusal to open a session, or nil.
func serverConnectionError(err error) error {
	if pqErr, ok := errors.AsType[*pq.Error](err); ok {
		switch pqErr.Code.Class() {
		case "28": // invalid authorization
			return errAuthentication
		case "3D": // invalid catalog name
			return errDatabase
		}
	}
	if msErr, ok := errors.AsType[mssql.Error](err); ok {
		switch msErr.Number {
		case 18456: // login failed
			return errAuthentication
		case 4060: // cannot open database
			return errDatabase
		}
	}
	if chErr, ok := errors.AsType[*clickhouse.Exception](err); ok {
		switch chErr.Code {
		case 192, 193, 194, 516: // UNKNOWN_USER, WRONG_PASSWORD, REQUIRED_PASSWORD, AUTHENTICATION_FAILED
			return errAuthentication
		case 81: // UNKNOWN_DATABASE
			return errDatabase
		}
	}
	return nil
}
