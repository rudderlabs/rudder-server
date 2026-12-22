package tunnelling

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"

	stunnel "github.com/rudderlabs/rudder-go-kit/sqltunnels/driver/ssh"

	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/egress"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

var (
	ErrMissingKey      = errors.New("missing mandatory key")
	ErrUnexpectedType  = errors.New("unexpected type")
	ErrEncodingDSN     = errors.New("encoding ssh tunnel dsn")
	ErrOpeningTunnel   = errors.New("opening ssh tunnel connection")
	ErrSSHHostNotFound = errors.New("ssh host not found")
	ErrSSHUnreachable  = errors.New("ssh host unreachable")
	ErrSSHAuthFailed   = errors.New("ssh authentication failed")
	ErrSSHInvalidKey   = errors.New("invalid ssh private key")
)

const (
	sshUser       = "sshUser"
	sshPort       = "sshPort"
	sshHost       = "sshHost"
	sshPrivateKey = "sshPrivateKey"
)

type (
	Config     map[string]any
	TunnelInfo struct {
		Config Config
	}
)

// ExtractTunnelInfoFromDestinationConfig extracts TunnelInfo from destination config if tunnel is enabled for the destination.
func ExtractTunnelInfoFromDestinationConfig(config Config) *TunnelInfo {
	if tunnelEnabled := whutils.ReadAsBool("useSSH", config); !tunnelEnabled {
		return nil
	}

	return &TunnelInfo{
		Config: config,
	}
}

// Connect establishes a database connection over an SSH tunnel. dialer checks the SSH host only: the warehouse host
// is reached from the customer's network.
func Connect(dsn string, config Config, dialer *egress.Dialer) (*sql.DB, error) {
	tunnelConfig, err := extractTunnelConfig(config)
	if err != nil {
		return nil, fmt.Errorf("reading ssh tunnel config: %w", err)
	}

	if dialer != nil {
		sshAddr, err := dialer.Resolve(context.Background(), tunnelConfig.Host)
		if errors.Is(err, privateip.ErrDenied) {
			return nil, fmt.Errorf("checking ssh host: %w", err)
		}
		if err != nil {
			return nil, classifyTunnelError(err)
		}
		if ip, parseErr := netip.ParseAddr(sshAddr); parseErr == nil && ip.Is6() {
			sshAddr = "[" + sshAddr + "]" // EncodeWithDSN joins host and port without brackets
		}
		tunnelConfig.Host = sshAddr
	}

	// Do not wrap these errors: they can contain credentials.
	encodedDSN, err := tunnelConfig.EncodeWithDSN(dsn)
	if err != nil {
		return nil, ErrEncodingDSN
	}

	db, err := sql.Open("sql+ssh", encodedDSN)
	if err != nil {
		return nil, classifyTunnelError(err)
	}

	err = db.Ping()
	if err != nil {
		return nil, fmt.Errorf("pinging warehouse connection: %w", err)
	}

	return db, nil
}

// classifyTunnelError maps an error from opening the tunnel to a fixed error per failure class.
func classifyTunnelError(err error) error {
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return ErrSSHHostNotFound
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "parsing private key"):
		return ErrSSHInvalidKey
	case strings.Contains(msg, "unable to authenticate"):
		return ErrSSHAuthFailed
	}
	if _, ok := errors.AsType[*net.OpError](err); ok {
		return ErrSSHUnreachable
	}
	return ErrOpeningTunnel
}

func extractTunnelConfig(config Config) (*stunnel.Config, error) {
	var user, host, port, privateKey *string
	var err error

	if user, err = readString(sshUser, config); err != nil {
		return nil, err
	}
	if host, err = readString(sshHost, config); err != nil {
		return nil, err
	}
	if port, err = readString(sshPort, config); err != nil {
		return nil, err
	}
	if privateKey, err = readString(sshPrivateKey, config); err != nil {
		return nil, err
	}

	portInt, err := strconv.Atoi(*port)
	if err != nil {
		return nil, err
	}

	return &stunnel.Config{
		User:       *user,
		Host:       *host,
		PrivateKey: []byte(*privateKey),
		Port:       portInt,
	}, nil
}

func readString(key string, config Config) (*string, error) {
	val, ok := config[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrMissingKey, key)
	}

	resp, ok := val.(string)
	if !ok {
		return nil, fmt.Errorf("%w: %s expected string", ErrUnexpectedType, key)
	}
	return &resp, nil
}
