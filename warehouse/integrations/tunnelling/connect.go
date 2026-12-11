package tunnelling

import (
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"

	stunnel "github.com/rudderlabs/sql-tunnels/driver/ssh"

	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

var (
	ErrMissingKey     = errors.New("missing mandatory key")
	ErrUnexpectedType = errors.New("unexpected type")
	ErrInvalidValue   = errors.New("invalid value")
	ErrEncodingDSN    = errors.New("encoding ssh tunnel dsn")
	ErrOpeningTunnel  = errors.New("opening ssh tunnel connection")

	// RFC 3986 userinfo characters minus ':' and '%', which would change how the user is parsed.
	sshUserRegex = regexp.MustCompile(`^[A-Za-z0-9._~!$&'()*+,;=@-]{1,128}$`)
	sshHostRegex = regexp.MustCompile(`^[A-Za-z0-9.-]{1,253}$`)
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

// Connect establishes a database connection over an SSH tunnel.
func Connect(dsn string, config Config) (*sql.DB, error) {
	tunnelConfig, err := extractTunnelConfig(config)
	if err != nil {
		return nil, fmt.Errorf("reading ssh tunnel config: %w", err)
	}

	// The encoded DSN carries the ssh private key and the warehouse credentials, so errors from
	// encoding and opening it are replaced rather than wrapped: they must never reach a caller.
	encodedDSN, err := tunnelConfig.EncodeWithDSN(dsn)
	if err != nil {
		return nil, ErrEncodingDSN
	}

	db, err := sql.Open("sql+ssh", encodedDSN)
	if err != nil {
		return nil, ErrOpeningTunnel
	}

	err = db.Ping()
	if err != nil {
		return nil, fmt.Errorf("pinging warehouse connection: %w", err)
	}

	return db, nil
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

	if !sshUserRegex.MatchString(*user) {
		return nil, fmt.Errorf("%w: %s", ErrInvalidValue, sshUser)
	}
	if !sshHostRegex.MatchString(*host) {
		return nil, fmt.Errorf("%w: %s", ErrInvalidValue, sshHost)
	}

	portInt, err := strconv.Atoi(*port)
	if err != nil || portInt < 1 || portInt > 65535 {
		return nil, fmt.Errorf("%w: %s", ErrInvalidValue, sshPort)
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
