package clickhouse

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strings"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/rudderlabs/rudder-server/warehouse/integrations/egress"
	sqlmw "github.com/rudderlabs/rudder-server/warehouse/integrations/middleware/sqlquerywrapper"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/logfield"
)

// unknownDatabase is ClickHouse's UNKNOWN_DATABASE error code.
const unknownDatabase = 81

// s3CredentialsRegex masks the credentials that loadByCopyCommand passes to
// the s3 table function. Without it the middleware logs the statement verbatim
// once it crosses the slow query threshold, which a full table copy does
// routinely. They are positional single-quoted arguments rather than named
// ones, and there are two of them or three when a session token is included,
// so the pattern collapses everything between the location and the format.
// Each argument is a SQL string literal, so it can itself contain a doubled
// quote: matching only [^'] would stop at that quote and leave the credentials
// unmasked, which matters because a MinIO secret access key is customer
// supplied and may contain one.
var s3CredentialsRegex = map[string]string{
	`(s3\(\s*'(?:[^']|'')*',\s*)(?:'(?:[^']|'')*',\s*)+('CSV')`: `${1}'***', ${2}`,
}

// connect opens a connection and wraps it in the shared middleware.
// includeDatabase is false when connecting in order to create the database.
func (ch *Clickhouse) connect(includeDatabase bool) (*sqlmw.DB, error) {
	opts := &clickhouse.Options{
		Addr: []string{net.JoinHostPort(
			ch.Warehouse.GetStringDestinationConfig(ch.conf, model.HostSetting),
			ch.Warehouse.GetStringDestinationConfig(ch.conf, model.PortSetting),
		)},
		Auth: clickhouse.Auth{
			Username: ch.Warehouse.GetStringDestinationConfig(ch.conf, model.UserSetting),
			Password: ch.Warehouse.GetStringDestinationConfig(ch.conf, model.PasswordSetting),
		},
		Protocol:    clickhouse.Native, // default protocol is TCP
		DialTimeout: ch.connectTimeout,
		ReadTimeout: ch.config.readTimeout,
		Debug:       ch.config.queryDebugLogs,
	}
	if includeDatabase {
		opts.Auth.Database = ch.Warehouse.GetStringDestinationConfig(ch.conf, model.DatabaseSetting)
	}
	if ch.Warehouse.GetBoolDestinationConfig(model.SecureSetting) {
		tlsConfig, err := ch.tlsConfig()
		if err != nil {
			return nil, fmt.Errorf("creating TLS config: %w", err)
		}
		opts.TLS = tlsConfig
	}
	if ch.config.compress {
		opts.Compression = &clickhouse.Compression{Method: clickhouse.CompressionLZ4}
	}

	if dialer := egress.NewDialer(ch.conf, ch.stats, ch.logger, &ch.Warehouse); dialer != nil {
		opts.DialContext = dialer.ClickHouseDialContext(opts.DialTimeout, opts.TLS)
	}

	db := clickhouse.OpenDB(opts)
	db.SetMaxOpenConns(ch.config.poolSize)
	db.SetMaxIdleConns(ch.config.poolSize)
	// A load commits one block per transaction, so every block takes a
	// connection from the pool. Without a lifetime, a connection the server
	// closed while it sat idle stays in the pool and the first write on it
	// fails as driver: bad connection — which database/sql cannot retry once
	// the connection is bound to a transaction.
	db.SetConnMaxIdleTime(ch.config.connMaxIdleTime)
	db.SetConnMaxLifetime(ch.config.connMaxLifetime)

	return sqlmw.New(
		db,
		sqlmw.WithStats(ch.stats),
		sqlmw.WithLogger(ch.logger),
		sqlmw.WithKeyAndValues(
			logfield.SourceID, ch.Warehouse.Source.ID,
			logfield.SourceType, ch.Warehouse.Source.SourceDefinition.Name,
			logfield.DestinationID, ch.Warehouse.Destination.ID,
			logfield.DestinationType, ch.Warehouse.Destination.DestinationDefinition.Name,
			logfield.WorkspaceID, ch.Warehouse.WorkspaceID,
			logfield.Namespace, ch.Namespace,
		),
		sqlmw.WithQueryTimeout(ch.connectTimeout),
		sqlmw.WithSlowQueryThreshold(ch.config.slowQueryThreshold),
		sqlmw.WithSecretsRegex(s3CredentialsRegex),
	), nil
}

func (ch *Clickhouse) tlsConfig() (*tls.Config, error) {
	conf := &tls.Config{
		InsecureSkipVerify: ch.Warehouse.GetBoolDestinationConfig(model.SkipVerifySetting),
		MinVersion:         tls.VersionTLS12,
	}

	certificate := ch.Warehouse.GetStringDestinationConfig(ch.conf, model.CACertificateSetting)
	if strings.TrimSpace(certificate) == "" {
		return conf, nil
	}

	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM([]byte(certificate)) {
		return nil, errAppendingCACertificate
	}
	conf.RootCAs = caCertPool
	return conf, nil
}

// isUnknownDatabase reports whether err is ClickHouse's UNKNOWN_DATABASE, which
// FetchSchema treats as an empty schema rather than a failure.
func isUnknownDatabase(err error) bool {
	if chErr, ok := errors.AsType[*clickhouse.Exception](err); ok {
		return chErr.Code == unknownDatabase
	}
	return false
}
