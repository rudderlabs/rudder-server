// Package egress finds warehouse connections to private IPs, logging and counting each one, and refuses them in
// block mode.
package egress

import (
	"cmp"
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"net"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lib/pq"
	mssql "github.com/microsoft/go-mssqldb"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const defaultTimeout = 30 * time.Second

// Dialer finds connections to private IPs, and refuses them in block mode. A nil Dialer blocks nothing: its Open methods and Resolve behave
// as if there were no dialer.
type Dialer struct {
	*net.Dialer
	report bool
}

// NewDialer returns nil in off mode for the warehouse's destination, see privateip.NewWarehouseDialer. The type is
// spelled as in other Warehouse settings, e.g. Warehouse.redshift.
func NewDialer(conf *config.Config, stat stats.Stats, log logger.Logger, warehouse *model.Warehouse) *Dialer {
	destType := warehouse.Destination.DestinationDefinition.Name
	dialer, report := privateip.NewWarehouseDialer(conf, whutils.WHDestNameMap[destType], warehouse.Destination.ID)
	if dialer == nil {
		return nil
	}
	control := dialer.Control
	dialer.Control = func(network, address string, conn syscall.RawConn) error {
		err := control(network, address, conn)
		if !errors.Is(err, privateip.ErrDenied) {
			return err
		}
		log.Warnn("Found warehouse connection to a private IP",
			logger.NewStringField("address", address),
			logger.NewBoolField("blocked", !report),
			obskit.DestinationID(warehouse.Destination.ID),
			obskit.DestinationType(destType),
			obskit.WorkspaceID(warehouse.WorkspaceID),
		)
		whutils.WHCounterStat(stat, "warehouse_private_ip_found", warehouse,
			whutils.Tag{Name: "blocked", Value: strconv.FormatBool(!report)}).Increment()
		if report {
			return nil
		}
		return err
	}
	return &Dialer{Dialer: dialer, report: report}
}

// Refused reports whether err comes from a refused connection, also once it has lost its wrapping, e.g. through
// the notifier.
func Refused(err error) bool {
	return errors.Is(err, privateip.ErrDenied) || err != nil && strings.Contains(err.Error(), privateip.ErrDenied.Error())
}

// DialTimeout completes pq.Dialer.
func (d *Dialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.DialContext(ctx, network, address)
}

func (d *Dialer) OpenPostgres(dsn string) (*sql.DB, error) {
	if d == nil {
		return sql.Open("postgres", dsn)
	}
	connector, err := pq.NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	connector.Dialer(d)
	return sql.OpenDB(connector), nil
}

func (d *Dialer) OpenSQLServer(dsn string) (*sql.DB, error) {
	if d == nil {
		return sql.Open("sqlserver", dsn)
	}
	connector, err := mssql.NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	connector.Dialer = d
	return sql.OpenDB(connector), nil
}

// ClickHouseDialContext returns a clickhouse.Options.DialContext. The driver applies neither its dial timeout
// nor TLS to a custom one, so both are done here.
func (d *Dialer) ClickHouseDialContext(timeout time.Duration, tlsConfig *tls.Config) func(ctx context.Context, addr string) (net.Conn, error) {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, cmp.Or(timeout, defaultTimeout))
		defer cancel()
		if tlsConfig == nil {
			return d.DialContext(ctx, "tcp", addr)
		}
		return (&tls.Dialer{NetDialer: d.Dialer, Config: tlsConfig}).DialContext(ctx, "tcp", addr)
	}
}

// DBOptions returns the options that make a Databricks or Fabric client run the dialer's check on every IP it dials,
// or none for a nil Dialer.
func (d *Dialer) DBOptions() []sqlconnect.DBOption {
	if d == nil {
		return nil
	}
	return []sqlconnect.DBOption{sqlconnect.WithDialControl(d.Control)}
}

// Resolve is for clients that take no dialer. It returns an IP of host, or privateip.ErrDenied if any of its IPs
// is private. Connecting to the returned IP rather than to host keeps a second lookup from yielding another one. In
// report mode it returns host itself.
func (d *Dialer) Resolve(ctx context.Context, host string) (string, error) {
	if d == nil {
		return host, nil
	}
	ctx, cancel := context.WithTimeout(ctx, defaultTimeout)
	defer cancel()
	addrs, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return "", err
	}
	for _, addr := range addrs {
		if err := d.Control("tcp", net.JoinHostPort(addr.String(), "0"), nil); err != nil {
			return "", err
		}
	}
	if d.report {
		return host, nil // report mode leaves the connection as it was
	}
	return addrs[0].Unmap().String(), nil
}
