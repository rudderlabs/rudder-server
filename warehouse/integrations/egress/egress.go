// Package egress refuses warehouse connections to private IPs for destination types that have private IP blocking
// enabled, logging and counting each refusal.
package egress

import (
	"cmp"
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"net"
	"syscall"
	"time"

	"github.com/lib/pq"
	mssql "github.com/microsoft/go-mssqldb"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const defaultTimeout = 30 * time.Second

// Dialer refuses connections to private IPs. A nil Dialer blocks nothing: its Open methods and Resolve behave
// as if there were no dialer.
type Dialer struct {
	*net.Dialer
}

// NewDialer returns nil when private IPs aren't blocked for the warehouse's destination type, see
// privateip.NewWarehouseDialer. The type is spelled as in other Warehouse settings, e.g. Warehouse.redshift.
func NewDialer(conf *config.Config, stat stats.Stats, log logger.Logger, warehouse *model.Warehouse) *Dialer {
	destType := warehouse.Destination.DestinationDefinition.Name
	dialer := privateip.NewWarehouseDialer(conf, cmp.Or(whutils.WHDestNameMap[destType], destType))
	if dialer == nil {
		return nil
	}
	control := dialer.Control
	dialer.Control = func(network, address string, conn syscall.RawConn) error {
		err := control(network, address, conn)
		if errors.Is(err, privateip.ErrDenied) {
			log.Warnn("Blocked warehouse connection to a private IP",
				logger.NewStringField("address", address),
				obskit.DestinationID(warehouse.Destination.ID),
				obskit.DestinationType(destType),
				obskit.WorkspaceID(warehouse.WorkspaceID),
			)
			stat.NewTaggedStat("warehouse_private_ip_blocked", stats.CountType, stats.Tags{
				"module":      whutils.WAREHOUSE,
				"destType":    destType,
				"destID":      warehouse.Destination.ID,
				"workspaceId": warehouse.WorkspaceID,
			}).Increment()
		}
		return err
	}
	return &Dialer{Dialer: dialer}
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

// Resolve is for clients that take no dialer. It returns an IP of host, or privateip.ErrDenied if any of its IPs
// is private. Connecting to the returned IP rather than to host keeps a second lookup from yielding another one.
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
	return addrs[0].Unmap().String(), nil
}
