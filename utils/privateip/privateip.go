// Package privateip refuses outgoing connections to private IP ranges for destinations that have private IP
// blocking enabled.
package privateip

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"syscall"
	"time"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/netutil"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"
)

var log = logger.NewLogger().Child("privateip")

// ErrDenied is returned by dials to an IP in the blocked ranges.
var ErrDenied = errors.New("access to private IPs is blocked")

// Enabled reports whether private IPs are blocked for destType, read from Router.<destType>.blockPrivateIPs,
// then Router.blockPrivateIPs.
func Enabled(conf *config.Config, destType string) bool {
	return conf.GetBoolVar(false, "Router."+destType+".blockPrivateIPs", "Router.blockPrivateIPs")
}

// NewDialer returns a dialer with the settings of http.DefaultTransport's dialer. When private IPs are blocked
// for destType, it refuses connections to the ranges from loadRanges, unless they are invalid, which is
// logged as an error and leaves the dialer without blocking.
func NewDialer(conf *config.Config, destType string) *net.Dialer {
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	if !Enabled(conf, destType) {
		return dialer
	}
	ranges, err := loadRanges(conf, destType)
	if err != nil {
		logInvalidRanges(logger.NewStringField("destType", destType), err)
		return dialer
	}
	dialer.Control = Control(ranges)
	return dialer
}

// NewClientDialer is for clients with dial settings of their own (timeouts, keep-alive): the dialer it
// returns only refuses connections to the ranges from loadRanges. It returns nil, so the client keeps its
// default dialer, when private IPs aren't blocked for destType or when the configured ranges are invalid;
// the latter is logged as an error.
func NewClientDialer(conf *config.Config, destType string) *net.Dialer {
	return newBlockingDialer(conf, Enabled(conf, destType), logger.NewStringField("destType", destType),
		"Router."+destType+".privateIPRanges", "privateIPRanges")
}

// loadRanges returns the IP ranges blocked for destType, read from Router.<destType>.privateIPRanges, then
// privateIPRanges, as comma-separated CIDRs.
func loadRanges(conf *config.Config, destType string) (netutil.CIDRs, error) {
	return parseRanges(conf.GetStringVar(netutil.DefaultPrivateIPRanges, "Router."+destType+".privateIPRanges", "privateIPRanges"))
}

func parseRanges(value string) (netutil.CIDRs, error) {
	ranges, err := netutil.NewCidrRanges(strings.Split(value, ","))
	if err != nil {
		return nil, fmt.Errorf("loading private IP ranges: %w", err)
	}
	return ranges, nil
}

// logInvalidRanges reports invalid blocked ranges; the message is stable so that it can be alerted on.
func logInvalidRanges(field logger.Field, err error) {
	log.Errorn("Invalid privateIPRanges, private IPs are not blocked", field, obskit.Error(err))
}

// NewFileManagerDialer is NewClientDialer for object storage file managers. Private IPs are blocked for
// provider when FileManager.<provider>.blockPrivateIPs, then FileManager.blockPrivateIPs, is set; the Router
// settings don't apply. It returns nil when they aren't blocked or when the ranges are invalid, which is
// logged as an error. The blocked ranges are read from privateIPRanges.
//
// The dialer only takes effect for MINIO, DIGITAL_OCEAN_SPACES and ALIBABA_OSS: go-kit's filemanager ignores
// it for other providers, whose customer endpoints are covered by testconfig's testConfigMode.
func NewFileManagerDialer(conf *config.Config, provider string) *net.Dialer {
	block := conf.GetBoolVar(false, "FileManager."+provider+".blockPrivateIPs", "FileManager.blockPrivateIPs")
	return newBlockingDialer(conf, block, logger.NewStringField("provider", provider), "privateIPRanges")
}

// NewWarehouseDialer is NewClientDialer for warehouse connections, in the mode read from
// Warehouse.<destType>.<destID>.privateIPMode, Warehouse.<destType>.privateIPMode, then Warehouse.privateIPMode: off (the
// default, and any other value), report or block; the Router settings don't apply. It returns nil in off mode or
// when the ranges are invalid, which is logged as an error. In report mode report is true: the dialer still refuses,
// and the caller lets those connections through. The ranges are read from Warehouse.<destType>.privateIPRanges, then
// privateIPRanges.
func NewWarehouseDialer(conf *config.Config, destType, destID string) (dialer *net.Dialer, report bool) {
	mode := conf.GetStringVar("off", "Warehouse."+destType+"."+destID+".privateIPMode", "Warehouse."+destType+".privateIPMode", "Warehouse.privateIPMode")
	dialer = newBlockingDialer(conf, mode == "report" || mode == "block", logger.NewStringField("destType", destType),
		"Warehouse."+destType+".privateIPRanges", "privateIPRanges")
	return dialer, dialer != nil && mode == "report"
}

// newBlockingDialer returns a dialer refusing the ranges read from rangeKeys, or nil when block is false or the
// ranges are invalid, which is logged as an error.
func newBlockingDialer(conf *config.Config, block bool, field logger.Field, rangeKeys ...string) *net.Dialer {
	if !block {
		return nil
	}
	ranges, err := parseRanges(conf.GetStringVar(netutil.DefaultPrivateIPRanges, rangeKeys...))
	if err != nil {
		logInvalidRanges(field, err)
		return nil
	}
	return &net.Dialer{Control: Control(ranges)}
}

// NewTransport returns a clone of http.DefaultTransport that dials with NewDialer.
func NewTransport(conf *config.Config, destType string) (*http.Transport, error) {
	defaultTransport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("typecast of http.DefaultTransport to *http.Transport failed")
	}
	transport := defaultTransport.Clone()
	transport.DialContext = NewDialer(conf, destType).DialContext
	return transport, nil
}

// Control is a net.Dialer Control function refusing connections to any IP in ranges, and to loopback and
// unspecified addresses, which reach the local host whatever the configured ranges. It runs after name
// resolution, on the address actually being connected to.
func Control(ranges netutil.CIDRs) func(network, address string, _ syscall.RawConn) error {
	return func(_, address string, _ syscall.RawConn) error {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return err
		}
		addr, err := netip.ParseAddr(host)
		if err != nil {
			return fmt.Errorf("parsing dialled address %q: %w", address, err)
		}
		addr = addr.WithZone("").Unmap()
		if addr.IsLoopback() || addr.IsUnspecified() || ranges.Contains(net.IP(addr.AsSlice())) {
			return ErrDenied
		}
		return nil
	}
}
