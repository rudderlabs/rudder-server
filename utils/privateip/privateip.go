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
	"github.com/rudderlabs/rudder-go-kit/netutil"
)

// ErrDenied is returned by dials to an IP in the blocked ranges.
var ErrDenied = errors.New("access to private IPs is blocked")

// Enabled reports whether private IPs are blocked for destType, read from Router.<destType>.blockPrivateIPs,
// then Router.blockPrivateIPs.
func Enabled(conf *config.Config, destType string) bool {
	return conf.GetBoolVar(false, "Router."+destType+".blockPrivateIPs", "Router.blockPrivateIPs")
}

// NewDialer returns a dialer with the settings of http.DefaultTransport's dialer. When private IPs are blocked
// for destType, it refuses connections to the ranges in privateIPRanges.
func NewDialer(conf *config.Config, destType string) (*net.Dialer, error) {
	ranges, err := netutil.NewCidrRanges(strings.Split(conf.GetStringVar(netutil.DefaultPrivateIPRanges, "privateIPRanges"), ","))
	if err != nil {
		return nil, fmt.Errorf("loading private IP ranges: %w", err)
	}
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	if Enabled(conf, destType) {
		dialer.Control = Control(ranges)
	}
	return dialer, nil
}

// NewTransport returns a clone of http.DefaultTransport that dials with NewDialer.
func NewTransport(conf *config.Config, destType string) (*http.Transport, error) {
	defaultTransport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("typecast of http.DefaultTransport to *http.Transport failed")
	}
	dialer, err := NewDialer(conf, destType)
	if err != nil {
		return nil, err
	}
	transport := defaultTransport.Clone()
	transport.DialContext = dialer.DialContext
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
