package geolocation

import (
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/ip2location/ip2location-go/v9"
)

const (
	ip2locationNotSupportedPrefix = "This parameter is unavailable"
	ip2locationInvalidIP          = "Invalid IP address."
	ip2locationIPv6NotSupported   = "IPv6 address missing in IPv4 BIN."
)

type ip2locationDBReader struct {
	db *ip2location.DB
}

// NewIP2LocationDBReader opens an IP2Location BIN database (LITE or commercial)
// at dbLoc and returns a GeoFetcher backed by it.
func NewIP2LocationDBReader(dbLoc string) (*ip2locationDBReader, error) {
	if _, err := os.Stat(dbLoc); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidDatabase, err)
	}

	db, err := ip2location.OpenDB(dbLoc)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidDatabase, err)
	}

	return &ip2locationDBReader{db: db}, nil
}

func (f *ip2locationDBReader) Locate(ip string) (GeoInfo, error) {
	if net.ParseIP(ip) == nil {
		return GeoInfo{}, ErrInvalidIP
	}

	rec, err := f.db.Get_all(ip)
	if err != nil {
		return GeoInfo{}, fmt.Errorf("reading geolocation for ip: %w", err)
	}

	return mapIP2LocationRecord(rec), nil
}

func (f *ip2locationDBReader) Close() error {
	f.db.Close()
	return nil
}

func mapIP2LocationRecord(rec ip2location.IP2Locationrecord) GeoInfo {
	var info GeoInfo

	if v := cleanIP2LocationField(rec.Country_short); v != "" {
		info.Country.ISOCode = v
	}
	if v := cleanIP2LocationField(rec.Country_long); v != "" {
		info.Country.Names = map[string]string{"en": v}
	}
	if v := cleanIP2LocationField(rec.City); v != "" {
		info.City.Names = map[string]string{"en": v}
	}
	if v := cleanIP2LocationField(rec.Region); v != "" {
		info.Subdivisions = []Subdivision{{Names: map[string]string{"en": v}}}
	}
	if v := cleanIP2LocationField(rec.Zipcode); v != "" {
		info.Postal.Code = v
	}
	if v := cleanIP2LocationField(rec.Timezone); v != "" {
		info.Location.Timezone = v
	}

	if rec.Latitude != 0 || rec.Longitude != 0 {
		lat := float64(rec.Latitude)
		lon := float64(rec.Longitude)
		info.Location.Latitude = &lat
		info.Location.Longitude = &lon
	}

	return info
}

func cleanIP2LocationField(val string) string {
	val = strings.TrimSpace(val)
	if val == "" || val == "-" || val == ip2locationInvalidIP || val == ip2locationIPv6NotSupported {
		return ""
	}
	if strings.HasPrefix(val, ip2locationNotSupportedPrefix) {
		return ""
	}
	return val
}
