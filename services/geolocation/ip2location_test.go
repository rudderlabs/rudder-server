package geolocation_test

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-server/services/geolocation"
)

// buildTestDB11BIN builds a minimal spec-compliant IP2Location DB11 IPv4 BIN file
// with an unmapped "-" range [0.0.0.0, 8.8.7.255] and a mapped range
// [8.8.8.0, 8.8.8.255] -> Mountain View, CA, US.
func buildTestDB11BIN(t *testing.T) string {
	t.Helper()

	var strPool bytes.Buffer
	const (
		headerSize  = 64
		numColumns  = 8 // DB11: IPFrom, Country, Region, City, Lat, Lon, Zipcode, Timezone
		rowSize     = numColumns * 4
		numRows     = 3 // unmapped row, mapped row, sentinel end row
		ipv4Base    = headerSize + 1 // 1-based address in IP2Location BIN format
		strPoolBase = headerSize + numRows*rowSize
	)

	addString := func(s string) uint32 {
		off := uint32(strPoolBase + strPool.Len())
		strPool.WriteByte(byte(len(s)))
		strPool.WriteString(s)
		return off
	}

	// Unmapped country entry: "-" (short) + "-" (long)
	dashCountryOff := uint32(strPoolBase + strPool.Len())
	strPool.WriteByte(1)
	strPool.WriteString("-")
	strPool.WriteByte(0) // padding so long starts at off+3
	strPool.WriteByte(1)
	strPool.WriteString("-")
	dashOff := addString("-")

	// Mapped country entry: "US" at off, "United States of America" at off+3
	countryOff := uint32(strPoolBase + strPool.Len())
	strPool.WriteByte(2)
	strPool.WriteString("US")
	strPool.WriteByte(byte(len("United States of America")))
	strPool.WriteString("United States of America")

	regionOff := addString("California")
	cityOff := addString("Mountain View")
	zipOff := addString("94043")
	tzOff := addString("-07:00")

	var buf bytes.Buffer
	header := make([]byte, headerSize)
	header[0] = 11 // DB11
	header[1] = numColumns
	header[2] = 26 // year 2026
	header[3] = 12 // month
	header[4] = 15 // day
	binary.LittleEndian.PutUint32(header[5:9], 2)         // ipv4databasecount (2 data ranges)
	binary.LittleEndian.PutUint32(header[9:13], ipv4Base) // ipv4databaseaddr (1-based)
	header[29] = 1                                        // productcode = 1 (IP2Location)
	buf.Write(header)

	writeRow := func(ipFrom uint32, cOff, rOff, ciOff uint32, lat, lon float32, zOff, tOff uint32) {
		_ = binary.Write(&buf, binary.LittleEndian, ipFrom)
		_ = binary.Write(&buf, binary.LittleEndian, cOff)
		_ = binary.Write(&buf, binary.LittleEndian, rOff)
		_ = binary.Write(&buf, binary.LittleEndian, ciOff)
		_ = binary.Write(&buf, binary.LittleEndian, math.Float32bits(lat))
		_ = binary.Write(&buf, binary.LittleEndian, math.Float32bits(lon))
		_ = binary.Write(&buf, binary.LittleEndian, zOff)
		_ = binary.Write(&buf, binary.LittleEndian, tOff)
	}

	// Row 0: 0.0.0.0 .. 8.8.7.255 (unmapped "-")
	writeRow(0x00000000, dashCountryOff, dashOff, dashOff, 0, 0, dashOff, dashOff)
	// Row 1: 8.8.8.0 .. 8.8.8.255 (Mountain View, CA, US)
	writeRow(0x08080800, countryOff, regionOff, cityOff, 37.38605, -122.08385, zipOff, tzOff)
	// Sentinel row: 8.8.9.0
	writeRow(0x08080900, dashCountryOff, dashOff, dashOff, 0, 0, dashOff, dashOff)

	buf.Write(strPool.Bytes())

	out := buf.Bytes()
	binary.LittleEndian.PutUint32(out[31:35], uint32(len(out)))

	path := filepath.Join(t.TempDir(), "test-db11.bin")
	require.NoError(t, os.WriteFile(path, out, 0o600))
	return path
}

func TestIP2LocationReader_Failure(t *testing.T) {
	t.Run("missing file returns ErrInvalidDatabase", func(t *testing.T) {
		_, err := geolocation.NewIP2LocationDBReader(filepath.Join(t.TempDir(), "does-not-exist.bin"))
		require.ErrorIs(t, err, geolocation.ErrInvalidDatabase)
	})

	t.Run("invalid bin header returns ErrInvalidDatabase", func(t *testing.T) {
		badPath := filepath.Join(t.TempDir(), "bad.bin")
		badData := make([]byte, 64)
		badData[0] = 'P'
		badData[1] = 'K'
		require.NoError(t, os.WriteFile(badPath, badData, 0o600))

		_, err := geolocation.NewIP2LocationDBReader(badPath)
		require.ErrorIs(t, err, geolocation.ErrInvalidDatabase)
	})
}

func TestIP2LocationFetcher(t *testing.T) {
	dbPath := buildTestDB11BIN(t)

	f, err := geolocation.NewIP2LocationDBReader(dbPath)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, f.Close())
	}()

	t.Run("returns ErrInvalidIP for empty or invalid ip", func(t *testing.T) {
		lookup, err := f.Locate("")
		require.ErrorIs(t, err, geolocation.ErrInvalidIP)
		require.Empty(t, lookup)

		_, err = f.Locate("not-an-ip")
		require.ErrorIs(t, err, geolocation.ErrInvalidIP)
	})

	t.Run("returns GeoInfo for valid IP in database", func(t *testing.T) {
		lookup, err := f.Locate("8.8.8.8")
		require.NoError(t, err)
		require.Equal(t, "US", lookup.Country.ISOCode)
		require.Equal(t, map[string]string{"en": "United States of America"}, lookup.Country.Names)
		require.Equal(t, map[string]string{"en": "Mountain View"}, lookup.City.Names)
		require.Len(t, lookup.Subdivisions, 1)
		require.Equal(t, map[string]string{"en": "California"}, lookup.Subdivisions[0].Names)
		require.Equal(t, "94043", lookup.Postal.Code)
		require.Equal(t, "-07:00", lookup.Location.Timezone)
		require.NotNil(t, lookup.Location.Latitude)
		require.NotNil(t, lookup.Location.Longitude)
		require.InDelta(t, 37.38605, *lookup.Location.Latitude, 0.001)
		require.InDelta(t, -122.08385, *lookup.Location.Longitude, 0.001)
	})

	t.Run("returns empty GeoInfo for unmapped IP range", func(t *testing.T) {
		lookup, err := f.Locate("1.1.1.1")
		require.NoError(t, err)
		require.Empty(t, lookup)
	})
}
