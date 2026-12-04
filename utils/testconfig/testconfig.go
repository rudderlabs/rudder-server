// Package testconfig detects destination and storage settings that exist only to point a client at an emulator.
// The behaviour is selected by key, falling back to a global one:
//   - Object storage checks (CheckObjectStorage, CheckDestinationStorage) use FileManager.<PROVIDER>.testConfigMode,
//     then FileManager.testConfigMode, where PROVIDER is the object storage provider (S3, GCS, AZURE_BLOB, ...).
//   - Destination field checks (CheckField) use Router.<destType>.testConfigMode, then Router.testConfigMode.
//
// The modes are:
//   - off (default): nothing is checked, logged or counted.
//   - report: every occurrence is counted and each distinct finding is logged once; the configuration is accepted.
//   - block: as report, and the configuration is refused with ErrBlocked.
//
// Any other value behaves like off.
package testconfig

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
)

// ErrBlocked is returned for a configuration that sets a test-only field in block mode.
var ErrBlocked = errors.New("test-only configuration field is not allowed")

// MetricName is the counter incremented for every test-only field found in report or block mode, tagged with whether it was blocked.
const MetricName = "test_only_config_found"

const (
	// TestConfigField is the destination config key holding emulator settings of the Google Pub/Sub and Google Sheets destinations.
	TestConfigField = "testConfig"
)

// storageFields are the keys of an object storage config that redirect an S3, Azure Blob or GCS client.
// They are matched case-insensitively and reported under the name given here.
var storageFields = map[string]string{
	"endpoint":         "endpoint",
	"s3forcepathstyle": "s3ForcePathStyle",
	"forcepathstyle":   "forcePathStyle",
	"disablessl":       "disableSSL",
}

// Providers of go-kit's filemanager (S3_DATALAKE is handled as S3) whose endpoint settings are test-only. The endpoint and SSL settings of
// the other providers (MinIO, DigitalOcean Spaces, Alibaba OSS) are regular product fields.
var storageProviders = map[string]struct{}{"S3": {}, "S3_DATALAKE": {}, "AZURE_BLOB": {}, "GCS": {}}

var log = logger.NewLogger().Child("testconfig")

// logged holds the findings this process has logged, so each is logged once; the counter counts every use.
var logged sync.Map

type mode int

const (
	modeOff mode = iota
	modeReport
	modeBlock
)

type finding struct {
	dest    Dest
	field   string
	blocked bool
}

// Dest identifies the destination, or the workspace storage, a configuration belongs to.
type Dest struct {
	// Type is the destination definition name, or the storage provider for workspace storage.
	Type        string
	WorkspaceID string
	// ID is empty when the configuration does not belong to a destination.
	ID string
}

// modeFor reads the mode from the given keys in order, defaulting to off.
func modeFor(conf *config.Config, keys ...string) mode {
	switch conf.GetStringVar("off", keys...) {
	case "report":
		return modeReport
	case "block":
		return modeBlock
	}
	return modeOff
}

// CheckField reports when cfg sets key (matched case-insensitively) to a non-empty value. It returns
// ErrBlocked in that case only in block mode for d.Type; in off mode it does nothing.
func CheckField(conf *config.Config, s stats.Stats, d Dest, cfg map[string]any, key string) error {
	m := modeFor(conf, "Router."+d.Type+".testConfigMode", "Router.testConfigMode")
	if m == modeOff {
		return nil
	}
	for k, v := range cfg {
		if strings.EqualFold(k, key) && isSet(v) {
			return report(m, s, d, key)
		}
	}
	return nil
}

// CheckObjectStorage reports an S3, Azure Blob or GCS config that sets an endpoint or a path-style/SSL
// switch, and returns ErrBlocked for it only in block mode for provider; in off mode it does nothing. Other
// providers are accepted. cfg must be the configuration supplied by the customer.
func CheckObjectStorage(conf *config.Config, s stats.Stats, d Dest, provider string, cfg map[string]any) error {
	m := modeFor(conf, "FileManager."+provider+".testConfigMode", "FileManager.testConfigMode")
	if m == modeOff {
		return nil
	}
	if _, ok := storageProviders[provider]; !ok {
		return nil
	}
	for k, v := range cfg {
		field, ok := storageFields[strings.ToLower(k)]
		if !ok || !isSet(v) {
			continue
		}
		return report(m, s, d, field)
	}
	return nil
}

// CheckDestinationStorage applies CheckObjectStorage to the storage config of a destination, unless the
// destination stages in RudderStack's own storage, in which case its config is not used.
func CheckDestinationStorage(conf *config.Config, s stats.Stats, dest *backendconfig.DestinationT, provider string, useRudderStorage bool) error {
	if useRudderStorage {
		return nil
	}
	return CheckObjectStorage(conf, s, Dest{
		Type:        dest.DestinationDefinition.Name,
		WorkspaceID: dest.WorkspaceID,
		ID:          dest.ID,
	}, provider, dest.Config)
}

// report logs and counts a test-only field, and returns ErrBlocked in block mode.
func report(m mode, s stats.Stats, d Dest, field string) error {
	blocked := m == modeBlock
	fields := []logger.Field{
		obskit.WorkspaceID(d.WorkspaceID),
		obskit.DestinationType(d.Type),
		logger.NewStringField("field", field),
		logger.NewBoolField("blocked", blocked),
	}
	if d.ID != "" {
		fields = append(fields, obskit.DestinationID(d.ID))
	}
	if _, seen := logged.LoadOrStore(finding{dest: d, field: field, blocked: blocked}, struct{}{}); !seen {
		log.Warnn("Test-only configuration field", fields...)
	}
	s.NewTaggedStat(MetricName, stats.CountType, stats.Tags{
		"destType":      d.Type,
		"workspaceId":   d.WorkspaceID,
		"destinationId": d.ID,
		"field":         field,
		"blocked":       strconv.FormatBool(blocked),
	}).Increment()
	if !blocked {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrBlocked, field)
}

// isSet reports whether a config value is set to something other than empty or false.
func isSet(v any) bool {
	switch t := v.(type) {
	case nil:
		return false
	case bool:
		return t
	case string:
		t = strings.TrimSpace(t)
		return t != "" && !strings.EqualFold(t, "false")
	case map[string]any:
		return len(t) > 0
	case []any:
		return len(t) > 0
	}
	return true
}
