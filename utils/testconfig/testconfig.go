// Package testconfig detects destination and storage settings that exist only to point a client at an emulator.
// The behaviour is selected by key, falling back to a global one:
//   - Object storage checks (CheckObjectStorage, CheckDestinationStorage) use FileManager.<PROVIDER>.testConfigMode,
//     then FileManager.testConfigMode, where PROVIDER is the object storage provider (S3, GCS, AZURE_BLOB, ...).
//   - Destination field checks (CheckField) use Router.<destType>.testConfigMode, then Router.testConfigMode.
//
// The modes are:
//   - off (default): nothing is checked, logged or counted.
//   - report: each check that finds a test-only field is counted and each distinct finding is logged once; the
//     configuration is accepted.
//   - block: as report, and the configuration is refused with ErrBlocked.
//
// Any other value behaves like off.
package testconfig

import (
	"encoding/json"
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

// MetricName is the counter incremented each time a check finds a test-only field in report or block mode, tagged with
// whether it was blocked. Call sites that check once per configuration revision count once per revision.
const MetricName = "test_only_config_found"

const (
	// TestConfigField is the destination config key holding emulator settings of the Google Pub/Sub and Google Sheets
	// destinations. Those destinations use the emulator client only when its endpoint is non-empty.
	TestConfigField = "testConfig"
)

// storageEndpointKey is the key of an object storage config that redirects an S3, Azure Blob or GCS client to
// another host. It is matched case-insensitively and reported as "endpoint".
const storageEndpointKey = "endpoint"

// tokenURIField is reported for Google service account keys that redirect the token exchange to another host.
const tokenURIField = "credentials.token_uri"

// googleTokenURIs are the token endpoints found in keys issued by Google, current and legacy.
var googleTokenURIs = map[string]struct{}{
	"https://oauth2.googleapis.com/token":        {},
	"https://oauth2.mtls.googleapis.com/token":   {},
	"https://accounts.google.com/o/oauth2/token": {},
	"https://www.googleapis.com/oauth2/v3/token": {},
	"https://www.googleapis.com/oauth2/v4/token": {},
}

// Providers of go-kit's filemanager whose endpoint setting is test-only. The endpoint of the other providers (MinIO,
// DigitalOcean Spaces, Alibaba OSS) is a regular product field.
var storageProviders = map[string]struct{}{"S3": {}, "AZURE_BLOB": {}, "GCS": {}}

var log = logger.NewLogger().Child("testconfig")

// logged holds the findings this process has logged, so each is logged once; the counter counts every check that finds one.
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

// DestOf identifies a destination.
func DestOf(dest *backendconfig.DestinationT) Dest {
	return Dest{
		Type:        dest.DestinationDefinition.Name,
		WorkspaceID: dest.WorkspaceID,
		ID:          dest.ID,
	}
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

// CheckField reports when cfg sets key (matched case-insensitively) to a non-blank string. A map value
// counts as set only when it has a non-empty endpoint (matched case-insensitively), so TestConfigField
// is reported only when it redirects the client. It returns ErrBlocked in that case only in block mode
// for d.Type; in off mode it does nothing.
func CheckField(conf *config.Config, s stats.Stats, d Dest, cfg map[string]any, key string) error {
	m := modeFor(conf, "Router."+d.Type+".testConfigMode", "Router.testConfigMode")
	if m == modeOff {
		return nil
	}
	if hasSetKey(cfg, key) {
		return report(m, s, d, key)
	}
	return nil
}

// CheckObjectStorage reports an S3, Azure Blob or GCS config that sets an endpoint, or a GCS config whose service
// account key doesn't use Google's token_uri (see CheckGoogleCredentials), and returns ErrBlocked for it only in
// block mode for provider; in off mode it does nothing. Other providers are accepted. cfg must be the configuration
// supplied by the customer.
func CheckObjectStorage(conf *config.Config, s stats.Stats, d Dest, provider string, cfg map[string]any) error {
	// S3_DATALAKE stores its files in S3, so it shares the S3 mode keys and endpoint rule.
	if provider == "S3_DATALAKE" {
		provider = "S3"
	}
	m := modeFor(conf, "FileManager."+provider+".testConfigMode", "FileManager.testConfigMode")
	if m == modeOff {
		return nil
	}
	if _, ok := storageProviders[provider]; !ok {
		return nil
	}
	if hasSetKey(cfg, storageEndpointKey) {
		return report(m, s, d, storageEndpointKey)
	}
	if provider == "GCS" {
		credentials, _ := cfg["credentials"].(string)
		return CheckGoogleCredentials(conf, s, d, credentials)
	}
	return nil
}

// CheckGoogleCredentials reports a service account key whose token_uri isn't one of Google's: the client posts a
// signed assertion to it, follows its redirects and returns the response in its error. It uses the GCS mode keys.
func CheckGoogleCredentials(conf *config.Config, s stats.Stats, d Dest, credentials string) error {
	m := modeFor(conf, "FileManager.GCS.testConfigMode", "FileManager.testConfigMode")
	if m == modeOff {
		return nil
	}
	var key struct {
		TokenURI string `json:"token_uri"`
	}
	// Google's client uses encoding/json: the same parser is needed to read duplicate or differently-cased keys
	// the way it does. The client refuses malformed keys itself.
	if err := json.Unmarshal([]byte(credentials), &key); err != nil { // nolint: forbidigo
		return nil // nolint: nilerr
	}
	if _, ok := googleTokenURIs[key.TokenURI]; ok || key.TokenURI == "" {
		return nil
	}
	return report(m, s, d, tokenURIField)
}

// CheckDestinationStorage applies CheckObjectStorage to the storage config of a destination, unless the
// destination stages in RudderStack's own storage, in which case its config is not used.
func CheckDestinationStorage(conf *config.Config, s stats.Stats, dest *backendconfig.DestinationT, provider string, useRudderStorage bool) error {
	if useRudderStorage {
		return nil
	}
	return CheckObjectStorage(conf, s, DestOf(dest), provider, dest.Config)
}

// report logs and counts a test-only field, and returns ErrBlocked in block mode.
func report(m mode, s stats.Stats, d Dest, field string) error {
	blocked := m == modeBlock
	if _, seen := logged.LoadOrStore(finding{dest: d, field: field, blocked: blocked}, struct{}{}); !seen {
		fields := []logger.Field{
			obskit.WorkspaceID(d.WorkspaceID),
			obskit.DestinationType(d.Type),
			logger.NewStringField("field", field),
			logger.NewBoolField("blocked", blocked),
		}
		if d.ID != "" {
			fields = append(fields, obskit.DestinationID(d.ID))
		}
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

// hasSetKey reports whether cfg has a key equal to key, ignoring case, whose value is set.
func hasSetKey(cfg map[string]any, key string) bool {
	for k, v := range cfg {
		if strings.EqualFold(k, key) && isSet(v) {
			return true
		}
	}
	return false
}

// isSet reports whether a config value would be used by a client: a string that is non-empty after trimming, or
// a map with such an endpoint. Other types are ignored by the clients.
func isSet(v any) bool {
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t) != ""
	case map[string]any:
		return hasSetKey(t, storageEndpointKey)
	}
	return false
}
