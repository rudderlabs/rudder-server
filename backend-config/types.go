package backendconfig

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-go-kit/logger"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	"github.com/rudderlabs/rudder-server/backend-config/dynamicconfig"
)

// Topic refers to a subset of backend config's updates, received after subscribing using the backend config's Subscribe function.
type Topic string

type Regulation string

const (
	/*TopicBackendConfig topic provides updates on full backend config, via Subscribe function */
	TopicBackendConfig Topic = "backendConfig"

	/*TopicProcessConfig topic provides updates on backend config of processor enabled destinations, via Subscribe function */
	TopicProcessConfig Topic = "processConfig"

	/*RegulationSuppress refers to Suppress Regulation */
	RegulationSuppress Regulation = "Suppress"

	/*RegulationDelete refers to Suppress and Delete Regulation */
	RegulationDelete Regulation = "Delete" // TODO Will add support soon.

	/*RegulationSuppressAndDelete refers to Suppress and Delete Regulation */
	RegulationSuppressAndDelete Regulation = "Suppress_With_Delete"

	GlobalEventType = "global"
)

type DestinationDefinitionT struct {
	ID          string
	Name        string
	DisplayName string
	Config      map[string]any
}

type SourceDefinitionT struct {
	ID       string
	Name     string
	Category string
	Type     string // // Indicates whether source is one of {cloud, web, flutter, android, ios, warehouse, cordova, amp, reactnative, unity}. This field is not present in sources table
	Options  SourceDefinitionOptions
}

type SourceDefinitionOptions struct {
	Hydration struct {
		Enabled bool
	}
}

// sourceTypeOf is the source type a destination's config is filtered for. A destination connected
// to several sources carries a different config under each source type, so this is what tells two
// instances of the same destination apart.
//
// A port of the control plane's ServiceUtil.getSourceType. Note the default: a source type it does
// not know is "cloud", not the lowercased definition name.
func sourceTypeOf(definitionName, category string) string {
	switch category {
	case "cloud", "singer-protocol":
		return "cloudSource"
	case "warehouse":
		return "warehouse"
	}
	switch name := strings.ToLower(definitionName); name {
	case "javascript":
		return "web"
	case "android_kotlin":
		return "androidKotlin"
	case "ios_swift":
		return "iosSwift"
	case "android", "ios", "unity", "reactnative", "amp", "flutter", "cordova", "shopify":
		return name
	default:
		return "cloud"
	}
}

type DestinationT struct {
	ID string
	// OriginalID is the ID of the original destination for replay destinations
	OriginalID            string `json:"originalId,omitempty"`
	Name                  string
	DestinationDefinition DestinationDefinitionT
	Config                map[string]any
	Enabled               bool
	WorkspaceID           string
	Transformations       []TransformationT
	IsProcessorEnabled    bool
	RevisionID            string
	DeliveryAccount       *Account `json:"deliveryAccount,omitempty"`
	DeleteAccount         *Account `json:"deleteAccount,omitempty"`
	HasDynamicConfig      bool     `json:"hasDynamicConfig"`
	Version               int      `json:"version,omitempty"` // integration major rudder-server carries to the transformer (never interprets); absent/0 both mean v1, so omit when zero.
}

// UpdateHasDynamicConfig checks if the destination config contains dynamic config patterns
// and sets the HasDynamicConfig field accordingly.
// It uses a cache to avoid recomputing the flag for destinations that haven't changed.
// The cache is keyed by destination ID and stores the RevisionID and HasDynamicConfig values.
// When a destination's RevisionID changes, it indicates a config change, and we recompute the flag.
func (d *DestinationT) UpdateHasDynamicConfig(cache dynamicconfig.Cache) {
	// Check if we have a cached value for this destination
	cachedInfo, exists := cache.Get(d.ID)

	// If the destination's RevisionID matches the cached RevisionID,
	// use the cached HasDynamicConfig value to avoid recomputation
	if exists && d.RevisionID == cachedInfo.RevisionID {
		d.HasDynamicConfig = cachedInfo.HasDynamicConfig
		return
	}

	// RevisionID is not in cache or has changed, recompute the dynamic config flag
	d.HasDynamicConfig = dynamicconfig.ContainsPattern(d.Config)

	pkgLogger.Debugn("HasDynamicConfig flag updated",
		obskit.DestinationID(d.ID),
		obskit.WorkspaceID(d.WorkspaceID),
		logger.NewBoolField("hasDynamicConfig", d.HasDynamicConfig),
	)

	// Update the cache with the new value
	cache.Set(d.ID, &dynamicconfig.DestinationRevisionInfo{
		RevisionID:       d.RevisionID,
		HasDynamicConfig: d.HasDynamicConfig,
	})
}

type SourceT struct {
	ID                         string
	OriginalID                 string
	Name                       string
	SourceDefinition           SourceDefinitionT
	Config                     json.RawMessage
	Enabled                    bool
	WorkspaceID                string
	Destinations               []DestinationT
	WriteKey                   string
	DgSourceTrackingPlanConfig DgSourceTrackingPlanConfigT
	Transient                  bool
	GeoEnrichment              struct {
		Enabled bool
	}
	InternalSecret json.RawMessage
}

type Credential struct {
	Key      string `json:"key"`
	Value    string `json:"value"`
	IsSecret bool   `json:"isSecret"`
}

func (s *SourceT) IsReplaySource() bool {
	return s.OriginalID != ""
}

func (s *SourceT) IsSourceHydrationSupported() bool {
	return s.SourceDefinition.Options.Hydration.Enabled
}

type Account struct {
	ID                    string             `json:"id"`
	AccountDefinitionName string             `json:"accountDefinitionName"`
	Options               map[string]any     `json:"options"`
	Secret                map[string]any     `json:"secret"`
	SecretVersion         int                `json:"secretVersion"` // bumped by the control plane on every re-authorization and token refresh
	AccountDefinition     *AccountDefinition `json:"accountDefinition"`
}

type AccountDefinition struct {
	Name               string         `json:"name"`
	Config             map[string]any `json:"config"`
	AuthenticationType string         `json:"authenticationType"`
}
type ConfigT struct {
	EnableMetrics      bool                         `json:"enableMetrics"`
	WorkspaceID        string                       `json:"workspaceId"`
	Sources            []SourceT                    `json:"sources"`
	EventReplays       map[string]EventReplayConfig `json:"eventReplays"`
	Libraries          LibrariesT                   `json:"libraries"`
	ConnectionFlags    ConnectionFlags              `json:"flags"`
	Settings           Settings                     `json:"settings"`
	UpdatedAt          time.Time                    `json:"updatedAt"`
	Credentials        map[string]Credential        `json:"credentials"`
	Connections        map[string]Connection        `json:"connections"`
	Accounts           map[string]Account           `json:"accounts"`
	AccountDefinitions map[string]AccountDefinition `json:"accountDefinitions"`
}

type Connection struct {
	SourceID         string         `json:"sourceId"`
	DestinationID    string         `json:"destinationId"`
	Enabled          bool           `json:"enabled"`
	Config           map[string]any `json:"config"`
	ProcessorEnabled bool           `json:"processorEnabled"`
}

func (c *ConfigT) SourcesMap() map[string]*SourceT {
	sourcesMap := make(map[string]*SourceT)
	for i := range c.Sources {
		source := c.Sources[i]
		sourcesMap[source.ID] = &source
	}
	return sourcesMap
}

func (c *ConfigT) DestinationsMap() map[string]*DestinationT {
	destinationsMap := make(map[string]*DestinationT)
	for i := range c.Sources {
		source := c.Sources[i]
		for j := range source.Destinations {
			destination := source.Destinations[j]
			destinationsMap[destination.ID] = &destination
		}
	}
	return destinationsMap
}

type Settings struct {
	DataRetention     DataRetention `json:"dataRetention"`
	EventAuditEnabled bool          `json:"eventAuditEnabled"`
	EventBlocking     EventBlocking `json:"eventBlocking"`
}

type DataRetention struct {
	DisableReportingPII bool               `json:"disableReportingPii"`
	UseSelfStorage      bool               `json:"useSelfStorage"`
	StorageBucket       StorageBucket      `json:"storageBucket"`
	StoragePreferences  StoragePreferences `json:"storagePreferences"`
	RetentionPeriod     string             `json:"retentionPeriod"`
}

type StorageBucket struct {
	Type   string `json:"type"`
	Config map[string]any
}

type StoragePreferences struct {
	GatewayDumps bool `json:"gatewayDumps"`
}

func (sp StoragePreferences) Backup(tableprefix string) bool {
	switch tableprefix {
	case "gw":
		return sp.GatewayDumps
	default:
		return false
	}
}

type ConnectionFlags struct {
	URL      string          `json:"url"`
	Services map[string]bool `json:"services"`
}

type TransformationT struct {
	VersionID string
	ID        string
	Config    map[string]any
	Language  string
}

type LibraryT struct {
	VersionID string
}

type LibrariesT []LibraryT

type DgSourceTrackingPlanConfigT struct {
	SourceId            string                    `json:"sourceId"`
	SourceConfigVersion int                       `json:"version"`
	Config              map[string]map[string]any `json:"config"`
	Deleted             bool                      `json:"deleted"`
	TrackingPlan        TrackingPlanT             `json:"trackingPlan"`
}

// GetMergedConfig returns the tracking plan config that applies to an event type: the global
// config with the event type's own config layered over it. Either may be absent, and the result is
// always a non nil map.
func (dgSourceTPConfigT *DgSourceTrackingPlanConfigT) GetMergedConfig(eventType string) map[string]any {
	return lo.Assign(dgSourceTPConfigT.Config[GlobalEventType], dgSourceTPConfigT.Config[eventType])
}

type TrackingPlanT struct {
	Id      string `json:"id"`
	Version int    `json:"version"`
}

type EventBlocking struct {
	// Events lists the event names blocked on every source of the workspace, keyed by event type.
	Events map[string][]string `json:"events"`
	// Sources lists the event names blocked only on a given source, keyed by source ID and then by event type.
	Sources map[string]map[string][]string `json:"sources,omitempty"`
}
